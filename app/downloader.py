"""下载任务、失败重试与定时调度。"""
import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from urllib.parse import urlparse

import requests
from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger

from app.config import (
    DEFAULT_SOURCE,
    IMAGE_EXTS,
    REQUEST_TIMEOUT,
    SOURCE_IDS,
    VIDEO_EXTS,
    get_current_config,
    resolve_download_root,
)
from app.history import get_author_sets, get_status_map, normalize_handle, record_video_status
from app.logging_utils import append_log
from app.media_api import USER_AGENT
from app.sources import LAZY_RESOLVE_SOURCES, fetch_media_items, resolve_direct_media_url

MAX_DOWNLOAD_WORKERS = 3
DOWNLOAD_ATTEMPTS = 2
RETRY_INTERVAL_SECONDS = 1.5

scheduler = BackgroundScheduler(timezone="Asia/Shanghai")

runtime_lock = threading.Lock()
runtime_state = {
    "is_running": False,
    "last_run_time": None,
    "last_result": "尚未执行",
    "progress": {
        "total": 0,
        "done": 0,
        "success": 0,
        "skipped": 0,
        "failed": 0,
        "current": "",
    },
}


def _set_progress(
    *,
    total: Optional[int] = None,
    done: Optional[int] = None,
    success: Optional[int] = None,
    skipped: Optional[int] = None,
    failed: Optional[int] = None,
    current: Optional[str] = None,
) -> None:
    prog = dict(runtime_state["progress"])
    if total is not None:
        prog["total"] = total
    if done is not None:
        prog["done"] = done
    if success is not None:
        prog["success"] = success
    if skipped is not None:
        prog["skipped"] = skipped
    if failed is not None:
        prog["failed"] = failed
    if current is not None:
        prog["current"] = current
    runtime_state["progress"] = prog


def build_proxies(proxy: str) -> Optional[Dict[str, str]]:
    if not proxy:
        return None
    return {"http": proxy, "https": proxy}


_ALLOWED_DOWNLOAD_EXTS = VIDEO_EXTS | IMAGE_EXTS | {".webm", ".m4v"}


def get_file_ext_from_url(url: str, fallback: str) -> str:
    parsed = urlparse(url)
    ext = Path(parsed.path).suffix.lower()
    if ext in _ALLOWED_DOWNLOAD_EXTS:
        return ext
    return fallback


def download_binary(
    session: requests.Session,
    url: str,
    target_path: Path,
    proxies: Optional[Dict[str, str]],
    attempts: int = DOWNLOAD_ATTEMPTS,
) -> Tuple[bool, str]:
    """流式下载文件到本地，失败自动重试。返回 (是否成功, 失败原因)。"""
    last_error: Exception = ValueError("未尝试下载")
    for attempt in range(1, max(1, attempts) + 1):
        try:
            with session.get(
                url,
                stream=True,
                timeout=REQUEST_TIMEOUT,
                proxies=proxies,
                headers={"User-Agent": USER_AGENT},
            ) as resp:
                resp.raise_for_status()
                tmp_path = target_path.with_suffix(target_path.suffix + ".part")
                with tmp_path.open("wb") as f:
                    for chunk in resp.iter_content(chunk_size=1024 * 256):
                        if chunk:
                            f.write(chunk)
                tmp_path.replace(target_path)
            return True, ""
        except Exception as exc:
            last_error = exc
            if attempt < attempts:
                time.sleep(RETRY_INTERVAL_SECONDS)
    append_log(f"下载失败 {url} -> {target_path.name}，错误：{last_error}")
    _cleanup_partial(target_path)
    return False, str(last_error)[:300]


def _cleanup_partial(target_path: Path) -> None:
    for p in (target_path, target_path.with_suffix(target_path.suffix + ".part")):
        try:
            p.unlink(missing_ok=True)
        except OSError:
            pass


def _resolve_item_dir(target_dir: Path, archive_mode: str, meta: Optional[dict]) -> Path:
    """根据归档策略（flat / date / author）确定单条视频的保存目录。"""
    if archive_mode == "date":
        return target_dir / datetime.now().strftime("%Y-%m-%d")
    if archive_mode == "author":
        raw_author = str((meta or {}).get("tweet_account") or "").strip().lstrip("@")
        safe = "".join(c for c in raw_author if c.isalnum() or c in "_-")
        return target_dir / (safe or "unknown")
    return target_dir


def _invalidate_poster_cache() -> None:
    try:
        from app.poster import invalidate_scan_cache
        invalidate_scan_cache()
    except Exception:
        pass


def _write_sidecar_meta(target_dir: Path, video_id: str, meta: Optional[dict]) -> None:
    """将原帖/作者等来源元数据写入同名 .meta.json，失败仅记警告。"""
    if not meta:
        return
    clean = {
        "id": video_id,
        "title": str(meta.get("title") or "").strip(),
        "tweet_url": str(meta.get("tweet_url") or "").strip(),
        "tweet_account": str(meta.get("tweet_account") or "").strip(),
        "author_url": str(meta.get("author_url") or "").strip(),
        "url_cd": str(meta.get("url_cd") or "").strip(),
        "duration": meta.get("duration"),
        "posted_at": str(meta.get("posted_at") or "").strip(),
        "comment_count": meta.get("comment_count"),
        "pv": meta.get("pv"),
        "favorite": meta.get("favorite"),
        "source": str(meta.get("source") or "").strip(),
    }
    if not any(clean[k] for k in ("tweet_url", "tweet_account", "author_url", "url_cd", "posted_at", "duration")):
        return
    meta_path = target_dir / f"{video_id}.meta.json"
    tmp_path = target_dir / f"{video_id}.meta.json.tmp"
    try:
        tmp_path.write_text(json.dumps(clean, ensure_ascii=False, indent=2), encoding="utf-8")
        tmp_path.replace(meta_path)
    except OSError as exc:
        append_log(f"警告：写入元数据失败（{meta_path.name}）：{exc}")
        try:
            tmp_path.unlink(missing_ok=True)
        except OSError:
            pass


def _download_one(
    session: requests.Session,
    video_id: str,
    video_url: str,
    thumbnail_url: str,
    target_dir: Path,
    proxies: Optional[Dict[str, str]],
    meta: Optional[dict] = None,
) -> bool:
    target_dir.mkdir(parents=True, exist_ok=True)
    resolved_url = video_url
    src = str((meta or {}).get("source") or "").strip().lower()
    clip_id = str((meta or {}).get("source_clip_id") or "").strip()
    if src in LAZY_RESOLVE_SOURCES and clip_id:
        try:
            resolved_url = resolve_direct_media_url(proxies, src, clip_id, force_refresh=True)
        except Exception as exc:
            append_log(f"解析直链失败（{src}/{clip_id}）：{exc}")
            return False

    video_ext = get_file_ext_from_url(resolved_url, ".mp4")
    thumb_ext = get_file_ext_from_url(thumbnail_url, ".jpg") if thumbnail_url else ".jpg"
    video_path = target_dir / f"{video_id}{video_ext}"
    thumb_path = target_dir / f"{video_id}{thumb_ext}"

    ok_video, _ = download_binary(session, resolved_url, video_path, proxies)
    if not ok_video:
        return False

    if thumbnail_url:
        ok_thumb, thumb_err = download_binary(
            session, thumbnail_url, thumb_path, proxies, attempts=1
        )
        if not ok_thumb:
            append_log(
                f"警告：封面下载失败，视频已保留：{target_dir.name}/{video_path.name}（{thumb_err}）"
            )

    _write_sidecar_meta(target_dir, video_id, meta)
    record_video_status(
        video_id,
        "downloaded",
        title=str((meta or {}).get("title") or ""),
        tweet_url=str((meta or {}).get("tweet_url") or ""),
        tweet_account=str((meta or {}).get("tweet_account") or ""),
        author_url=str((meta or {}).get("author_url") or ""),
        url_cd=str((meta or {}).get("url_cd") or ""),
        file_path=str(video_path),
        duration=(meta or {}).get("duration"),
        pv=(meta or {}).get("pv"),
        favorite=(meta or {}).get("favorite"),
        posted_at=str((meta or {}).get("posted_at") or ""),
    )
    append_log(f"下载完成：{target_dir.name}/{video_path.name}")
    return True


def download_items(
    session: requests.Session,
    items: list,
    target_dir: Path,
    max_count: int,
    proxies: Optional[Dict[str, str]],
    track_progress: bool = False,
    archive_mode: str = "flat",
    min_duration_seconds: int = 0,
    respect_history: bool = True,
) -> Tuple[int, int, int]:
    """并行下载列表中的视频（先去重/历史/黑名单/时长筛选，再并发下载），返回 (success, skip, fail)。"""
    success_count = 0
    skip_count = 0
    fail_count = 0

    item_ids = [str(it.get("id", "")).strip() for it in items if isinstance(it, dict)]
    history_map = get_status_map(item_ids) if respect_history else {}
    _follows, blocked_authors = get_author_sets() if respect_history else (set(), set())

    candidates: List[Tuple[str, str, str, dict, Path]] = []
    for item in items:
        if len(candidates) >= max_count:
            break
        if not isinstance(item, dict):
            skip_count += 1
            continue

        video_id = str(item.get("id", "")).strip()
        video_url = str(item.get("url", "")).strip()
        thumbnail_url = str(item.get("thumbnail", "")).strip()
        if not video_id:
            skip_count += 1
            append_log("条目缺少 id，已跳过")
            continue
        if not video_url:
            skip_count += 1
            append_log(f"条目 {video_id} 缺少 url，已跳过")
            continue

        if respect_history:
            hist_status = history_map.get(video_id)
            if hist_status in {"downloaded", "deleted", "ignored"}:
                skip_count += 1
                append_log(f"id {video_id} 已在历史记录中（{hist_status}），跳过")
                continue

            author_handle = normalize_handle(item.get("tweet_account"))
            if author_handle and author_handle in blocked_authors:
                skip_count += 1
                append_log(f"id {video_id} 作者 @{author_handle} 已屏蔽，跳过")
                continue

        if min_duration_seconds > 0:
            dur = item.get("duration")
            if isinstance(dur, (int, float)) and 0 < dur < min_duration_seconds:
                skip_count += 1
                append_log(f"id {video_id} 时长 {dur}s < {min_duration_seconds}s，跳过")
                continue

        dest_dir = _resolve_item_dir(target_dir, archive_mode, item)
        if any((dest_dir / f"{video_id}{ext}").exists() for ext in VIDEO_EXTS) or any(
            (target_dir / f"{video_id}{ext}").exists() for ext in VIDEO_EXTS
        ):
            skip_count += 1
            append_log(f"id {video_id} 已存在，跳过")
            continue

        candidates.append((video_id, video_url, thumbnail_url, item, dest_dir))

    if track_progress:
        _set_progress(
            total=len(candidates),
            done=0,
            success=0,
            skipped=skip_count,
            failed=0,
            current=candidates[0][0] if candidates else "",
        )

    if not candidates:
        return success_count, skip_count, fail_count

    workers = min(MAX_DOWNLOAD_WORKERS, len(candidates))
    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = {
            executor.submit(
                _download_one,
                session,
                video_id,
                video_url,
                thumbnail_url,
                dest_dir,
                proxies,
                meta,
            ): video_id
            for video_id, video_url, thumbnail_url, meta, dest_dir in candidates
        }
        for future in as_completed(futures):
            vid = futures[future]
            try:
                if future.result():
                    success_count += 1
                else:
                    fail_count += 1
            except Exception as exc:
                fail_count += 1
                append_log(f"下载任务异常（id={vid}）：{exc}")
            if track_progress:
                _set_progress(
                    done=success_count + fail_count,
                    success=success_count,
                    failed=fail_count,
                    current=vid,
                )

    if track_progress:
        _set_progress(current="")

    if success_count > 0:
        _invalidate_poster_cache()

    return success_count, skip_count, fail_count


def run_download_job() -> None:
    with runtime_lock:
        if runtime_state["is_running"]:
            append_log("任务已在运行中，跳过本次触发")
            return
        runtime_state["is_running"] = True

    started = datetime.now()
    runtime_state["last_run_time"] = started.strftime("%Y-%m-%d %H:%M:%S")
    _set_progress(total=0, done=0, success=0, skipped=0, failed=0, current="拉取榜单中")
    append_log("开始执行下载任务")

    try:
        cfg = get_current_config()
        download_root = resolve_download_root(cfg["download_root"])
        download_root.mkdir(parents=True, exist_ok=True)

        proxy = str(cfg["proxy"]).strip()
        proxies = build_proxies(proxy)
        archive_mode = str(cfg.get("archive_mode", "flat") or "flat")
        min_dur = int(cfg.get("min_duration_seconds", 0) or 0)
        default_source = str(cfg.get("default_source", DEFAULT_SOURCE) or DEFAULT_SOURCE).strip().lower()
        enabled_sources = set(cfg.get("enabled_sources") or SOURCE_IDS)
        session = requests.Session()

        rules = [
            {
                "source": default_source,
                "range": str(cfg.get("ranking_range", "daily")).strip(),
                "max_downloads": int(cfg["max_daily_downloads"]),
            }
        ]
        for extra in cfg.get("extra_rules") or []:
            if isinstance(extra, dict) and extra.get("enabled", True):
                rules.append(
                    {
                        "source": str(extra.get("source") or default_source).strip().lower(),
                        "range": str(extra.get("range", "trending")).strip(),
                        "max_downloads": int(extra.get("max_downloads", 5)),
                    }
                )

        total_plan = sum(r["max_downloads"] for r in rules)
        total_s = total_k = total_f = 0
        append_log(f"本次共 {len(rules)} 条规则，计划最多下载 {total_plan} 个视频（归档={archive_mode}）")

        for rule in rules:
            src = rule["source"]
            rng = rule["range"]
            limit = rule["max_downloads"]
            if src not in enabled_sources:
                append_log(f"规则 {src}/{rng} 跳过：数据源 {src} 已关闭")
                continue
            append_log(f"执行规则：{src}/{rng}（上限 {limit}）")
            try:
                items: List[dict] = []
                seen_ids = set()
                max_pages = 3
                for page_num in range(1, max_pages + 1):
                    page_items, has_next = fetch_media_items(
                        proxies,
                        source=src,
                        ranking_range=rng,
                        page=page_num,
                        per_page=max(30, limit),
                    )
                    for it in page_items:
                        if it["id"] not in seen_ids:
                            seen_ids.add(it["id"])
                            items.append(it)
                    if not has_next or len(items) >= limit:
                        break
                s, k, f = download_items(
                    session,
                    items,
                    download_root,
                    limit,
                    proxies,
                    track_progress=True,
                    archive_mode=archive_mode,
                    min_duration_seconds=min_dur,
                    respect_history=True,
                )
            except Exception as exc:
                s, k, f = 0, 0, 1
                _set_progress(failed=1, current="")
                append_log(f"规则 {src}/{rng} 执行失败：{exc}")
            total_s += s
            total_k += k
            total_f += f

        result = (
            f"任务完成：计划最多 {total_plan}，成功 {total_s}，"
            f"跳过 {total_k}，失败 {total_f}"
        )
        append_log(result)
        runtime_state["last_result"] = result
    except Exception as exc:
        err_msg = f"任务异常：{exc}"
        append_log(err_msg)
        runtime_state["last_result"] = err_msg
    finally:
        _set_progress(current="")
        runtime_state["is_running"] = False


def update_schedule(cfg: Dict[str, object]) -> None:
    scheduler.remove_all_jobs()
    if not bool(cfg.get("auto_download_enabled", True)):
        append_log("定时下载已关闭")
    else:
        cron_expr = str(cfg.get("schedule_cron", "0 3 * * *"))
        scheduler.add_job(
            run_download_job,
            trigger=CronTrigger.from_crontab(cron_expr),
            id="daily_download_job",
            replace_existing=True,
        )
        append_log(f"定时任务已更新：cron={cron_expr}")
