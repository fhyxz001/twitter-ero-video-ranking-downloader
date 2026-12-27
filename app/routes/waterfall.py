"""远程视频路由：远端榜单浏览与选择下载。"""
from pathlib import Path
from typing import List, Optional

import requests
from fastapi import APIRouter
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from app.config import (
    ALLOWED_CATEGORY_SLUGS,
    ALLOWED_WATERFALL_PAGE_SIZES,
    POSTER_VIDEO_EXTS,
    WATERFALL_CATEGORIES,
    WATERFALL_RANGE_OPTIONS,
    WATERFALL_SORT_OPTIONS,
    config_lock,
    get_current_config,
    load_config,
    resolve_download_root,
    save_config,
)
from app.downloader import build_proxies, download_items
from app.history import get_author_sets, get_status_map, normalize_handle
from app.logging_utils import append_log
from app.media_api import (
    fetch_movie_source_info,
    fetch_pektino_media,
    normalize_waterfall_item,
)

router = APIRouter()


def _existing_video_ids(download_root: Path) -> set:
    """收集下载根目录及一级子目录下已存在的视频 stem，用于标注已下载状态。"""
    ids = set()
    if not download_root.exists():
        return ids
    try:
        for entry in download_root.iterdir():
            if entry.is_file() and entry.suffix.lower() in POSTER_VIDEO_EXTS:
                ids.add(entry.stem)
            elif entry.is_dir():
                try:
                    for sub in entry.iterdir():
                        if sub.is_file() and sub.suffix.lower() in POSTER_VIDEO_EXTS:
                            ids.add(sub.stem)
                except OSError:
                    continue
    except OSError:
        return ids
    return ids


class WaterfallSettingsRequest(BaseModel):
    per_page: int = 30


class WaterfallItemIn(BaseModel):
    id: str
    url: str
    thumbnail: str = ""
    title: str = ""
    pv: Optional[int] = None
    favorite: Optional[int] = None
    favorite_count: Optional[int] = None
    duration: Optional[int] = None
    posted_at: Optional[str] = None
    comment_count: Optional[int] = None
    tweet_url: Optional[str] = None
    tweet_account: Optional[str] = None
    author_url: Optional[str] = None
    url_cd: Optional[str] = None


class WaterfallDownloadRequest(BaseModel):
    items: List[WaterfallItemIn]
    force: bool = False


@router.get("/api/waterfall")
def api_waterfall(page: int = 1, range: str = "", category: str = "", sort: str = ""):
    cfg = get_current_config()
    per_page = int(cfg.get("waterfall_per_page", 30))
    safe_page = max(1, int(page))
    ranking_range = str(range or cfg.get("ranking_range", "daily")).strip()
    if ranking_range not in WATERFALL_RANGE_OPTIONS:
        ranking_range = "daily"
    safe_cat = str(category or "").strip()
    if safe_cat not in ALLOWED_CATEGORY_SLUGS:
        safe_cat = ""
    safe_sort = str(sort or "").strip()
    if safe_sort not in WATERFALL_SORT_OPTIONS:
        safe_sort = ""
    proxies = build_proxies(str(cfg.get("proxy", "")).strip())
    try:
        page_items, has_next = fetch_pektino_media(
            proxies,
            ranking_range,
            page=safe_page,
            per_page=per_page,
            category=safe_cat,
            sort=safe_sort,
        )
        existing_ids = _existing_video_ids(resolve_download_root(cfg["download_root"]))
        raw_normalized = [
            n for n in (normalize_waterfall_item(item) for item in page_items) if n is not None
        ]
        status_map = get_status_map([n["id"] for n in raw_normalized])
        follows, blocks = get_author_sets()

        items = []
        for normalized in raw_normalized:
            vid = normalized["id"]
            hist = status_map.get(vid)
            handle = normalize_handle(normalized.get("tweet_account"))
            author_rel = "follow" if handle in follows else ("block" if handle in blocks else None)
            normalized["downloaded"] = vid in existing_ids or hist == "downloaded"
            normalized["deleted_before"] = hist == "deleted"
            normalized["ignored"] = hist == "ignored"
            normalized["author_relation"] = author_rel
            items.append(normalized)

        return JSONResponse({
            "ok": True,
            "items": items,
            "categories": WATERFALL_CATEGORIES,
            "config": {"per_page": per_page},
            "pagination": {
                "page": safe_page,
                "per_page": per_page,
                "has_next": has_next,
            },
        })
    except Exception as exc:
        append_log(f"远程视频预览加载失败：{exc}")
        return JSONResponse({"ok": False, "error": str(exc)}, status_code=502)


@router.post("/api/waterfall/settings")
def save_waterfall_settings(body: WaterfallSettingsRequest):
    try:
        per_page = int(body.per_page)
        if per_page not in ALLOWED_WATERFALL_PAGE_SIZES:
            per_page = 30
        with config_lock:
            cfg = load_config()
            cfg["waterfall_per_page"] = per_page
            save_config(cfg)
        append_log("远程视频配置已保存")
        return JSONResponse({"ok": True, "config": {"per_page": per_page}})
    except Exception as exc:
        append_log(f"远程视频配置保存失败：{exc}")
        return JSONResponse({"ok": False, "error": str(exc)}, status_code=400)


@router.get("/api/waterfall/source")
def api_waterfall_source(url_cd: str = ""):
    """按 url_cd 补全单个视频的 X 原帖链接与作者主页链接。"""
    cfg = get_current_config()
    proxies = build_proxies(str(cfg.get("proxy", "")).strip())
    try:
        info = fetch_movie_source_info(proxies, url_cd)
        return JSONResponse({"ok": True, **info})
    except ValueError as exc:
        return JSONResponse({"ok": False, "error": str(exc)}, status_code=400)
    except Exception as exc:
        append_log(f"获取原帖来源失败（url_cd={url_cd}）：{exc}")
        return JSONResponse({"ok": False, "error": str(exc)}, status_code=502)


@router.post("/api/waterfall/download")
def api_waterfall_download(body: WaterfallDownloadRequest):
    cfg = get_current_config()

    items = []
    for raw_item in body.items:
        data = raw_item.model_dump()
        if data.get("favorite") is None and data.get("favorite_count") is not None:
            data["favorite"] = data["favorite_count"]
        normalized = normalize_waterfall_item(data)
        if normalized is not None:
            items.append(normalized)
    if not items:
        return JSONResponse({"ok": False, "error": "没有可下载的视频"}, status_code=400)

    target_dir = resolve_download_root(cfg["download_root"])
    target_dir.mkdir(parents=True, exist_ok=True)

    archive_mode = str(cfg.get("archive_mode", "flat") or "flat")
    proxies = build_proxies(str(cfg.get("proxy", "")).strip())
    session = requests.Session()
    success_count, skip_count, fail_count = download_items(
        session,
        items,
        target_dir,
        len(items),
        proxies,
        archive_mode=archive_mode,
        respect_history=not body.force,
    )
    return JSONResponse({
        "ok": True,
        "target_dir": str(target_dir),
        "success": success_count,
        "skipped": skip_count,
        "failed": fail_count,
    })
