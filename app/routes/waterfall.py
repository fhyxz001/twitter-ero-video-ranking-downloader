"""远程视频路由：远端榜单浏览与选择下载。"""
from pathlib import Path
from typing import List, Optional

import requests
from fastapi import APIRouter
from fastapi.responses import JSONResponse, RedirectResponse
from pydantic import BaseModel

from app.config import (
    ALLOWED_CATEGORY_SLUGS,
    ALLOWED_SOURCES,
    ALLOWED_WATERFALL_PAGE_SIZES,
    DEFAULT_SOURCE,
    POSTER_VIDEO_EXTS,
    SOURCE_IDS,
    WATERFALL_CATEGORIES,
    config_lock,
    get_current_config,
    load_config,
    resolve_download_root,
    save_config,
)
from app.downloader import build_proxies, download_items
from app.history import get_author_sets, get_status_map, normalize_handle
from app.logging_utils import append_log
from app.media_api import normalize_waterfall_item
from app.sources import (
    LAZY_RESOLVE_SOURCES,
    SOURCE_SPECS,
    fetch_media_items,
    get_sources_info,
    resolve_direct_media_url,
    resolve_source_links,
)

_ALLOWED_QUERY_SORTS = {"pv", "favorite", "newest", "duration_desc"}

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
    preview_url: Optional[str] = None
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
    source: Optional[str] = None
    source_clip_id: Optional[str] = None
    likes_estimated: Optional[bool] = None


class WaterfallDownloadRequest(BaseModel):
    items: List[WaterfallItemIn]
    force: bool = False


@router.get("/api/sources")
def api_sources():
    cfg = get_current_config()
    enabled = cfg.get("enabled_sources") or list(SOURCE_IDS)
    default_source = str(cfg.get("default_source", DEFAULT_SOURCE) or DEFAULT_SOURCE)
    return JSONResponse({
        "ok": True,
        "default_source": default_source,
        "sources": get_sources_info(enabled),
    })


@router.get("/api/waterfall")
def api_waterfall(
    page: int = 1,
    range: str = "",
    category: str = "",
    sort: str = "",
    source: str = "",
    seed: str = "",
):
    cfg = get_current_config()
    per_page = int(cfg.get("waterfall_per_page", 30))
    safe_page = max(1, int(page))
    enabled_sources = list(cfg.get("enabled_sources") or SOURCE_IDS)
    default_source = str(cfg.get("default_source", DEFAULT_SOURCE) or DEFAULT_SOURCE).strip().lower()
    active_source = str(source or default_source).strip().lower()
    if active_source not in ALLOWED_SOURCES:
        return JSONResponse({"ok": False, "error": f"不支持的数据源：{active_source}"}, status_code=400)
    if active_source not in enabled_sources:
        return JSONResponse(
            {"ok": False, "error": f"数据源 {active_source} 已在设置中关闭"},
            status_code=400,
        )

    spec = SOURCE_SPECS[active_source]
    allowed_ranges = spec["ranges"]
    ranking_range = str(range or cfg.get("ranking_range", "daily")).strip()
    if ranking_range not in allowed_ranges:
        ranking_range = "daily" if "daily" in allowed_ranges else allowed_ranges[0]

    safe_cat = str(category or "").strip()
    if not spec["supports_category"] or safe_cat not in ALLOWED_CATEGORY_SLUGS:
        safe_cat = ""
    safe_sort = str(sort or "").strip()
    if safe_sort not in _ALLOWED_QUERY_SORTS:
        safe_sort = ""
    proxies = build_proxies(str(cfg.get("proxy", "")).strip())
    try:
        page_items, has_next = fetch_media_items(
            proxies,
            source=active_source,
            ranking_range=ranking_range,
            page=safe_page,
            per_page=per_page,
            category=safe_cat,
            sort=safe_sort,
            seed=seed,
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
            "source": active_source,
            "sources": get_sources_info(enabled_sources),
            "items": items,
            "categories": WATERFALL_CATEGORIES if spec["supports_category"] else [],
            "config": {"per_page": per_page},
            "pagination": {
                "page": safe_page,
                "per_page": per_page,
                "has_next": has_next,
            },
        })
    except Exception as exc:
        append_log(f"远程视频预览加载失败（source={active_source}）：{exc}")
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


@router.get("/api/waterfall/play/{source}/{clip_id}.mp4")
def api_waterfall_play(source: str, clip_id: str):
    """为延迟解析源（eporner / xvideos / xnxx）现解析直链 MP4 并 302 跳转。"""
    src = str(source or "").strip().lower()
    if src not in LAZY_RESOLVE_SOURCES:
        return JSONResponse({"ok": False, "error": f"不支持延迟播放的数据源：{src}"}, status_code=400)
    cfg = get_current_config()
    proxies = build_proxies(str(cfg.get("proxy", "")).strip())
    try:
        mp4_url = resolve_direct_media_url(proxies, src, clip_id)
    except ValueError as exc:
        return JSONResponse({"ok": False, "error": str(exc)}, status_code=400)
    except Exception as exc:
        append_log(f"播放直链解析失败（{src}/{clip_id}）：{exc}")
        return JSONResponse({"ok": False, "error": str(exc)}, status_code=502)
    return RedirectResponse(url=mp4_url, status_code=302, headers={"Cache-Control": "no-store"})


@router.get("/api/waterfall/source")
def api_waterfall_source(url_cd: str = "", source: str = "pektino", clip_id: str = ""):
    """按 url_cd（Pektino）或 clip_id（TwiClip）补全单个视频的 X 原帖与作者主页链接。"""
    cfg = get_current_config()
    proxies = build_proxies(str(cfg.get("proxy", "")).strip())
    try:
        info = resolve_source_links(proxies, source=source, url_cd=url_cd, clip_id=clip_id)
        return JSONResponse({"ok": True, **info})
    except ValueError as exc:
        return JSONResponse({"ok": False, "error": str(exc)}, status_code=400)
    except Exception as exc:
        append_log(f"获取原帖来源失败（source={source}, url_cd={url_cd}, clip_id={clip_id}）：{exc}")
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
