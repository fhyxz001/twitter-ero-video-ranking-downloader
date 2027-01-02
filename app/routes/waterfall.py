"""远程视频路由：远端榜单浏览、代理播放与选择下载。"""
from typing import Any, List

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from app.config import (
    ALLOWED_SOURCES,
    ALLOWED_WATERFALL_PAGE_SIZES,
    config_lock,
    ensure_savable,
    get_current_config,
    load_config,
    save_config,
)
from app.history import get_item_statuses, normalize_handle
from app.library import library
from app.logging_utils import append_log
from app.media_api import normalize_waterfall_item
from app.net import build_proxies
from app.offload import site_bound
from app.relay import relay
from app.routes.admin import QueueIn, enqueue
from app.security import require_admin
from app.source_specs import SOURCE_SPECS, resolve_range
from app.sources import fetch_media_items, get_sources_info, resolve_source_links
from app.sync import get_author_sets

router = APIRouter(dependencies=[Depends(require_admin)])


class WaterfallSettingsRequest(BaseModel):
    per_page: int = 30


class WaterfallDownloadRequest(BaseModel):
    items: List[Any] = Field(max_length=100)
    force: bool = False


@router.get("/api/sources")
def api_sources():
    cfg = get_current_config()
    return JSONResponse({
        "ok": True,
        "default": cfg["default_source"],
        "default_source": cfg["default_source"],
        "sources": get_sources_info(cfg["enabled_sources"]),
    })


@router.get("/api/waterfall")
@site_bound
def api_waterfall(
    page: int = 1,
    range: str = "",
    category: str = "",
    sort: str = "",
    source: str = "",
    seed: str = "",
    refresh: bool = False,
):
    cfg = get_current_config()
    per_page = int(cfg["waterfall_per_page"])
    safe_page = max(1, int(page))
    enabled_sources = list(cfg["enabled_sources"])
    active_source = str(source or cfg["default_source"]).strip().lower()
    if active_source not in ALLOWED_SOURCES:
        return JSONResponse({"ok": False, "error": "不支持的数据源"}, status_code=400)
    if active_source not in enabled_sources:
        return JSONResponse(
            {"ok": False, "error": f"数据源 {SOURCE_SPECS[active_source]['label']} 已在设置中关闭"},
            status_code=400,
        )
    try:
        page_items, has_next = fetch_media_items(
            build_proxies(str(cfg["proxy"])),
            source=active_source,
            ranking_range=resolve_range(active_source, range or cfg["ranking_range"]),
            page=safe_page,
            per_page=per_page,
            category=category,
            sort=sort,
            seed=seed[:64],
            refresh=refresh,
        )
    except ValueError as exc:
        append_log(f"远程视频预览加载失败（source={active_source}）：{exc}")
        return JSONResponse({"ok": False, "error": str(exc)}, status_code=502)

    items = [n for n in map(normalize_waterfall_item, page_items) if n is not None]
    status_map = get_item_statuses(items)
    follows, blocks = get_author_sets()
    for item in items:
        status = status_map.get(item["id"])
        entry = library.find(item["id"], source=item["source"], url_cd=item["url_cd"] or "", url=item["url"])
        handle = normalize_handle(item.get("tweet_account"))
        item["media_key"] = entry.key if entry else None
        item["downloaded"] = entry is not None or status == "downloaded"
        item["deleted_before"] = entry is None and status == "deleted"
        item["ignored"] = status == "ignored"
        item["author_relation"] = "follow" if handle in follows else ("block" if handle in blocks else None)
    return JSONResponse({
        "ok": True,
        "source": active_source,
        "sources": get_sources_info(enabled_sources),
        "items": items,
        "categories": [{"slug": c["id"], "label": c["label"]} for c in SOURCE_SPECS[active_source]["categories"]],
        "config": {"per_page": per_page},
        "pagination": {
            "page": safe_page,
            "per_page": per_page,
            "has_next": has_next,
        },
    })


@router.post("/api/waterfall/settings")
def save_waterfall_settings(body: WaterfallSettingsRequest):
    per_page = body.per_page if body.per_page in ALLOWED_WATERFALL_PAGE_SIZES else 30
    ensure_savable()
    try:
        with config_lock:
            cfg = load_config()
            cfg["waterfall_per_page"] = per_page
            save_config(cfg)
    except (ValueError, OSError) as exc:
        append_log(f"远程视频配置保存失败：{exc}")
        return JSONResponse({"ok": False, "error": str(exc)}, status_code=400)
    append_log("远程视频配置已保存")
    return JSONResponse({"ok": True, "config": {"per_page": per_page}})


@router.get("/api/waterfall/source")
@site_bound
def api_waterfall_source(url_cd: str = "", source: str = "pektino", clip_id: str = ""):
    """按 url_cd（Pektino）或 clip_id（TwiClip）补全单个视频的 X 原帖与作者主页链接。"""
    try:
        info = resolve_source_links(build_proxies(str(get_current_config()["proxy"])),
                                    source=source, url_cd=url_cd, clip_id=clip_id)
    except ValueError as exc:
        return JSONResponse({"ok": False, "error": str(exc)}, status_code=400)
    return JSONResponse({"ok": True, **info})


@router.post("/api/waterfall/download")
def api_waterfall_download(body: WaterfallDownloadRequest):
    """旧版网页的下载接口，等同 POST /api/admin/queue；下载在后台进行，这里只返回入队结果。"""
    if not body.items:
        return JSONResponse({"ok": False, "error": "没有可下载的视频"}, status_code=400)
    results = enqueue(QueueIn(items=body.items, force=body.force))["results"]
    accepted = sum(1 for r in results if r["ok"])
    skipped = sum(1 for r in results if r["code"] in {"downloaded", "deleted", "ignored", "blocked"})
    return JSONResponse({"ok": True, "success": accepted, "skipped": skipped,
                         "failed": len(results) - accepted - skipped, "results": results})


@router.get("/api/waterfall/proxy-video")
async def api_waterfall_proxy_video(request: Request, url: str = ""):
    """通过后端配置的代理流式转发远程视频，并透传 Range 支持进度拖动。"""
    return await relay(request, url.strip(), image=False)


@router.get("/api/waterfall/proxy-image")
async def api_waterfall_proxy_image(request: Request, url: str = ""):
    """同上，用于浏览器无法直连图床时显示封面。"""
    return await relay(request, url.strip(), image=True)
