"""本地视频路由：媒体浏览（服务端分页/排序）、缩略图、预览、删除、换封面。"""
from pathlib import Path
from typing import List, Optional

from fastapi import APIRouter, File, Form, UploadFile
from fastapi.responses import FileResponse, JSONResponse, RedirectResponse
from pydantic import BaseModel

from app.config import (
    IMAGE_EXTS,
    POSTER_VIDEO_EXTS,
    get_current_config,
    resolve_poster_root,
)
from app.history import record_video_status
from app.logging_utils import append_log
from app.poster import (
    POSTER_MAX_PAGE_SIZE,
    SORT_OPTIONS,
    invalidate_scan_cache,
    is_streaming_url,
    read_strm_target,
    resolve_media_folder,
    sort_poster_items,
    _collect_poster_items,
    _get_or_create_thumb,
    _media_folders,
)

router = APIRouter()


class PosterDeleteRequest(BaseModel):
    folder: str = ""
    stems: List[str] = []


@router.get("/api/poster")
def api_poster_all(
    folder: Optional[str] = None,
    q: Optional[str] = None,
    page: int = 1,
    page_size: int = 20,
    sort: str = "time_desc",
):
    cfg = get_current_config()
    root = resolve_poster_root(cfg)
    folder_param = folder if folder else None
    if folder_param is not None and resolve_media_folder(root, folder_param) is None:
        return JSONResponse({"ok": False, "error": "无效文件夹"}, status_code=400)

    safe_page = max(1, int(page))
    safe_page_size = min(max(1, int(page_size)), POSTER_MAX_PAGE_SIZE)
    sort_key = sort if sort in SORT_OPTIONS else "time_desc"

    all_items = _collect_poster_items(root, folder=folder_param)
    keyword = str(q or "").strip().lower()
    if keyword:
        all_items = [
            item
            for item in all_items
            if keyword in str(item.get("video", "")).lower()
            or keyword in str(item.get("stem", "")).lower()
            or keyword in str(item.get("folder", "")).lower()
            or keyword in str(item.get("tweet_account") or "").lower()
            or keyword in str(item.get("meta_title") or "").lower()
        ]
    ordered = sort_poster_items(all_items, sort_key)
    total = len(ordered)
    start = (safe_page - 1) * safe_page_size
    page_items = ordered[start:start + safe_page_size]

    return JSONResponse({
        "ok": True,
        "folder": folder_param,
        "folders": _media_folders(root),
        "items": page_items,
        "pagination": {
            "page": safe_page,
            "page_size": safe_page_size,
            "total": total,
            "has_next": start + safe_page_size < total,
        },
    })


@router.get("/api/poster-thumb")
def api_thumb(folder: str = "", name: str = ""):
    cfg = get_current_config()
    root = resolve_poster_root(cfg)
    directory = resolve_media_folder(root, folder)
    if directory is None or "/" in name or "\\" in name:
        return JSONResponse({"error": "无效路径"}, status_code=400)
    path = directory / name
    if not path.exists() or not path.is_file():
        return JSONResponse({"error": "文件不存在"}, status_code=404)
    resolved = path.resolve()
    if not resolved.is_relative_to(root.resolve()):
        return JSONResponse({"error": "禁止访问"}, status_code=403)
    # 生成 WebP 缩略图
    thumb_path = _get_or_create_thumb(resolved)
    mimetype = "image/webp" if thumb_path.suffix.lower() == ".webp" else None
    return FileResponse(
        str(thumb_path),
        media_type=mimetype,
        headers={"Cache-Control": "public, max-age=86400"},
    )


@router.get("/api/poster-video")
def api_video(folder: str = "", name: str = ""):
    cfg = get_current_config()
    root = resolve_poster_root(cfg)
    directory = resolve_media_folder(root, folder)
    if directory is None or "/" in name or "\\" in name:
        return JSONResponse({"error": "无效路径"}, status_code=400)
    path = directory / name
    if not path.exists() or not path.is_file():
        return JSONResponse({"error": "文件不存在"}, status_code=404)
    if path.suffix.lower() not in POSTER_VIDEO_EXTS:
        return JSONResponse({"error": "不是视频文件"}, status_code=400)
    resolved = path.resolve()
    if not resolved.is_relative_to(root.resolve()):
        return JSONResponse({"error": "禁止访问"}, status_code=403)
    if resolved.suffix.lower() == ".strm":
        target = read_strm_target(resolved)
        if not target:
            return JSONResponse({"error": "strm 文件内容为空或无效"}, status_code=400)
        if is_streaming_url(target):
            return RedirectResponse(target, status_code=302)
        target_path = Path(target)
        if not target_path.exists() or not target_path.is_file():
            return JSONResponse({"error": "strm 指向的本地文件不存在"}, status_code=404)
        return FileResponse(str(target_path))
    return FileResponse(str(resolved))


@router.post("/api/poster/delete")
def api_delete(body: PosterDeleteRequest):
    folder = body.folder
    stems = body.stems
    cfg = get_current_config()
    root = resolve_poster_root(cfg)
    directory = resolve_media_folder(root, folder)
    if directory is None:
        return JSONResponse({"ok": False, "error": "无效文件夹"}, status_code=400)
    deleted = []
    for stem in stems:
        stem_str = str(stem)
        if "/" in stem_str or "\\" in stem_str:
            continue
        for p in list(directory.iterdir()):
            if p.stem == stem_str and p.suffix.lower() in POSTER_VIDEO_EXTS | IMAGE_EXTS:
                p.unlink(missing_ok=True)
                deleted.append(p.name)
        meta_file = directory / f"{stem_str}.meta.json"
        if meta_file.is_file():
            meta_file.unlink(missing_ok=True)
            deleted.append(meta_file.name)
        # 在 SQLite 中记为已删除，避免后续定时任务重复下载回来
        record_video_status(stem_str, "deleted")
    invalidate_scan_cache()
    if deleted:
        append_log(f"已删除 {len(deleted)} 个文件（{folder or '根目录'}）")
    return JSONResponse({"ok": True, "deleted": deleted})


@router.post("/api/poster/replace-cover")
def api_replace_cover(
    folder: str = Form(""),
    stem: str = Form(...),
    file: UploadFile = File(...),
):
    cfg = get_current_config()
    root = resolve_poster_root(cfg)
    directory = resolve_media_folder(root, folder)
    if directory is None or "/" in stem or "\\" in stem:
        return JSONResponse({"ok": False, "error": "无效路径"}, status_code=400)
    suffix = Path(file.filename or "cover.jpg").suffix.lower() or ".jpg"
    if suffix not in IMAGE_EXTS:
        return JSONResponse({"ok": False, "error": "不支持的图片格式"}, status_code=400)
    # Remove old thumb files for this stem
    for p in list(directory.iterdir()):
        if p.stem == stem and p.suffix.lower() in IMAGE_EXTS:
            p.unlink(missing_ok=True)
    new_path = directory / f"{stem}{suffix}"
    content = file.file.read()
    new_path.write_bytes(content)
    invalidate_scan_cache()
    append_log(f"已替换封面：{folder or '根目录'}/{stem}{suffix}")
    return JSONResponse({"ok": True, "thumb": new_path.name})
