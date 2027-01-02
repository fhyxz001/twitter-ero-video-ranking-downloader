"""本地视频路由：媒体浏览（服务端分页/排序）、缩略图、预览、删除、换封面。"""
import os
from io import BytesIO
from pathlib import Path
from typing import List, Optional

from fastapi import APIRouter, Depends, File, Form, HTTPException, UploadFile
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from app.config import (
    IMAGE_EXTS,
    POSTER_VIDEO_EXTS,
    get_current_config,
    resolve_poster_root,
)
from app.images import FORMAT_EXTS, ImageTooLarge, open_image
from app.library import library, pick_cover
from app.logging_utils import append_log
from app.poster import (
    POSTER_MAX_PAGE_SIZE,
    SORT_OPTIONS,
    invalidate_scan_cache,
    resolve_media_folder,
    sort_poster_items,
    _collect_poster_items,
    _media_folders,
)
from app.routes.media_files import cover_response, video_response
from app.security import require_admin
from app.transfer import write_atomic
from app.xtok_download import queue

router = APIRouter(dependencies=[Depends(require_admin)])

MAX_COVER_UPLOAD = 20 * 1024 * 1024


class PosterDeleteRequest(BaseModel):
    folder: str = ""
    # 列表项的 video 字段（带扩展名的文件名），同名不同扩展名的视频互不影响
    videos: List[str] = Field(min_length=1, max_length=1000)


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


def _media_file(folder: str, name: str, allowed_exts: set) -> Path:
    """解析本地视频目录中的文件；越界、类型不符或不存在时抛 HTTPException。"""
    root = resolve_poster_root(get_current_config())
    directory = resolve_media_folder(root, folder)
    if directory is None or not name or "/" in name or "\\" in name or "\x00" in name:
        raise HTTPException(400, "无效路径")
    path = directory / name
    if path.suffix.lower() not in allowed_exts:
        raise HTTPException(400, "不支持的文件类型")
    if not path.is_file():
        raise HTTPException(404, "文件不存在")
    resolved = path.resolve()
    if not resolved.is_relative_to(root.resolve()) or resolved.suffix.lower() not in allowed_exts:
        raise HTTPException(403, "禁止访问")
    return resolved


@router.get("/api/poster-thumb")
def api_thumb(folder: str = "", name: str = ""):
    return cover_response(_media_file(folder, name, IMAGE_EXTS))


@router.api_route("/api/poster-video", methods=["GET", "HEAD"])
def api_video(folder: str = "", name: str = ""):
    return video_response(_media_file(folder, name, POSTER_VIDEO_EXTS))


@router.post("/api/poster/delete")
def api_delete(body: PosterDeleteRequest):
    """只删除指定的视频文件，以及只属于它的封面和元数据。"""
    root = resolve_poster_root(get_current_config())
    directory = resolve_media_folder(root, body.folder)
    if directory is None:
        return JSONResponse({"ok": False, "error": "无效文件夹"}, status_code=400)
    present = {p.name: p for p in directory.iterdir() if p.is_file() and p.suffix.lower() in POSTER_VIDEO_EXTS}
    names = list(dict.fromkeys(body.videos))
    missing = [name for name in names if name not in present]
    if missing:
        # 先全部核对再动手，避免删到一半才发现列表已经过期
        return JSONResponse({"ok": False, "error": f"视频不存在或已被移走：{missing[0][:100]}"}, status_code=404)
    deleted: List[str] = []
    kept: List[str] = []
    failed: List[str] = []
    for name in names:
        try:
            entry = library.entry_at(present[name]) or library.add(present[name])
            removed, retained = queue.remove_video(entry)
        except OSError:
            failed.append(name)
            continue
        deleted += removed
        kept += retained
    kept = [name for name in dict.fromkeys(kept) if name not in deleted]
    if deleted:
        append_log(f"已删除 {len(deleted)} 个文件（{body.folder or '根目录'}）")
    if failed:
        return JSONResponse({"ok": False, "deleted": deleted, "kept": kept,
                             "error": f"{len(failed)} 个视频无法删除，请检查目录权限"}, status_code=500)
    return JSONResponse({"ok": True, "deleted": deleted, "kept": kept})


@router.post("/api/poster/replace-cover")
def api_replace_cover(
    folder: str = Form(""),
    stem: str = Form(...),
    file: UploadFile = File(...),
):
    cfg = get_current_config()
    root = resolve_poster_root(cfg)
    directory = resolve_media_folder(root, folder)
    if directory is None or "/" in stem or "\\" in stem or "\x00" in stem:
        return JSONResponse({"ok": False, "error": "无效路径"}, status_code=400)
    siblings = [p for p in directory.iterdir() if p.stem == stem]
    if not any(p.suffix.lower() in POSTER_VIDEO_EXTS for p in siblings):
        return JSONResponse({"ok": False, "error": "没有找到对应的视频"}, status_code=404)
    content = file.file.read(MAX_COVER_UPLOAD + 1)
    if len(content) > MAX_COVER_UPLOAD:
        return JSONResponse({"ok": False, "error": "图片不能超过 20 MB"}, status_code=413)
    # 以文件内容为准判断格式，不信任文件名
    try:
        with open_image(BytesIO(content)) as image:
            image.load()
            suffix = FORMAT_EXTS[image.format]
    except ImageTooLarge as exc:
        return JSONResponse({"ok": False, "error": str(exc)}, status_code=400)
    except Exception:
        return JSONResponse({"ok": False, "error": "不是有效的图片（支持 JPG、PNG、WebP、GIF）"}, status_code=400)
    new_path = directory / f"{stem}{suffix}"
    try:
        # 新封面落盘后再删旧的，中途失败不会丢掉原封面。只删正在当封面用的那张，其他同名图片不动
        previous = pick_cover(p for p in siblings if p.suffix.lower() in IMAGE_EXTS)
        write_atomic(new_path, content)
        if previous is not None and os.path.normcase(previous) != os.path.normcase(new_path):
            previous.unlink(missing_ok=True)
    except OSError:
        return JSONResponse({"ok": False, "error": "无法写入封面，请检查目录权限"}, status_code=500)
    invalidate_scan_cache()
    library.invalidate()
    append_log(f"已替换封面：{folder or '根目录'}/{stem}{suffix}")
    return JSONResponse({"ok": True, "thumb": new_path.name})
