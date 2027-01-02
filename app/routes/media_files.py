"""视频与图片文件响应，网页后台和手机接口共用。"""
from pathlib import Path

from starlette.responses import FileResponse, RedirectResponse, Response

from fastapi import HTTPException

from app.poster import _get_or_create_thumb, is_streaming_url, read_strm_target, resolve_strm_file

# 不依赖系统的 mimetypes 注册表，精简镜像和 Windows 上的结果才一致
_MEDIA_TYPES = {
    ".mp4": "video/mp4", ".m4v": "video/mp4", ".mov": "video/quicktime", ".webm": "video/webm",
    ".mkv": "video/x-matroska", ".avi": "video/x-msvideo", ".flv": "video/x-flv", ".wmv": "video/x-ms-wmv",
    ".jpg": "image/jpeg", ".jpeg": "image/jpeg", ".png": "image/png", ".webp": "image/webp", ".gif": "image/gif",
}


def file_response(path: Path, cache_control: str) -> FileResponse:
    return FileResponse(path, media_type=_MEDIA_TYPES.get(path.suffix.lower(), "application/octet-stream"),
                        headers={"Cache-Control": cache_control})


def video_response(path: Path) -> Response:
    """视频文件（支持 Range）；.strm 跳转到它引用的地址或本地视频。"""
    if path.suffix.lower() == ".strm":
        target = read_strm_target(path)
        if not target:
            raise HTTPException(400, "strm 文件内容为空或无效")
        if is_streaming_url(target):
            # 不缓存跳转，否则改写 strm 后不生效
            return RedirectResponse(target, status_code=302, headers={"Cache-Control": "no-store"})
        local = resolve_strm_file(target)
        if local is None:
            raise HTTPException(404, "strm 指向的本地视频不存在")
        path = local
    return file_response(path, "private, max-age=3600")


def cover_response(path: Path, thumb: bool = True) -> FileResponse:
    return file_response(_get_or_create_thumb(path) if thumb else path, "private, max-age=86400")
