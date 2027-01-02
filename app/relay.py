"""把远端视频和封面经 NAS 的代理转发给客户端，透传 Range。"""
from typing import Optional

import anyio
import requests
from fastapi import Request
from starlette.responses import JSONResponse, Response, StreamingResponse

from app.config import get_current_config
from app.media_rules import check_cover_url, check_relay_video_url
from app.net import CHUNK_SIZE, build_proxies, open_url
from app.offload import CLEANUP, RELAY

_PASS_HEADERS = ("Content-Length", "Content-Range", "Accept-Ranges", "ETag", "Last-Modified")
_PASS_STATUS = {200, 206, 304, 416}


class _Upstream:
    """手动管理 open_url 的生命周期：响应发完或客户端断开时才关闭。"""

    def __init__(self, url: str, image: bool, headers: dict):
        policy = check_cover_url if image else check_relay_video_url
        proxies = build_proxies(str(get_current_config()["proxy"]))
        self._context = open_url(url, policy=policy, proxies=proxies, headers=headers)
        self.response: requests.Response = self._context.__enter__()

    def close(self) -> None:
        self._context.__exit__(None, None, None)


async def _chunks(upstream: _Upstream):
    stream = upstream.response.raw.stream(CHUNK_SIZE, decode_content=False)
    while chunk := await RELAY.run(next, stream, b""):
        yield chunk


async def _close(upstream: _Upstream) -> None:
    # 客户端断开时当前任务已被取消，要挡住取消才能把连接关完
    with anyio.CancelScope(shield=True):
        await CLEANUP.run(upstream.close)


class _RelayResponse(StreamingResponse):
    def __init__(self, upstream: _Upstream, **kwargs):
        self._upstream = upstream
        super().__init__(_chunks(upstream), **kwargs)

    async def __call__(self, scope, receive, send) -> None:
        try:
            await super().__call__(scope, receive, send)
        finally:
            # 无论正常结束还是客户端中途断开，都要放掉上游连接
            await _close(self._upstream)


def _content_type(upstream: requests.Response, image: bool) -> Optional[str]:
    """只放行预期的媒体类型。转发 HTML 会让第三方脚本在后台同源下执行。"""
    declared = upstream.headers.get("Content-Type", "").split(";")[0].strip().lower()
    if image:
        return declared if declared.startswith("image/") and declared != "image/svg+xml" else None
    if declared.startswith("video/"):
        return declared
    return "video/mp4" if declared in {"", "application/octet-stream", "binary/octet-stream", "application/mp4"} else None


def _error(status: int, message: str, detail: bool) -> Response:
    return JSONResponse({"detail": message} if detail else {"ok": False, "error": message}, status_code=status)


async def relay(request: Request, url: str, *, image: bool, detail: bool = False) -> Response:
    """detail=True 时按 Xtok 接口的错误格式返回，否则按网页后台的格式。"""
    headers = {name: request.headers[name] for name in ("range", "if-range", "if-none-match")
               if name in request.headers}
    try:
        upstream = await RELAY.run(_Upstream, url, image, headers)
    except requests.RequestException:
        return _error(502, "NAS 无法连通视频源，请检查网络或代理", detail)
    except ValueError as exc:
        return _error(400, str(exc), detail)

    response = upstream.response
    content_type = _content_type(response, image)
    encoded = response.headers.get("Content-Encoding", "identity").lower() not in {"", "identity"}
    if response.status_code not in _PASS_STATUS or encoded or (
            content_type is None and response.status_code in {200, 206}):
        await _close(upstream)
        status = response.status_code if response.status_code in {404, 410} else 502
        return _error(status, f"视频源返回异常（HTTP {response.status_code}）", detail)

    passed = {name: response.headers[name] for name in _PASS_HEADERS if name in response.headers}
    if response.status_code in {200, 206}:
        passed.setdefault("Accept-Ranges", "bytes")
    passed["Cache-Control"] = "private, max-age=86400" if image else "private, max-age=300"
    return _RelayResponse(upstream, status_code=response.status_code, headers=passed,
                          media_type=content_type or "application/octet-stream")
