"""FastAPI 应用装配：中间件、路由注册、生命周期、SPA 兜底。"""
import sqlite3
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from starlette.datastructures import MutableHeaders
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.middleware.gzip import DEFAULT_EXCLUDED_CONTENT_TYPES, GZipMiddleware

from app import poster as poster_cache
from app import rank_poster as rank_cache
from app.config import ConfigBroken, get_current_config
from app.downloader import restore_last_run, scheduler, update_schedule, watch_config
from app.logging_utils import append_log
from app.paths import STATIC_PATH, VUE_DIST
from app.routes import admin, history, open_download, poster, rank_poster, system, waterfall, xtok
from app.security import AuthRequired, HostNotAllowed, RequestGuard, add_security_headers


@asynccontextmanager
async def lifespan(app: FastAPI):
    # startup
    cfg = get_current_config()
    try:
        xtok.start_xtok()
        restore_last_run()
    except (OSError, sqlite3.Error) as exc:
        append_log(f"下载队列无法启动，请检查持久化目录：{exc}")
    if not scheduler.running:
        scheduler.start()
    update_schedule(cfg)
    watch_config()
    poster_cache.prune_cache(poster_cache.THUMB_CACHE_DIR, "*.webp", poster_cache.THUMB_MAX_AGE)
    poster_cache.prune_cache(rank_cache.CACHE_DIR, "*.jpg", rank_cache.CACHE_MAX_AGE)
    append_log("服务启动完成")
    yield
    # shutdown
    if scheduler.running:
        scheduler.shutdown(wait=False)
    xtok.stop_xtok()
    append_log("服务已停止")


# 关闭自带的 /docs 与 /openapi.json：接口约定以仓库文档为准，不对局域网公开接口清单
app = FastAPI(title="twitter-ero-video-ranking-downloader", lifespan=lifespan,
              docs_url=None, redoc_url=None, openapi_url=None)


class StaticCache:
    """静态资源缓存策略：只有文件名带哈希的构建产物可以长期缓存。"""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        async def cached_send(message):
            if message["type"] == "http.response.start" and message["status"] in {200, 206, 304}:
                hashed = scope["path"].startswith("/static/dist/assets/")
                MutableHeaders(scope=message)["Cache-Control"] = (
                    "public, max-age=31536000, immutable" if hashed else "public, max-age=3600")
            await send(message)
        await self.app(scope, receive, cached_send)


app.mount("/static", StaticCache(StaticFiles(directory=str(STATIC_PATH))), name="static")

# 注意：不挂 CORSMiddleware。生产环境前后端同源（前端由本服务托管），
# 开发环境走 vite proxy，均无需跨域；放开 CORS 会让任意网页可跨域调用
# 删除文件、触发下载等接口。
# 后添加的在外层：RequestGuard 最先看到请求，最后处理响应头。
# 视频、图片和 Range 响应不能压缩，否则 Content-Length 对不上、播放器无法拖动；
# 新版 Starlette 默认已排除这几类，这里再补上按原始字节转发的类型
app.add_middleware(GZipMiddleware, minimum_size=500,
                   exclude_content_types=(*DEFAULT_EXCLUDED_CONTENT_TYPES, "application/octet-stream"))
app.add_middleware(RequestGuard, upload_paths={"/api/poster/replace-cover": 25 * 1024 * 1024})


# ── 错误格式：手机接口用 {"detail"}，网页后台用 {"ok": false, "error"} ──

def _error(request: Request, status: int, message: str, headers=None, **extra) -> JSONResponse:
    if request.scope["path"].startswith("/api/xtok/"):
        body = {"detail": message}
    else:
        body = {"ok": False, "error": message, **extra}
    return JSONResponse(body, status_code=status, headers=headers)


@app.exception_handler(AuthRequired)
def auth_required(request: Request, exc: AuthRequired):
    return _error(request, 401, "请先登录", code="auth_required")


@app.exception_handler(HostNotAllowed)
def host_not_allowed(request: Request, exc: HostNotAllowed):
    return _error(request, 403, "后台还没有设置密码，为防止外部网页冒用，暂不接受通过这个域名访问。"
                                "请改用 NAS 的 IP 地址打开并设置后台密码，或把这个地址加入环境变量 TRUSTED_ORIGINS",
                  code="host_not_allowed")


@app.exception_handler(ConfigBroken)
def config_broken(request: Request, exc: ConfigBroken):
    return _error(request, 409, str(exc), code="config_broken")


@app.exception_handler(StarletteHTTPException)
def http_error(request: Request, exc: StarletteHTTPException):
    return _error(request, exc.status_code, str(exc.detail), headers=getattr(exc, "headers", None))


@app.exception_handler(RequestValidationError)
def invalid_request(request: Request, exc: RequestValidationError):
    fields = sorted({str(part) for err in exc.errors() for part in err["loc"][1:2]})
    message = f"参数不合法：{'、'.join(fields)}" if fields else "参数不合法"
    # 手机接口约定参数错误返回 400；其余沿用框架原有的 422
    return _error(request, 400 if request.scope["path"].startswith("/api/xtok/") else 422, message)


@app.exception_handler(sqlite3.Error)
def database_error(request: Request, exc: sqlite3.Error):
    append_log(f"数据库错误：{exc}")
    return _error(request, 503, "NAS 状态数据库不可用，请检查持久化目录")


@app.exception_handler(Exception)
def unexpected_error(request: Request, exc: Exception):
    # 细节只进日志，不返回给客户端
    append_log(f"接口异常 {request.scope['path']}：{exc!r}")
    # 框架处理完未知异常会断开连接，要告诉客户端不再复用，否则紧接着的请求会失败
    response = _error(request, 500, "服务内部错误，请查看后台日志", headers={"Connection": "close"})
    # 框架在所有中间件之外处理未知异常，响应头要在这里补
    add_security_headers(request.scope["path"], response.headers)
    return response


app.include_router(system.public_router)
app.include_router(admin.public_router)
app.include_router(xtok.router)
app.include_router(open_download.router)
app.include_router(system.router)
app.include_router(admin.router)
app.include_router(waterfall.router)
app.include_router(poster.router)
app.include_router(rank_poster.router)
app.include_router(history.router)


# ── SPA 兜底路由（必须放在所有 API 路由之后） ──
@app.get("/{full_path:path}")
def spa_fallback(full_path: str):
    # 未知 API 路径返回 404 JSON，而不是把 index.html 吞给前端造成解析错误
    if full_path == "api" or full_path.startswith("api/"):
        return JSONResponse({"ok": False, "error": "接口不存在"}, status_code=404)
    index = VUE_DIST / "index.html"
    if not index.exists():
        return JSONResponse(
            {"ok": False, "error": "前端未构建，请在 frontend/ 目录运行 npm run build"},
            status_code=500,
        )
    # index 引用带哈希的脚本，必须每次校验，否则升级后会去找已删除的文件
    return FileResponse(str(index), headers={"Cache-Control": "no-cache"})
