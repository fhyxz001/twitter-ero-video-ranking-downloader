"""对外开放下载接口：凭 key 提交下载任务，并按 task_id 查询进度。"""
from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from app.logging_utils import append_log
from app.open_download import (
    TooManyTasks,
    create_task,
    get_task,
    normalize_url,
    resolve_target_path,
    verify_key,
)
from app.security import FailureLimiter, client_ip

router = APIRouter()
key_limiter = FailureLimiter(limit=10, window=300)


class OpenDownloadRequest(BaseModel):
    url: str
    path: str
    key: str = ""
    overwrite: bool = False


def _error(message: str, status_code: int) -> JSONResponse:
    return JSONResponse({"ok": False, "error": message}, status_code=status_code)


@router.post("/api/open/download")
def api_open_download(body: OpenDownloadRequest, request: Request):
    """异步下载：校验 key 与参数后立即返回 task_id。"""
    ip = client_ip(request)
    if key_limiter.retry_after(ip):
        return _error("key 错误次数过多，请稍后再试", 429)
    if not verify_key(body.key):
        key_limiter.fail(ip)
        return _error("key 无效或未在设置中启用", 401)

    url = normalize_url(body.url)
    if not url:
        return _error("下载链接必须是 http/https 直链", 400)
    try:
        target = resolve_target_path(body.path, url)
        if target.exists() and not body.overwrite:
            return _error("目标文件已存在，如需替换请传 overwrite: true", 409)
        target.parent.mkdir(parents=True, exist_ok=True)
        task = create_task(url, target, body.overwrite)
    except ValueError as exc:
        return _error(str(exc), 400)
    except FileExistsError as exc:
        return _error(str(exc), 409)
    except TooManyTasks as exc:
        return _error(str(exc), 429)
    except OSError:
        return _error("无法创建目标目录，请检查权限", 400)
    append_log(f"收到外部下载请求：{target}")
    return JSONResponse({"ok": True, "task": task})


@router.get("/api/open/download/{task_id}")
def api_open_download_status(task_id: str):
    task = get_task(task_id)
    if not task:
        return JSONResponse(
            {"ok": False, "error": "任务不存在或已过期"},
            status_code=404,
        )
    return JSONResponse({"ok": True, "task": task})
