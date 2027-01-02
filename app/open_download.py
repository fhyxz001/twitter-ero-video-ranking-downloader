"""对外开放下载接口：key 校验、异步下载任务与状态查询。

外部调用方提交「下载链接 + 目标路径」，任务在后台线程执行，接口立即
返回 task_id，避免大文件下载把调用方拖到超时。

安全边界：只能写入下载目录、本地视频目录和 open_download_dirs 里的目录；
默认不覆盖已有文件，也不访问内网地址。
"""
import hmac
import threading
import time
import uuid
from pathlib import Path
from typing import Dict, List, Optional
from urllib.parse import unquote, urlsplit

import requests

from app.config import IMAGE_EXTS, VIDEO_EXTS, get_current_config, resolve_download_root, resolve_poster_root
from app.library import library
from app.logging_utils import append_log
from app.net import any_http_url, build_proxies, normalize_target, public_http_url
from app.poster import invalidate_scan_cache
from app.transfer import TransferError, publish, stream_to_file

TASK_TTL_SECONDS = 3600  # 已完成任务保留 1 小时，便于调用方回查结果
MAX_TASKS = 200
MAX_ACTIVE = 50
MAX_PARALLEL = 3
ATTEMPTS = 2
RETRY_INTERVAL_SECONDS = 1.5
ALLOWED_EXTS = VIDEO_EXTS | IMAGE_EXTS | {".mp3", ".m4a", ".srt", ".ass", ".vtt"}

_tasks: Dict[str, dict] = {}
_tasks_lock = threading.Lock()
_slots = threading.BoundedSemaphore(MAX_PARALLEL)


class TooManyTasks(Exception):
    pass


def verify_key(key: str) -> bool:
    """校验外部调用方传入的 key；配置为空时该接口视为未开启。"""
    expected = str(get_current_config().get("open_api_key", "") or "").strip()
    if not expected:
        return False
    return hmac.compare_digest(str(key or "").strip().encode("utf-8"), expected.encode("utf-8"))


def normalize_url(url: str) -> Optional[str]:
    """只接受 http/https 直链，非法时返回 None。"""
    value = str(url or "").strip()
    if not value or len(value) > 8192 or any(ch.isspace() or ord(ch) < 0x20 for ch in value):
        return None
    try:
        any_http_url(normalize_target(value))
        return value
    except ValueError:
        return None


def allowed_roots() -> List[Path]:
    cfg = get_current_config()
    extra = [resolve_download_root(item) for item in cfg["open_download_dirs"]]
    return [resolve_download_root(cfg["download_root"]), resolve_poster_root(cfg), *extra]


def _inside(path: Path, roots: List[Path]) -> bool:
    return any(path.is_relative_to(root) for root in roots)


def resolve_target_path(raw_path: str, url: str) -> Path:
    """把传入的下载地址解析为允许目录内的绝对路径；相对路径基于下载根目录展开。"""
    value = str(raw_path or "").strip()
    if not value or "\x00" in value:
        raise ValueError("下载路径不能为空")
    roots = allowed_roots()
    target = Path(value)
    if not target.is_absolute():
        target = roots[0] / target
    # 先解析符号链接和 ..，再判断是否越界
    target = target.resolve()
    if not _inside(target, roots):
        raise ValueError("只能下载到下载目录、本地视频目录或设置中允许的目录")
    # 传的是已存在的目录时，用链接里的文件名补全
    if target.is_dir():
        name = Path(unquote(urlsplit(url).path).replace("\\", "/")).name
        target = target / (name if Path(name).suffix.lower() in ALLOWED_EXTS else "download.mp4")
    if target.name.startswith(".") or target.suffix.lower() not in ALLOWED_EXTS:
        raise ValueError("目标文件必须是视频、音频、图片或字幕")
    return target


def create_task(url: str, target: Path, overwrite: bool = False) -> dict:
    """登记任务并启动后台下载线程，返回任务当前状态。"""
    task_id = uuid.uuid4().hex
    task = {
        "task_id": task_id,
        "url": url,
        "path": str(target),
        "status": "pending",
        "error": None,
        "size": None,
        "created_at": _now_text(),
        "finished_at": None,
        "_created_ts": time.time(),
    }
    with _tasks_lock:
        active = [t for t in _tasks.values() if t["status"] in {"pending", "running"}]
        if len(active) >= MAX_ACTIVE:
            raise TooManyTasks("进行中的任务过多，请稍后再试")
        if any(t["path"] == str(target) for t in active):
            raise FileExistsError("同一路径已有任务在进行")
        _tasks[task_id] = task
        _prune_tasks()
        snapshot = _public(task)

    threading.Thread(target=_run_task, args=(task_id, url, target, overwrite), daemon=True).start()
    return snapshot


def get_task(task_id: str) -> Optional[dict]:
    with _tasks_lock:
        task = _tasks.get(str(task_id or "").strip())
        return _public(task) if task else None


def _run_task(task_id: str, url: str, target: Path, overwrite: bool) -> None:
    with _slots:
        _update(task_id, status="running")
        append_log(f"外部下载开始：{_log_url(url)} -> {target}")
        try:
            size = _download(task_id, url, target, overwrite)
        except FileExistsError:
            error = "目标文件已存在"
        except requests.RequestException:
            error = "无法连接下载地址，请检查链接、网络或代理"
        except ValueError as exc:
            error = str(exc)
        except OSError:
            error = "无法写入目标文件，请检查空间与权限"
        except Exception as exc:
            error = f"下载失败：{type(exc).__name__}"
        else:
            _update(task_id, status="success", size=size, finished_at=_now_text(), _finished_ts=time.time())
            append_log(f"外部下载完成：{target}（{size} 字节）")
            library.invalidate()
            invalidate_scan_cache()
            return
        _update(task_id, status="failed", error=error[:300], finished_at=_now_text(), _finished_ts=time.time())
        append_log(f"外部下载失败：{target}：{error}")


def _download(task_id: str, url: str, target: Path, overwrite: bool) -> int:
    cfg = get_current_config()
    allow_lan = bool(cfg["open_download_allow_lan"])
    target.parent.mkdir(parents=True, exist_ok=True)
    part = target.with_name(f".xtok-open-{task_id}.part")
    for attempt in range(1, ATTEMPTS + 1):
        try:
            size = stream_to_file(
                url, part, policy=any_http_url if allow_lan else public_http_url,
                proxies=build_proxies(str(cfg["proxy"])), public_only=not allow_lan)
            break
        except (requests.RequestException, TransferError) as exc:
            if attempt == ATTEMPTS or not getattr(exc, "retryable", True):
                raise
            time.sleep(RETRY_INTERVAL_SECONDS)
    try:
        if overwrite:
            part.replace(target)
        else:
            publish(part, target)
    finally:
        part.unlink(missing_ok=True)
    return size


def _log_url(url: str) -> str:
    """日志只记协议、主机和路径：账号、密码和查询串里可能有调用方的凭证。"""
    parts = urlsplit(url)
    return f"{parts.scheme}://{parts.netloc.rpartition('@')[2]}{parts.path}"


def _update(task_id: str, **fields) -> None:
    with _tasks_lock:
        task = _tasks.get(task_id)
        if task is not None:
            task.update(fields)


def _prune_tasks() -> None:
    """清理过期任务并限制总数，调用方需已持有 _tasks_lock。"""
    now = time.time()
    expired = [
        task_id
        for task_id, task in _tasks.items()
        if task.get("_finished_ts") and now - task["_finished_ts"] > TASK_TTL_SECONDS
    ]
    for task_id in expired:
        _tasks.pop(task_id, None)
    finished = sorted((tid for tid in _tasks if _tasks[tid].get("_finished_ts")),
                      key=lambda tid: _tasks[tid]["_created_ts"])
    for task_id in finished[: max(0, len(_tasks) - MAX_TASKS)]:
        _tasks.pop(task_id, None)


def _public(task: dict) -> dict:
    """去掉内部时间戳字段后的对外视图。"""
    return {key: value for key, value in task.items() if not key.startswith("_")}


def _now_text() -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S")
