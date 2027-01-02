"""网页后台接口：登录、手机连接、下载队列、「发到手机」与点赞（XTOK_API.md 第 8 节）。"""
import ipaddress
import os
import socket
from typing import Any, List, Literal, Optional
from urllib.parse import urlencode

from fastapi import APIRouter, Body, Depends, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from app import devices, security, sync
from app.library import library
from app.logging_utils import append_log
from app.media_rules import VIDEO_ID_RE, is_cover_url
from app.routes.media_files import cover_response, video_response
from app.routes.xtok import require_usable_config, server_name, submit_batch_items
from app.state import state
from app.videos import VideoIn, clean_download, clean_snapshot, from_library
from app.xtok_download import DEFAULT_CONCURRENCY, INTERNAL_FIELDS, MAX_BATCH, QueueFull, TaskConflict, queue

public_router = APIRouter(prefix="/api/admin")
router = APIRouter(dependencies=[Depends(security.require_admin)])


def fail(error: str, status_code: int = 400, **extra) -> JSONResponse:
    return JSONResponse({"ok": False, "error": error, **extra}, status_code=status_code)


# ── 登录 ──

class LoginIn(BaseModel):
    password: str = Field(max_length=1024)


class PasswordIn(BaseModel):
    current: str = Field(default="", max_length=1024)
    new: str = Field(default="", max_length=1024)


def _locked(wait: int) -> JSONResponse:
    minutes = max(1, (wait + 59) // 60)
    response = fail(f"密码错误次数过多，请 {minutes} 分钟后再试", 429, code="rate_limited", retry_after=wait)
    response.headers["Retry-After"] = str(wait)
    return response


@public_router.get("/session")
def session(request: Request):
    return {"ok": True, "password_set": security.password_set(), "authenticated": security.is_authenticated(request)}


@public_router.post("/login")
def login(body: LoginIn, request: Request):
    ip = security.client_ip(request)
    try:
        token = security.login(ip, body.password)
    except security.LoginLocked as exc:
        return _locked(exc.wait)
    except security.WrongPassword:
        append_log(f"后台登录失败（{ip}）")
        return fail("密码错误", 401, code="wrong_password")
    response = JSONResponse({"ok": True})
    if token:
        security.set_session_cookie(response, request, token)
    return response


@public_router.post("/logout")
def logout(request: Request):
    token = request.cookies.get(security.SESSION_COOKIE, "")
    if token:
        security.drop_session(token)
    response = JSONResponse({"ok": True})
    response.delete_cookie(security.SESSION_COOKIE, path="/", httponly=True, samesite="strict")
    return response


@router.post("/api/admin/password")
def change_password(body: PasswordIn, request: Request):
    """设置、修改或取消（new 为空）后台密码，其他会话全部失效，当前页面保持登录。"""
    try:
        token = security.change_password(security.client_ip(request), body.current, body.new)
    except security.LoginLocked as exc:
        return _locked(exc.wait)
    except security.WrongPassword:
        return fail("当前密码错误", 403, code="wrong_password")
    except ValueError as exc:
        return fail(str(exc))
    append_log("后台密码已更新" if token else "后台密码已取消")
    response = JSONResponse({"ok": True, "password_set": bool(token)})
    if token:
        security.set_session_cookie(response, request, token)
    else:
        response.delete_cookie(security.SESSION_COOKIE, path="/", httponly=True, samesite="strict")
    return response


# ── 手机连接 ──

def _port(default: int):
    return Field(default=default, ge=1, le=65535)


class WebdavIn(BaseModel):
    port: int = _port(5005)
    tls: bool = False
    base_path: str = Field(default="/", max_length=200)


class SmbIn(BaseModel):
    port: int = _port(445)
    share: str = Field(min_length=1, max_length=80)
    base_path: str = Field(default="", max_length=200)


class OpenlistIn(BaseModel):
    port: int = _port(5244)
    tls: bool = False
    base_path: str = Field(default="/", max_length=200)


class ServicesIn(BaseModel):
    webdav: Optional[WebdavIn] = None
    smb: Optional[SmbIn] = None
    openlist: Optional[OpenlistIn] = None


class XtokSettingsIn(BaseModel):
    name: Optional[str] = Field(default=None, max_length=40)
    services: Optional[ServicesIn] = None
    concurrency: Optional[int] = Field(default=None, ge=1, le=3)


def _clean_path(value: str, rooted: bool) -> str:
    parts = [part for part in value.replace("\\", "/").split("/") if part.strip()]
    if any(part in {".", ".."} or any(ord(ch) < 32 for ch in part) for part in parts):
        raise ValueError("路径不能包含 . 或 ..")
    joined = "/".join(part.strip() for part in parts)
    return f"/{joined}" if rooted else joined


_LAN_NETWORKS = [ipaddress.ip_network(net) for net in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")]


def _is_lan(text: str) -> bool:
    try:
        address = ipaddress.ip_address(text)
    except ValueError:
        return False
    return address.version == 4 and any(address in net for net in _LAN_NETWORKS)


def _lan_address(request: Request) -> Optional[tuple]:
    """从当前访问地址推断手机能用的 (主机, 端口, 是否 TLS)，推断不出返回 None。"""
    forwarded = request.headers.get("x-forwarded-proto", "").split(",")[0].strip().lower()
    tls = request.url.scheme == "https" or forwarded == "https"
    host = request.url.hostname or ""
    port = request.url.port or (443 if tls else 80)
    if _is_lan(host):
        return host, port, tls
    if tls and "." in host and not host.replace(".", "").isdigit():
        return host, port, True
    if os.path.exists("/.dockerenv"):
        return None  # 容器里看到的是虚拟网段地址，手机连不上
    try:
        # UDP connect 不发包，只用来问系统默认出口是哪个网卡
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
            probe.connect(("192.0.2.1", 9))
            local = probe.getsockname()[0]
    except OSError:
        return None
    return (local, port, False) if _is_lan(local) else None


def _pairing_view(request: Request) -> Optional[dict]:
    current = devices.pairing.current()
    if current is None:
        return None
    address = _lan_address(request)
    uri = None
    if address is not None:
        host, port, tls = address
        uri = "xtok://pair?" + urlencode({"h": host, "p": port, "c": current["code"], "tls": int(tls)})
    return {**current, "uri": uri}


def _xtok_view(request: Request) -> dict:
    services = state.get("services") or {}
    return {
        "ok": True,
        "name": server_name(),
        "env_token": bool(devices.env_token()),
        "services": {name: services.get(name) for name in ("webdav", "smb", "openlist")},
        "concurrency": state.get("concurrency", DEFAULT_CONCURRENCY),
        "pairing": _pairing_view(request),
        "devices": devices.list_devices(),
    }


@router.get("/api/admin/xtok")
def xtok_settings(request: Request):
    return _xtok_view(request)


@router.post("/api/admin/xtok")
def save_xtok_settings(body: XtokSettingsIn, request: Request):
    """只更新请求里出现的字段；services 整体替换，其中为 null 的表示没填。"""
    try:
        if body.services is not None:
            services = body.services.model_dump()
            for name, rooted in (("webdav", True), ("smb", False), ("openlist", True)):
                if services[name]:
                    services[name]["base_path"] = _clean_path(services[name]["base_path"], rooted)
            if services["smb"]:
                share = services["smb"]["share"].strip().strip("/\\")
                if not share or any(ch in share for ch in '/\\:*?"<>|') or share in {".", ".."}:
                    raise ValueError("SMB 共享名称无效")
                services["smb"]["share"] = share
            state.set("services", services)
    except ValueError as exc:
        return fail(str(exc))
    if body.name is not None:
        state.set("name", " ".join(body.name.split()) or None)
    if body.concurrency is not None:
        queue.set_concurrency(body.concurrency)
    append_log("手机连接设置已保存")
    return _xtok_view(request)


@router.post("/api/admin/xtok/pairing")
def create_pairing(request: Request):
    devices.pairing.create()
    return {"ok": True, "pairing": _pairing_view(request)}


@router.delete("/api/admin/xtok/pairing")
def cancel_pairing():
    devices.pairing.cancel()
    return {"ok": True}


@router.delete("/api/admin/xtok/devices/{device_id}")
def revoke_device(device_id: str):
    if not devices.revoke(device_id):
        return fail("设备不存在", 404)
    append_log("已移除一台手机，它的链接立即失效")
    return {"ok": True}


# ── 下载队列 ──

def _task(task: dict) -> dict:
    view = {name: value for name, value in task.items() if name not in INTERNAL_FIELDS}
    if task["media_key"]:
        view["stream_url"] = f"/api/admin/media/file/{task['media_key']}"
    if task["has_cover"]:
        view["cover_url"] = f"/api/admin/media/cover/{task['media_key']}"
    elif is_cover_url(task["thumbnail"]):
        # 还没下载完时先用站点上的封面
        view["cover_url"] = "/api/waterfall/proxy-image?" + urlencode({"url": task["thumbnail"]})
    return view


class QueueIn(BaseModel):
    items: List[Any] = Field(min_length=1, max_length=MAX_BATCH)
    force: bool = False


class ClearIn(BaseModel):
    status: Optional[Literal["success", "failed", "canceled"]] = None


@router.get("/api/xtok-tasks")
def list_tasks():
    tasks, counts = queue.list()
    return {"ok": True, "enabled": True, "running": queue.alive,
            "tasks": [_task(task) for task in tasks], "counts": counts}


@router.post("/api/admin/queue")
def enqueue(body: QueueIn):
    require_usable_config()
    results = submit_batch_items(body.items, VideoIn, origin="web", force=body.force)
    for result in results:
        if result["task"]:
            result["task"] = _task(result["task"])
    return {"ok": True, "results": results}


@router.post("/api/admin/xtok/tasks/clear")
def clear_tasks(body: Optional[ClearIn] = Body(default=None)):
    return {"ok": True, "removed": queue.clear(body.status if body else None)}


@router.post("/api/admin/xtok/tasks/{video_id}/cancel")
def cancel_task(video_id: str):
    try:
        task = queue.cancel(video_id)
    except TaskConflict as exc:
        return fail(str(exc), 409)
    return {"ok": True, "task": _task(task)} if task else fail("任务不存在", 404)


@router.post("/api/admin/xtok/tasks/{video_id}/retry")
def retry_task(video_id: str):
    require_usable_config()
    try:
        task = queue.retry(video_id)
    except QueueFull as exc:
        return fail(str(exc), 429, code="queue_full")
    return {"ok": True, "task": _task(task)} if task else fail("任务不存在", 404)


@router.delete("/api/admin/xtok/tasks/{video_id}")
def delete_task(video_id: str):
    try:
        removed = queue.delete(video_id)
    except TaskConflict as exc:
        return fail(str(exc), 409)
    return {"ok": True} if removed else fail("任务不存在", 404)


@router.api_route("/api/admin/media/file/{key}", methods=["GET", "HEAD"])
def media_file(key: str):
    entry = library.get(key)
    return video_response(entry.path) if entry else fail("视频不存在或已被移走", 404)


@router.api_route("/api/admin/media/cover/{key}", methods=["GET", "HEAD"])
def media_cover(key: str):
    entry = library.get(key)
    if entry is None or entry.cover is None or not entry.cover.is_file():
        return fail("没有封面", 404)
    return cover_response(entry.cover)


# ── 「发到手机」与点赞 ──

class MarkIn(BaseModel):
    item: Optional[VideoIn] = None
    media_key: Optional[str] = Field(default=None, max_length=64)


def _mark(kind: str, body: MarkIn):
    """把网页上选中的视频写入同步表。在线视频带源地址，本地视频带 media_key。"""
    if body.media_key:
        entry = library.get(body.media_key)
        if entry is None:
            return fail("视频不存在或已被移走", 404)
        key, snapshot = entry.id, from_library(entry, library.duration(entry))
    elif body.item is not None:
        try:
            video = clean_download(body.item.model_dump()) if kind == "later" else clean_snapshot(body.item.model_dump())
        except ValueError as exc:
            return fail(str(exc))
        key, snapshot = video["video_id"], video
    else:
        return fail("缺少 item 或 media_key")
    sync.put(kind, key, snapshot)
    return {"ok": True, "video_id": key}


def _unmark(kind: str, video_id: str):
    if not VIDEO_ID_RE.fullmatch(video_id):
        return fail("无效的视频编号")
    sync.put(kind, video_id, None)
    return {"ok": True}


@router.get("/api/admin/later")
def later_list():
    return {"ok": True, "items": sync.records("later")}


@router.post("/api/admin/later")
def later_add(body: MarkIn):
    return _mark("later", body)


@router.delete("/api/admin/later/{video_id}")
def later_remove(video_id: str):
    return _unmark("later", video_id)


@router.get("/api/admin/likes")
def likes_list():
    return {"ok": True, "ids": sync.keys("like")}


@router.post("/api/admin/likes")
def likes_add(body: MarkIn):
    return _mark("like", body)


@router.delete("/api/admin/likes/{video_id}")
def likes_remove(video_id: str):
    return _unmark("like", video_id)
