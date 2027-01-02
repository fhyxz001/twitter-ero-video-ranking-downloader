"""手机端接口 /api/xtok（约定见 XTOK_API.md 第 1–7 节）。"""
import sqlite3
from typing import Any, Dict, List, Literal, Optional, Type

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request
from pydantic import BaseModel, Field, ValidationError
from starlette.concurrency import run_in_threadpool

from app import devices, sync
from app.config import ConfigBroken, config_error, ensure_usable, get_current_config
from app.devices import Device, PairingError
from app.downloader import last_run_timestamp, next_run_time, runtime_state, start_download_job
from app.library import LIBRARY_SORTS, Entry, disk_usage, library
from app.logging_utils import append_log
from app.media_rules import CLIP_ID_RE, clean_text, is_cover_url, is_relay_video_url
from app.net import build_proxies
from app.offload import site_bound
from app.relay import relay
from app.routes.media_files import cover_response, video_response
from app.security import FailureLimiter, client_ip
from app.source_specs import ALLOWED_SOURCES, SOURCE_IDS, SOURCE_SPECS, find_range, public_source, resolve_range
from app.sources import fetch_media_items, resolve_source_links
from app.state import state
from app.videos import VideoIn, from_feed_item
from app.xtok_download import INTERNAL_FIELDS, MAX_BATCH, QueueFull, TaskConflict, queue

API_LEVEL = 2
FEATURES = ["batch", "progress", "cancel", "retry", "delete", "library", "library_delete",
            "exists", "feed", "relay", "sync", "status", "run_now"]
DEFAULT_NAME = "我的 NAS"
MEDIA_FILE_PATH = "/api/xtok/media/file/{key}"
MEDIA_COVER_PATH = "/api/xtok/media/cover/{key}"
RELAY_PATH = "/api/xtok/relay"

router = APIRouter(prefix="/api/xtok")
pair_limiter = FailureLimiter(limit=10, window=300)


def start_xtok() -> None:
    queue.start()


def stop_xtok() -> None:
    queue.stop()


def server_name() -> str:
    return state.get("name") or DEFAULT_NAME


# ── 鉴权 ──

def current_device(authorization: str = Header(default="")) -> Device:
    scheme, _, token = authorization.partition(" ")
    try:
        device = devices.authenticate(token.strip()) if scheme.lower() == "bearer" and token.strip() else None
    except (OSError, sqlite3.Error) as exc:
        raise HTTPException(503, "NAS 状态数据库不可用，请检查持久化目录") from exc
    if device is None:
        raise HTTPException(401, "连接已失效，请重新配对或检查访问密钥")
    return device


def signed_device(path: str, request: Request, **params: str) -> Device:
    query = request.query_params
    device = devices.verify_link(path, query.get("exp", ""), query.get("d", ""), query.get("sig", ""), **params)
    if device is None:
        raise HTTPException(403, "链接已过期或无效，请刷新后重试")
    return device


# ── 对外对象 ──

def _cover_url(key: str, device: Device) -> str:
    return devices.sign_link(MEDIA_COVER_PATH.format(key=key), device)


def _stream_url(key: str, device: Device) -> str:
    return devices.sign_link(MEDIA_FILE_PATH.format(key=key), device)


def _task(task: dict, device: Device) -> dict:
    view = {name: value for name, value in task.items() if name not in INTERNAL_FIELDS}
    if task["media_key"]:
        view["stream_url"] = _stream_url(task["media_key"], device)
    if task["has_cover"]:
        view["cover_url"] = _cover_url(task["media_key"], device)
    elif is_cover_url(task["thumbnail"]):
        # 还没下载完时先用站点上的封面
        view["cover_url"] = _relay_url(task["thumbnail"], "image", device)
    return view


def _library_item(entry: Entry, device: Device) -> dict:
    return {
        "key": entry.key,
        "id": entry.id,
        "title": entry.title,
        "author": entry.author or None,
        "source": entry.source or None,
        "source_url": entry.source_url or None,
        "duration": library.duration(entry),
        "size": entry.size,
        "added_at": int(entry.mtime),
        "cover_url": _cover_url(entry.key, device) if entry.cover else None,
        "stream_url": _stream_url(entry.key, device),
    }


def _relay_url(url: str, kind: str, device: Device) -> str:
    return devices.sign_link(RELAY_PATH, device, u=url, t=kind)


def _feed_item(item: dict, device: Device) -> dict:
    video = from_feed_item(item)
    entry = library.find(video["video_id"], source=video["source"], url_cd=video["url_cd"], url=video["url"])
    url, thumbnail = video["url"], video["thumbnail"]
    return {
        "id": video["video_id"],
        "source": video["source"],
        "clip_id": video["clip_id"] or None,
        "title": video["title"],
        "url": url,
        "thumbnail": thumbnail,
        "author": video["author"],
        "author_url": video["author_url"],
        "source_url": video["source_url"],
        "url_cd": video["url_cd"],
        "duration": video["duration"],
        "play_count": video["play_count"],
        "favorite_count": video["favorite_count"],
        "likes_estimated": bool(item.get("likes_estimated")),
        "comment_count": video["comment_count"],
        "posted_at": video["posted_at"],
        "relay_url": _relay_url(url, "video", device) if is_relay_video_url(url) else None,
        "relay_thumbnail": _relay_url(thumbnail, "image", device) if is_cover_url(thumbnail) else None,
        "media_key": entry.key if entry else None,
    }


# ── 1. 连接与配对 ──

class PairIn(BaseModel):
    code: str = Field(max_length=32)
    device: str = Field(default="", max_length=200)
    platform: Literal["android", "harmony"]


@router.get("/hello")
def hello():
    return {"service": "xtok-nas", "version": 1, "api_level": API_LEVEL, "name": server_name(),
            "enabled": True, "pairing": devices.pairing.current() is not None}


@router.post("/pair")
def pair(body: PairIn, request: Request):
    ip = client_ip(request)
    if pair_limiter.retry_after(ip):
        raise HTTPException(429, "尝试次数过多，请稍后再试")
    try:
        devices.pairing.consume(body.code.strip())
        result = devices.register(body.device, body.platform)
    except PairingError as exc:
        pair_limiter.fail(ip)
        raise HTTPException(exc.status, str(exc)) from exc
    pair_limiter.reset(ip)
    append_log(f"新设备已配对：{body.device.strip()[:60] or '未命名设备'}（{ip}）")
    return {**result, "name": server_name()}


# ── 2. 能力 ──

@router.get("/capabilities")
def capabilities(_: Device = Depends(current_device)):
    services = state.get("services") or {}
    return {
        "version": 1,
        "api_level": API_LEVEL,
        "name": server_name(),
        "sources": list(SOURCE_IDS),
        "features": FEATURES,
        "max_batch": MAX_BATCH,
        "services": {name: services.get(name) for name in ("webdav", "smb", "openlist")},
    }


# ── 3. 下载任务 ──

def require_usable_config() -> None:
    """配置损坏时不知道该存到哪里，直接说明原因，不收任务。"""
    try:
        ensure_usable()
    except ConfigBroken as exc:
        raise HTTPException(503, str(exc)) from exc


class SubmitIn(VideoIn):
    request_id: str = Field(min_length=1, max_length=64)


class BatchIn(BaseModel):
    # 只在这里限制条数，每条的内容逐条检查
    items: List[Any] = Field(min_length=1, max_length=MAX_BATCH)


@router.post("/downloads", status_code=202)
def submit(body: SubmitIn, device: Device = Depends(current_device)):
    require_usable_config()
    try:
        return _task(queue.submit(body.model_dump(), request_id=body.request_id, origin="app"), device)
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc
    except QueueFull as exc:
        raise HTTPException(429, str(exc)) from exc


def submit_batch_items(items: List[Any], model: Type[VideoIn], **options) -> List[dict]:
    """逐条解析并提交。某一条格式不对只影响它自己。"""
    results = []
    for raw in items:
        try:
            if not isinstance(raw, dict):
                raise ValueError("不是 JSON 对象")
            video = model.model_validate(raw).model_dump()
        except ValidationError as exc:
            fields = sorted({str(error["loc"][0]) for error in exc.errors() if error["loc"]})
            results.append(_invalid(raw, f"参数不合法：{'、'.join(fields)}"))
        except ValueError as exc:
            results.append(_invalid(raw, str(exc)))
        else:
            results += queue.submit_many([video], **options)
    return results


def _invalid(raw: Any, message: str) -> dict:
    fields = raw if isinstance(raw, dict) else {}
    return {"video_id": clean_text(fields.get("video_id") or fields.get("id"))[:200], "ok": False, "task": None,
            "error": message, "code": "invalid"}


@router.post("/downloads/batch")
def submit_batch(body: BatchIn, device: Device = Depends(current_device)):
    require_usable_config()
    results = submit_batch_items(body.items, SubmitIn, origin="app")
    for result in results:
        if result["task"]:
            result["task"] = _task(result["task"], device)
    return {"results": results}


@router.get("/downloads")
def downloads(device: Device = Depends(current_device)):
    tasks, counts = queue.list()
    return {"tasks": [_task(task, device) for task in tasks], "counts": counts}


def _task_or_404(task: Optional[dict], device: Device) -> dict:
    if task is None:
        raise HTTPException(404, "任务不存在")
    return _task(task, device)


@router.post("/downloads/{video_id}/cancel")
def cancel(video_id: str, device: Device = Depends(current_device)):
    try:
        return _task_or_404(queue.cancel(video_id), device)
    except TaskConflict as exc:
        raise HTTPException(409, str(exc)) from exc


@router.post("/downloads/{video_id}/retry")
def retry(video_id: str, device: Device = Depends(current_device)):
    require_usable_config()
    try:
        return _task_or_404(queue.retry(video_id), device)
    except QueueFull as exc:
        raise HTTPException(429, str(exc)) from exc


@router.delete("/downloads/{video_id}")
def delete_task(video_id: str, _: Device = Depends(current_device)):
    try:
        if not queue.delete(video_id):
            raise HTTPException(404, "任务不存在")
    except TaskConflict as exc:
        raise HTTPException(409, str(exc)) from exc
    return {"ok": True}


@router.api_route("/downloads/{video_id}/file", methods=["GET", "HEAD"])
def task_file(video_id: str, _: Device = Depends(current_device)):
    entry = queue.file(video_id)
    if entry is None:
        raise HTTPException(404, "NAS 上的视频文件不可用")
    return video_response(entry.path)


# ── 4. 媒体库 ──

@router.get("/library")
def library_list(
    device: Device = Depends(current_device),
    page: int = Query(1, ge=1, le=100_000),
    page_size: int = Query(30, ge=1, le=100),
    q: str = Query("", max_length=200),
    sort: str = "added_desc",
    source: str = "",
    author: str = Query("", max_length=100),
):
    if sort not in LIBRARY_SORTS:
        raise HTTPException(400, "不支持的排序方式")
    entries, total = library.search(q=q, sort=sort, source=source.strip().lower(), author=author,
                                    page=page, page_size=page_size, viewer=device.id)
    return {"items": [_library_item(entry, device) for entry in entries], "page": page,
            "has_next": page * page_size < total, "total": total}


def _entry_or_404(key: str) -> Entry:
    entry = library.get(key)
    if entry is None:
        raise HTTPException(404, "视频不存在或已被移走")
    return entry


@router.get("/library/{key}")
def library_get(key: str, device: Device = Depends(current_device)):
    return _library_item(_entry_or_404(key), device)


@router.delete("/library/{key}")
def library_delete(key: str, device: Device = Depends(current_device)):
    entry = _entry_or_404(key)
    try:
        queue.remove_video(entry)
    except OSError as exc:
        raise HTTPException(500, "无法删除文件，请检查目录权限") from exc
    append_log(f"{device.name} 删除了视频：{entry.path.name}")
    return {"ok": True}


class ExistsIn(BaseModel):
    ids: List[str] = Field(max_length=200)


@router.post("/exists")
def exists(body: ExistsIn, _: Device = Depends(current_device)):
    return {"existing": library.existing(body.ids)}


@router.api_route("/media/file/{key}", methods=["GET", "HEAD"])
def media_file(key: str, request: Request):
    signed_device(MEDIA_FILE_PATH.format(key=key), request)
    return video_response(_entry_or_404(key).path)


@router.api_route("/media/cover/{key}", methods=["GET", "HEAD"])
def media_cover(key: str, request: Request, size: str = ""):
    signed_device(MEDIA_COVER_PATH.format(key=key), request)
    entry = _entry_or_404(key)
    if entry.cover is None or not entry.cover.is_file():
        raise HTTPException(404, "没有封面")
    return cover_response(entry.cover, thumb=size == "thumb")


# ── 5. 发现页 ──

@router.get("/sources")
def sources(_: Device = Depends(current_device)):
    cfg = get_current_config()
    return {"default": cfg["default_source"],
            "sources": [public_source(SOURCE_SPECS[sid]) for sid in SOURCE_IDS if sid in cfg["enabled_sources"]]}


@router.get("/feed")
@site_bound
def feed(
    device: Device = Depends(current_device),
    source: str = "",
    range: str = "",
    sort: str = "",
    category: str = "",
    page: int = Query(1, ge=1, le=10_000),
    per_page: int = Query(30, ge=1, le=100),
    seed: str = Query("", max_length=64),
    refresh: bool = False,
):
    cfg = get_current_config()
    source_id = source.strip().lower() or str(cfg["default_source"])
    if source_id not in ALLOWED_SOURCES:
        raise HTTPException(400, "不支持的数据源")
    if source_id not in cfg["enabled_sources"]:
        raise HTTPException(400, "该数据源已在 NAS 后台关闭")
    if range and find_range(source_id, range) is None:
        raise HTTPException(400, "该数据源没有这个榜单")
    try:
        items, has_next = fetch_media_items(
            build_proxies(str(cfg["proxy"])), source=source_id, ranking_range=resolve_range(source_id, range),
            page=page, per_page=per_page, category=category, sort=sort, seed=seed, refresh=refresh)
    except ValueError as exc:
        raise HTTPException(502, str(exc)) from exc
    return {"items": [_feed_item(item, device) for item in items], "page": page, "has_next": has_next}


class SourceLinksIn(BaseModel):
    source: str = Field(default="pektino", max_length=32)
    url_cd: Optional[str] = Field(default="", max_length=64)
    clip_id: Optional[str] = Field(default="", max_length=128)


@router.post("/source-links")
@site_bound
def source_links(body: SourceLinksIn, _: Device = Depends(current_device)):
    url_cd, clip_id = (body.url_cd or "").strip(), (body.clip_id or "").strip()
    if not url_cd and not CLIP_ID_RE.fullmatch(clip_id):
        raise HTTPException(400, "缺少 url_cd 或 clip_id")
    try:
        info = resolve_source_links(build_proxies(str(get_current_config()["proxy"])),
                                    source=body.source, url_cd=url_cd, clip_id=clip_id)
    except ValueError as exc:
        raise HTTPException(502, str(exc)) from exc
    return {"source_url": info["tweet_url"], "author": info["tweet_account"], "author_url": info["author_url"]}


class RelaySignIn(BaseModel):
    urls: List[str] = Field(max_length=60)


@router.post("/relay/sign")
def relay_sign(body: RelaySignIn, device: Device = Depends(current_device)):
    signed: Dict[str, str] = {}
    for url in body.urls:
        if is_relay_video_url(url):
            signed[url] = _relay_url(url, "video", device)
        elif is_cover_url(url):
            signed[url] = _relay_url(url, "image", device)
    return {"urls": signed}


@router.get("/relay")
async def relay_stream(request: Request, u: str = "", t: str = ""):
    await run_in_threadpool(signed_device, RELAY_PATH, request, u=u, t=t)
    return await relay(request, u, image=t == "image", detail=True)


# ── 6. 同步 ──

class SyncIn(BaseModel):
    cursor: int = Field(default=0, ge=0)
    # 只在这里限制条数，每条的内容由 sync.exchange 逐条检查
    changes: List[Any] = Field(default_factory=list, max_length=sync.MAX_CHANGES)


@router.post("/sync")
def sync_exchange(body: SyncIn, device: Device = Depends(current_device)):
    return sync.exchange(body.cursor, body.changes, device.id,
                         shared_device=device.id == devices.ENV_DEVICE_ID)


# ── 7. 状态 ──

@router.get("/status")
def status(_: Device = Depends(current_device)):
    cfg = get_current_config()
    upcoming = next_run_time()
    counts = queue.counts()
    progress = runtime_state["progress"]
    return {
        "scheduler": {
            "enabled": bool(cfg["auto_download_enabled"]) and not config_error(),
            "running": bool(runtime_state["is_running"]),
            "last_run_time": last_run_timestamp(),
            "last_result": runtime_state["last_result"],
            "next_run_time": int(upcoming.timestamp()) if upcoming else None,
            "progress": {"total": progress["total"], "done": progress["done"]},
        },
        "disk": disk_usage(cfg),
        "queue": {name: counts[name] for name in ("pending", "running", "failed")},
        "library": library.totals(),
    }


@router.post("/run-now")
def run_now(device: Device = Depends(current_device)):
    if not start_download_job():
        raise HTTPException(409, "定时下载正在执行中")
    append_log(f"{device.name} 触发了一次定时下载")
    return {"ok": True}
