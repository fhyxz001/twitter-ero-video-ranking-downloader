"""Authenticated API for Xtok; disabled unless the operator configures a token."""
import hmac
import os
from pathlib import Path
from uuid import UUID

from fastapi import APIRouter, Depends, Header, HTTPException
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field

from app.paths import APP_DIR
from app.xtok_download import XtokQueue

router = APIRouter(prefix="/api/xtok", dependencies=[])
queue = None


def configured_token():
    token = os.getenv("XTOK_API_TOKEN", "").strip().encode("utf-8")
    return token if len(token) >= 24 and token.isascii() else b""


def start_xtok():
    global queue
    if not configured_token():
        return
    location = Path(os.getenv("XTOK_TASK_DB", str(APP_DIR / "xtok_tasks.db")))
    worker = XtokQueue(location)
    worker.start()
    queue = worker


def stop_xtok():
    global queue
    if queue is not None:
        queue.stop()
        queue = None


def authorized(authorization: str = Header(default="")):
    token = configured_token()
    if not token or not hmac.compare_digest(authorization.encode("utf-8"), b"Bearer " + token):
        raise HTTPException(401, "密钥错误，或 NAS 未启用 Xtok 下载")
    if queue is None:
        raise HTTPException(503, "NAS 下载队列不可用")
    return queue


class SubmitDownload(BaseModel):
    request_id: UUID
    video_id: str = Field(min_length=1, max_length=100)
    title: str = Field(default="", max_length=300)
    url: str = Field(min_length=1, max_length=2048)


@router.get("/capabilities")
def capabilities(_: XtokQueue = Depends(authorized)):
    return {"version": 1, "sources": ["pektino"]}


@router.post("/downloads", status_code=202)
def submit(data: SubmitDownload, worker: XtokQueue = Depends(authorized)):
    try:
        return worker.submit(str(data.request_id), data.video_id, data.title, data.url)
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc
    except OverflowError as exc:
        raise HTTPException(429, str(exc)) from exc


@router.get("/downloads")
def downloads(worker: XtokQueue = Depends(authorized)):
    return {"tasks": worker.list()}


@router.get("/downloads/{video_id}/file", response_class=FileResponse)
def file(video_id: str, worker: XtokQueue = Depends(authorized)):
    path = worker.file(video_id)
    if path is None:
        raise HTTPException(404, "NAS 上的视频文件不可用")
    return FileResponse(path, headers={"Cache-Control": "private, no-store"})
