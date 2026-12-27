"""历史记录与作者关注/屏蔽路由。"""
from typing import Optional

from fastapi import APIRouter
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from app.history import (
    get_stats,
    list_authors,
    list_history,
    record_video_status,
    remove_video_record,
    set_author_relation,
)
from app.logging_utils import append_log

router = APIRouter()


class AuthorRelationRequest(BaseModel):
    handle: str
    relation: str = "follow"  # follow | block | none
    note: str = ""


class IgnoreVideoRequest(BaseModel):
    id: str
    ignored: bool = True
    title: str = ""
    tweet_url: str = ""
    tweet_account: str = ""
    author_url: str = ""
    url_cd: str = ""
    duration: Optional[int] = None
    pv: Optional[int] = None
    favorite: Optional[int] = None
    posted_at: str = ""


@router.get("/api/history/stats")
def api_history_stats():
    return JSONResponse({"ok": True, "stats": get_stats()})


@router.get("/api/history")
def api_history_list(
    status: Optional[str] = None,
    page: int = 1,
    page_size: int = 30,
):
    items, total = list_history(status=status, page=page, page_size=page_size)
    return JSONResponse(
        {
            "ok": True,
            "items": items,
            "pagination": {
                "page": max(1, int(page)),
                "page_size": min(max(1, int(page_size)), 100),
                "total": total,
            },
        }
    )


@router.delete("/api/history/{video_id}")
def api_history_remove(video_id: str):
    removed = remove_video_record(video_id)
    return JSONResponse({"ok": True, "removed": removed})


@router.post("/api/history/ignore")
def api_history_ignore(body: IgnoreVideoRequest):
    vid = str(body.id or "").strip()
    if not vid:
        return JSONResponse({"ok": False, "error": "缺少视频 id"}, status_code=400)
    if body.ignored:
        record_video_status(
            vid,
            "ignored",
            title=body.title,
            tweet_url=body.tweet_url,
            tweet_account=body.tweet_account,
            author_url=body.author_url,
            url_cd=body.url_cd,
            duration=body.duration,
            pv=body.pv,
            favorite=body.favorite,
            posted_at=body.posted_at,
        )
        append_log(f"已忽略视频：{vid}")
    else:
        remove_video_record(vid)
    return JSONResponse({"ok": True, "ignored": body.ignored})


@router.get("/api/authors")
def api_authors_list():
    return JSONResponse({"ok": True, **list_authors()})


@router.post("/api/authors")
def api_authors_set(body: AuthorRelationRequest):
    handle = str(body.handle or "").strip().lstrip("@")
    if not handle:
        return JSONResponse({"ok": False, "error": "作者 handle 不能为空"}, status_code=400)
    relation = str(body.relation or "").strip().lower()
    if relation not in {"follow", "block", "none"}:
        return JSONResponse({"ok": False, "error": "relation 仅支持 follow / block / none"}, status_code=400)
    record = set_author_relation(handle, relation, note=body.note)
    if relation == "follow":
        append_log(f"已关注作者：@{handle}")
    elif relation == "block":
        append_log(f"已屏蔽作者：@{handle}")
    else:
        append_log(f"已移除作者标记：@{handle}")
    return JSONResponse({"ok": True, "author": record, **list_authors()})
