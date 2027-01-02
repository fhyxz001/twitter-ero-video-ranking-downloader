"""视频对象（XTOK_API.md 第 3 节）：校验、规整，以及与内部条目的相互转换。

下载队列、同步快照、「发到手机」和点赞都使用同一种对象，字段只在这里定义一次。
"""
import re
from typing import Optional

from pydantic import AliasChoices, BaseModel, ConfigDict, Field

from app.library import Entry
from app.media_api import clean_handle, safe_int
from app.media_rules import (
    CLIP_ID_RE,
    VIDEO_ID_RE,
    check_video_url,
    clean_text,
    clip_id_from_url,
    clip_identity,
    is_cover_url,
    is_relay_video_url,
    safe_http_url,
)
from app.source_specs import ALLOWED_SOURCES, DEFAULT_SOURCE

MAX_TITLE_LENGTH = 300
_CONTROL_RE = re.compile(r"[\x00-\x1f\x7f]+")
_URL_CD_RE = re.compile(r"[A-Za-z0-9_-]{1,64}")


class VideoIn(BaseModel):
    """接口收到的视频对象。别名兼容网页瀑布流条目的字段名，未知字段忽略。"""

    model_config = ConfigDict(extra="ignore", coerce_numbers_to_str=True)

    request_id: Optional[str] = Field(default=None, max_length=64)
    source: Optional[str] = Field(default=None, max_length=32)
    video_id: str = Field(validation_alias=AliasChoices("video_id", "id"), max_length=200)
    title: Optional[str] = Field(default=None, max_length=4000)
    url: str = Field(default="", max_length=4096)
    clip_id: Optional[str] = Field(
        default=None, validation_alias=AliasChoices("clip_id", "source_clip_id"), max_length=200)
    thumbnail: Optional[str] = Field(default=None, max_length=4096)
    author: Optional[str] = Field(
        default=None, validation_alias=AliasChoices("author", "tweet_account"), max_length=200)
    author_url: Optional[str] = Field(default=None, max_length=4096)
    source_url: Optional[str] = Field(
        default=None, validation_alias=AliasChoices("source_url", "tweet_url"), max_length=4096)
    url_cd: Optional[str] = Field(default=None, max_length=200)
    duration: Optional[float] = None
    posted_at: Optional[str] = Field(default=None, max_length=64)
    play_count: Optional[int] = Field(default=None, validation_alias=AliasChoices("play_count", "pv"))
    favorite_count: Optional[int] = Field(default=None, validation_alias=AliasChoices("favorite_count", "favorite"))
    comment_count: Optional[int] = None


def _line(value: object, limit: int) -> str:
    return _CONTROL_RE.sub(" ", clean_text(value or "")).strip()[:limit]


def _duration(value: object) -> Optional[int]:
    if isinstance(value, (int, float)) and not isinstance(value, bool) and 0 < value < 7 * 86400:
        return max(1, int(value + 0.5))
    return None


def clean_snapshot(data: dict) -> dict:
    """规整展示字段；不可信的链接直接清空，不报错。"""
    video_id = str(data.get("video_id") or "").strip()
    if not VIDEO_ID_RE.fullmatch(video_id):
        raise ValueError("无效的视频编号")
    source = str(data.get("source") or DEFAULT_SOURCE).strip().lower()
    if source not in ALLOWED_SOURCES:
        raise ValueError(f"不支持的数据源：{_line(source, 32)}")
    clip_id = str(data.get("clip_id") or "").strip()
    url_cd = str(data.get("url_cd") or "").strip()
    url = str(data.get("url") or "").strip()
    thumbnail = str(data.get("thumbnail") or "").strip()
    return {
        "source": source,
        "video_id": video_id,
        "title": _line(data.get("title"), MAX_TITLE_LENGTH) or video_id,
        "url": url if is_relay_video_url(url) else "",
        "clip_id": clip_id if CLIP_ID_RE.fullmatch(clip_id) else "",
        "thumbnail": thumbnail if is_cover_url(thumbnail) else "",
        "author": clean_handle(data.get("author")),
        "author_url": safe_http_url(data.get("author_url")),
        "source_url": safe_http_url(data.get("source_url")),
        "url_cd": url_cd if _URL_CD_RE.fullmatch(url_cd) else "",
        "duration": _duration(data.get("duration")),
        "posted_at": _line(data.get("posted_at"), 40),
    }


def clean_download(data: dict) -> dict:
    """下载任务要求更严：地址必须属于该数据源，TwiClip 的 ID 必须与 clip_id 对得上。"""
    url = str(data.get("url") or "").strip()
    clip_id = str(data.get("clip_id") or "").strip()
    if clip_id and not CLIP_ID_RE.fullmatch(clip_id):
        # 明确传了但格式不对，说明调用方有问题，不能当成没传
        raise ValueError("clip_id 格式不正确")
    video = clean_snapshot(data)
    video["url"] = check_video_url(video["source"], url)
    if video["source"] == "twiclip":
        clip_id = clip_id_from_url(url)
        if video["clip_id"] and video["clip_id"] != clip_id:
            raise ValueError("clip_id 与视频地址不一致")
        if clip_identity(clip_id)[0] != video["video_id"]:
            raise ValueError("视频编号与 clip_id 不一致")
        video["clip_id"] = clip_id
    for key in ("play_count", "favorite_count", "comment_count"):
        video[key] = safe_int(data.get(key))
    return video


def from_feed_item(item: dict) -> dict:
    """数据源条目 → 视频对象字段名。"""
    return {
        "source": item["source"],
        "video_id": item["id"],
        "title": item["title"],
        "url": item["url"],
        "clip_id": item.get("source_clip_id") or "",
        "thumbnail": item.get("thumbnail") or "",
        "author": item.get("tweet_account") or "",
        "author_url": item.get("author_url") or "",
        "source_url": item.get("tweet_url") or "",
        "url_cd": item.get("url_cd") or "",
        "duration": item.get("duration"),
        "posted_at": item.get("posted_at") or "",
        "play_count": item.get("pv"),
        "favorite_count": item.get("favorite"),
        "comment_count": item.get("comment_count"),
    }


def from_library(entry: Entry, duration: Optional[int] = None) -> dict:
    """本地文件 → 同步快照。没有源地址时 url 为空，客户端凭 media_key 播放。"""
    snapshot = clean_snapshot({
        "source": entry.source or DEFAULT_SOURCE,
        "video_id": entry.id,
        "title": entry.title,
        "url": entry.meta.get("url"),
        "clip_id": entry.meta.get("clip_id"),
        "thumbnail": entry.meta.get("thumbnail"),
        "author": entry.author,
        "author_url": entry.meta.get("author_url"),
        "source_url": entry.source_url,
        "url_cd": entry.meta.get("url_cd"),
        "duration": duration or entry.duration,
        "posted_at": entry.meta.get("posted_at"),
    })
    return {**snapshot, "source": entry.source or None, "media_key": entry.key}
