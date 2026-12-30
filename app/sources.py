"""多数据源扩展客户端：支持 Pektino（默认主源）、TwiIdol、TwiClip。

说明：
- CosXive (cosxive.net) 存在 18+ 年龄确认弹窗与 Cloudflare 拦截，且 robots.txt 禁用 /api/，
  按合规原则不绕过年龄门，暂不接入；TwiClip 聚合池中已间接包含部分 cosxive-* 条目。
- hotbunny / porn4fans / perverzija / xgroovy 触发 Cloudflare JS 挑战，不绕过，暂不接入。
- 各备用源启用独立限流（同域名请求间隔 ≥1s）、内存 TTL 缓存（15 分钟，随机流除外），
  遇到 403/429/451/Cloudflare 验证页立即中止报错，避免重试风暴。
- 单站失效不影响主源 Pektino，每个数据源均可独立开关。
"""
import re
import threading
import time
from collections import OrderedDict
from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple
from urllib.parse import quote, urlparse

import requests

from app.config import (
    ALLOWED_CATEGORY_SLUGS,
    DEFAULT_SOURCE,
    REQUEST_TIMEOUT,
    SOURCE_IDS,
    WATERFALL_SORT_OPTIONS,
)
from app.media_api import (
    PROBE_TIMEOUT,
    USER_AGENT,
    _clean_handle,
    _safe_http_url,
    _safe_int,
    extract_source_links,
    fetch_movie_source_info,
    fetch_pektino_media,
    generate_video_id,
    probe_source as probe_pektino_source,
)

# ── 站点常量 ──
TWIIDOL_ORIGIN = "https://www.twiidol.com"
TWICLIP_ORIGIN = "https://twiclip.app"

ALLOWED_MEDIA_HOSTS = {
    "video.twimg.com",
    "pbs.twimg.com",
    "twiclip.app",
    "www.twiclip.app",
    "pektino.com",
    "www.pektino.com",
}
ALLOWED_X_HOSTS = {
    "x.com",
    "www.x.com",
    "mobile.x.com",
    "twitter.com",
    "www.twitter.com",
    "mobile.twitter.com",
}

CACHE_TTL_SECONDS = 900  # 15 分钟（文档建议 10–30 分钟）
MAX_CACHE_ENTRIES = 128
SOURCE_CACHE_TTL_SECONDS = 3600
MIN_REQUEST_INTERVAL_SECONDS = 1.0  # 同域名最小请求间隔

_CLIP_ID_RE = re.compile(r"^[A-Za-z0-9_-]{4,80}$")
_PEKTINO_PREFIX_RE = re.compile(r"^pektino-([A-Za-z0-9_-]{6,32})$")
_MEDIA_PREFIX_RE = re.compile(r"^(?:twixive|cosxive)-(\d{10,25})$")
_X_PREFIX_RE = re.compile(r"^x-(\d{10,25})(?:-(\d+))?$")
_FS_UNSAFE_RE = re.compile(r"[^A-Za-z0-9_-]")
_CAPTION_HANDLE_PREFIX_RE = re.compile(r"^@[A-Za-z0-9_]{1,30}(?:\s*·\s*|\s+|$)")

# 数据源元信息与能力声明，供前端按能力降级展示
SOURCE_SPECS: Dict[str, dict] = {
    "pektino": {
        "id": "pektino",
        "label": "Pektino",
        "ranges": ["daily", "weekly", "monthly", "all", "treasure", "trending", "random"],
        "supports_category": True,
        "supports_sort": ["default", "pv", "favorite", "newest", "duration_desc", "duration_asc"],
        "note": "",
    },
    "twiidol": {
        "id": "twiidol",
        "label": "TwiIdol",
        "ranges": ["daily", "weekly", "monthly", "all", "newest", "random"],
        "supports_category": False,
        "supports_sort": ["default", "favorite"],
        "note": "日本偶像/写真垂直补充池；列表直含 mp4，无 X 原生播放/点赞数与时长",
    },
    "twiclip": {
        "id": "twiclip",
        "label": "TwiClip",
        "ranges": ["daily", "weekly", "monthly", "all", "trending", "newest"],
        "supports_category": False,
        "supports_sort": ["default", "pv", "favorite", "newest", "duration_desc", "duration_asc"],
        "note": "多上游聚合池（含 Pektino/TwiXive/CosXive 等）；部分点赞为估算值，播放/下载时按需解析直链",
    },
}

TWIIDOL_RANGE_MAP = {
    "daily": "24h",
    "weekly": "1w",
    "monthly": "1m",
    "all": "1y",
}

TWICLIP_BOARD_MAP = {
    "daily": "1d",
    "weekly": "7d",
    "monthly": "30d",
    "all": "all",
    "trending": "heat",
    "heat": "heat",
    "newest": "newest",
}
TWICLIP_SORT_MAP = {
    "pv": "views",
    "favorite": "likes",
    "duration_desc": "duration",
    "newest": "recent",
}
TWICLIP_FIXED_PAGE_SIZES = {
    "newest": 20,
}
TWICLIP_DEFAULT_PAGE_SIZE = 40


# ── 限流与缓存 ──
MIN_REQUEST_INTERVAL_SECONDS = 1.0
CACHE_TTL_SECONDS = 900
MAX_CACHE_ENTRIES = 64
_FS_UNSAFE_RE = re.compile(r"[^A-Za-z0-9._-]+")

_rate_lock = threading.Lock()
_last_request_ts: Dict[str, float] = {}

_cache_lock = threading.Lock()
_list_cache: "OrderedDict[tuple, Tuple[float, List[dict], bool]]" = OrderedDict()
_cursor_cache: "OrderedDict[tuple, object]" = OrderedDict()
_source_link_cache: "OrderedDict[str, Tuple[float, Dict[str, str]]]" = OrderedDict()


def clear_source_caches() -> None:
    """清空备用源内存缓存（主要供测试与手动刷新使用）。"""
    with _cache_lock:
        _list_cache.clear()
        _cursor_cache.clear()
        _source_link_cache.clear()


def _throttle(host: str, min_interval: float = MIN_REQUEST_INTERVAL_SECONDS) -> None:
    """对同一备用源域名保持至少 min_interval 秒的请求间隔。"""
    wait = 0.0
    with _rate_lock:
        now = time.monotonic()
        prev = _last_request_ts.get(host, 0.0)
        elapsed = now - prev
        if elapsed < min_interval:
            wait = min_interval - elapsed
            _last_request_ts[host] = prev + min_interval
        else:
            _last_request_ts[host] = now
    if wait > 0:
        time.sleep(wait)


def _cache_get(key: tuple) -> Optional[Tuple[List[dict], bool]]:
    now = time.monotonic()
    with _cache_lock:
        entry = _list_cache.get(key)
        if not entry:
            return None
        expires_at, items, has_next = entry
        if expires_at <= now:
            _list_cache.pop(key, None)
            return None
        _list_cache.move_to_end(key)
        return [dict(item) for item in items], has_next


def _cache_set(key: tuple, items: List[dict], has_next: bool) -> None:
    expires_at = time.monotonic() + CACHE_TTL_SECONDS
    with _cache_lock:
        _list_cache[key] = (expires_at, [dict(item) for item in items], has_next)
        _list_cache.move_to_end(key)
        while len(_list_cache) > MAX_CACHE_ENTRIES:
            _list_cache.popitem(last=False)


def _cursor_set(key: tuple, cursor: object) -> None:
    with _cache_lock:
        _cursor_cache[key] = cursor
        _cursor_cache.move_to_end(key)
        while len(_cursor_cache) > MAX_CACHE_ENTRIES:
            _cursor_cache.popitem(last=False)


def _cursor_get(key: tuple) -> object:
    with _cache_lock:
        return _cursor_cache.get(key)


def _sanitize_id(raw: object) -> str:
    cleaned = _FS_UNSAFE_RE.sub("_", str(raw or "").strip()).strip("_")
    return cleaned[:100]


def _friendly_source_error(site_name: str, exc: Exception) -> str:
    msg = str(exc)[:300]
    if isinstance(exc, requests.exceptions.ProxyError):
        return (
            f"{site_name}：{msg}（HTTP 代理连接失败：请确认代理地址与端口正确且部署环境可访问）"
        )
    if isinstance(
        exc,
        (
            requests.exceptions.SSLError,
            requests.exceptions.Timeout,
            requests.exceptions.ConnectionError,
        ),
    ):
        return (
            f"{site_name}：{msg}（无法连通或连接超时：若当前网络无法直连，请配置可用的 HTTP 代理）"
        )
    return f"{site_name}：{msg}"


def _check_blocked_response(resp: requests.Response, site_name: str) -> None:
    """遇到 403/429/451 或 Cloudflare 验证页立即中止，不做绕过或重试。"""
    status = resp.status_code
    if status == 451:
        raise ValueError(f"{site_name} 返回 451 地区/法律限制拦截，已停止请求（请更换网络环境或关闭该源）")
    if status == 403:
        raise ValueError(f"{site_name} 返回 403 拒绝访问，已停止请求（请稍后重试或关闭该数据源）")
    if status == 429:
        raise ValueError(f"{site_name} 返回 429 请求过于频繁，已停止请求（请稍后再试）")
    cf_mitigated = (resp.headers.get("cf-mitigated") or "").lower()
    if cf_mitigated == "challenge":
        raise ValueError(f"{site_name} 触发 Cloudflare 验证，已停止请求")
    content_type = (resp.headers.get("Content-Type") or "").lower()
    if "html" in content_type:
        snippet = (resp.text or "")[:1200]
        if "Just a moment..." in snippet or "cf-browser-verification" in snippet:
            raise ValueError(f"{site_name} 返回 Cloudflare 验证页，已停止请求")


# ── 安全校验与规整工具 ──

def get_sources_info(enabled_sources: Optional[List[str]] = None) -> List[dict]:
    """返回所有已登记数据源的能力与启用状态。"""
    enabled = set(enabled_sources if enabled_sources is not None else SOURCE_IDS)
    return [
        {**spec, "enabled": sid in enabled}
        for sid, spec in SOURCE_SPECS.items()
    ]


def _safe_allowed_media_url(value: object) -> str:
    url = _safe_http_url(value)
    if not url:
        return ""
    host = urlparse(url).netloc.lower()
    if host in ALLOWED_MEDIA_HOSTS:
        return url
    return ""


def _safe_x_url(value: object) -> str:
    url = _safe_http_url(value)
    if not url:
        return ""
    host = urlparse(url).netloc.lower()
    if host in ALLOWED_X_HOSTS:
        return url
    return ""


def _normalize_float_duration(value: object) -> Optional[int]:
    if value is None or isinstance(value, bool):
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    if num <= 0:
        return None
    if num > 10000:
        return max(1, round(num / 1000))
    return max(1, round(num))


def _ts_ms_to_iso(ts: object) -> str:
    if ts is None or isinstance(ts, bool):
        return ""
    try:
        value = float(ts)
    except (TypeError, ValueError):
        return ""
    if value <= 0:
        return ""
    if value > 1e11:
        value = value / 1000.0
    try:
        return datetime.fromtimestamp(value, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    except (OSError, OverflowError, ValueError):
        return ""


def _request_json(
    url: str,
    *,
    params: Optional[dict],
    headers: dict,
    proxies,
    site_name: str,
    host: str,
    timeout: int = REQUEST_TIMEOUT,
) -> dict:
    _throttle(host)
    try:
        resp = requests.get(
            url,
            params=params,
            headers=headers,
            timeout=timeout,
            proxies=proxies or None,
        )
    except Exception as exc:
        raise ValueError(_friendly_source_error(site_name, exc)) from exc

    _check_blocked_response(resp, site_name)
    if resp.status_code >= 400:
        raise ValueError(f"{site_name} 返回 HTTP {resp.status_code}")

    raw_text = (resp.text or "").strip()
    if not raw_text:
        raise ValueError(f"{site_name} 返回空响应（HTTP {resp.status_code}）")
    try:
        payload = resp.json()
    except ValueError as exc:
        raise ValueError(f"{site_name} 返回非 JSON 内容：{raw_text[:160]}") from exc
    if not isinstance(payload, dict):
        raise ValueError(f"{site_name} 响应结构异常")
    return payload


# ── TwiIdol（www.twiidol.com） ──

def parse_twiidol_item(raw: object) -> Optional[dict]:
    """把 TwiIdol /api/ranking 或 /api/home|history 的条目规整为统一格式。

    注意：TwiIdol 的 count 为站内下载/点赞行为计数，不代表 X 原生播放/点赞数，
    因此 pv / favorite 统一保持 None，避免误导。
    """
    if not isinstance(raw, dict):
        return None
    video_url = _safe_allowed_media_url(raw.get("bestVideoUrl"))
    if not video_url:
        return None

    tweet_id = str(raw.get("tweetId") or raw.get("mediaKey") or "").strip()
    if tweet_id.isdigit() and len(tweet_id) >= 10:
        video_id = tweet_id
        tweet_url = f"https://x.com/i/web/status/{tweet_id}"
    else:
        video_id = _sanitize_id(generate_video_id(video_url))
        tweet_url = ""
    if not video_id:
        return None

    handle = _clean_handle(raw.get("userName"))
    author_url = f"https://x.com/{handle}" if handle else ""
    display_name = str(raw.get("userDisplayName") or "").strip()
    title = display_name or (f"@{handle}" if handle else video_id)

    thumb_url = _safe_allowed_media_url(raw.get("thumbnailUrl"))
    posted_at = str(raw.get("createdAt") or "").strip() or _ts_ms_to_iso(raw.get("ts"))

    return {
        "id": video_id,
        "url": video_url,
        "thumbnail": thumb_url,
        "title": title,
        "pv": None,
        "favorite": None,
        "duration": None,
        "posted_at": posted_at,
        "comment_count": None,
        "tweet_url": tweet_url,
        "tweet_account": handle,
        "author_url": author_url,
        "url_cd": "",
        "source": "twiidol",
        "source_clip_id": None,
        "likes_estimated": False,
    }


def parse_twiidol_items(raw_items: object) -> List[dict]:
    if not isinstance(raw_items, list):
        return []
    result: List[dict] = []
    seen = set()
    for raw in raw_items:
        item = parse_twiidol_item(raw)
        if item is not None and item["id"] not in seen:
            seen.add(item["id"])
            result.append(item)
    return result


def fetch_twiidol_media(
    proxies,
    ranking_range: str = "weekly",
    page: int = 1,
    per_page: int = 30,
    sort: str = "",
    seed: str = "",
) -> Tuple[List[dict], bool]:
    safe_page = max(1, int(page))
    safe_limit = max(1, min(100, int(per_page or 30)))
    rng = str(ranking_range or "weekly").strip()
    safe_sort = str(sort or "").strip()

    is_random = rng == "random"
    cache_key = ("twiidol", rng, safe_page, safe_limit, safe_sort)
    if not is_random:
        cached = _cache_get(cache_key)
        if cached is not None:
            return cached

    headers = {
        "Accept": "application/json",
        "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
        "User-Agent": USER_AGENT,
        "Referer": f"{TWIIDOL_ORIGIN}/zh-cn/ranking",
    }

    if rng in {"newest", "trending", "random"}:
        endpoint = f"{TWIIDOL_ORIGIN}/api/history"
        params: Dict[str, object] = {"range": "1y", "limit": safe_limit}
        if is_random:
            params["random"] = "1"
            params["seed"] = str(seed or int(time.time() * 1000))
        elif safe_page > 1:
            cursor_key = ("twiidol", rng, safe_limit, safe_sort, safe_page - 1)
            prev_cursor = _cursor_get(cursor_key)
            params["cursor"] = prev_cursor if prev_cursor is not None else (safe_page - 1) * safe_limit
    else:
        api_range = TWIIDOL_RANGE_MAP.get(rng, "1w")
        # 24h 的 likes 榜实测为空，views 全档位为空，统一仅在非 24h 且按收藏时切换 likes
        metric = "likes" if (safe_sort == "favorite" and api_range != "24h") else "downloads"
        endpoint = f"{TWIIDOL_ORIGIN}/api/ranking"
        params = {"range": api_range, "limit": safe_limit, "metric": metric}
        if safe_page > 1:
            cursor_key = ("twiidol", rng, safe_limit, safe_sort, safe_page - 1)
            prev_cursor = _cursor_get(cursor_key)
            params["cursor"] = prev_cursor if prev_cursor is not None else (safe_page - 1) * safe_limit

    payload = _request_json(
        endpoint,
        params=params,
        headers=headers,
        proxies=proxies,
        site_name="TwiIdol",
        host="www.twiidol.com",
    )
    items = parse_twiidol_items(payload.get("items"))
    next_cursor = payload.get("nextCursor")
    has_next = next_cursor is not None and len(items) > 0
    if next_cursor is not None and not is_random:
        _cursor_set(("twiidol", rng, safe_limit, safe_sort, safe_page), next_cursor)

    if not is_random:
        _cache_set(cache_key, items, has_next)
    return items, has_next


# ── TwiClip（twiclip.app） ──

def _extract_twiclip_ids(clip_id: str) -> Tuple[str, str]:
    """根据 clipId 前缀提取 (文件系统安全的去重 ID, pektino url_cd)。"""
    m_pek = _PEKTINO_PREFIX_RE.match(clip_id)
    if m_pek:
        return _sanitize_id(f"twiclip_{clip_id}"), m_pek.group(1)

    m_media = _MEDIA_PREFIX_RE.match(clip_id)
    if m_media:
        return m_media.group(1), ""

    m_x = _X_PREFIX_RE.match(clip_id)
    if m_x:
        tweet_id = m_x.group(1)
        idx = m_x.group(2)
        if idx and idx != "1":
            return f"{tweet_id}_{idx}", ""
        return tweet_id, ""

    return _sanitize_id(f"twiclip_{clip_id}"), ""


def parse_twiclip_item(raw: object) -> Optional[dict]:
    """把 TwiClip /api/clips 的单个条目规整为统一格式。

    列表不预拉 /media/video/ 或 /tweet/，播放/下载时按需走 302 重定向到 video.twimg.com，
    点击“来源”时再按 source_clip_id 懒解析 X 原帖链接。
    """
    if not isinstance(raw, dict):
        return None
    clip_id = str(raw.get("id") or "").strip()
    if not _CLIP_ID_RE.match(clip_id):
        return None

    video_id, url_cd = _extract_twiclip_ids(clip_id)
    if not video_id:
        return None

    handle = _clean_handle(raw.get("author"))
    page_url = _safe_x_url(raw.get("page"))
    tweet_url, handle, author_url = extract_source_links(page_url, handle)

    caption = str(raw.get("caption") or "").strip()
    if handle and caption:
        stripped = _CAPTION_HANDLE_PREFIX_RE.sub("", caption).strip()
        if stripped:
            caption = stripped
    title = caption or (f"@{handle}" if handle else clip_id)

    likes_estimated = raw.get("estimated_likes") is not None
    likes = _safe_int(raw.get("likes"))
    views = _safe_int(raw.get("views"))
    duration = _normalize_float_duration(raw.get("duration_seconds"))

    quoted_id = quote(clip_id, safe="")
    return {
        "id": video_id,
        "url": f"{TWICLIP_ORIGIN}/media/video/{quoted_id}",
        "thumbnail": f"{TWICLIP_ORIGIN}/media/cover/{quoted_id}",
        "title": title,
        "pv": views,
        "favorite": likes,
        "duration": duration,
        "posted_at": "",
        "comment_count": None,
        "tweet_url": tweet_url,
        "tweet_account": handle,
        "author_url": author_url,
        "url_cd": url_cd,
        "source": "twiclip",
        "source_clip_id": clip_id,
        "likes_estimated": likes_estimated,
    }


def parse_twiclip_items(raw_items: object) -> List[dict]:
    if not isinstance(raw_items, list):
        return []
    result: List[dict] = []
    seen = set()
    for raw in raw_items:
        item = parse_twiclip_item(raw)
        if item is not None and item["id"] not in seen:
            seen.add(item["id"])
            result.append(item)
    return result


def fetch_twiclip_media(
    proxies,
    ranking_range: str = "daily",
    page: int = 1,
    per_page: int = 40,
    sort: str = "",
) -> Tuple[List[dict], bool]:
    safe_page = max(1, int(page))
    rng = str(ranking_range or "daily").strip()
    board = TWICLIP_BOARD_MAP.get(rng, "1d")
    page_size = TWICLIP_FIXED_PAGE_SIZES.get(board, TWICLIP_DEFAULT_PAGE_SIZE)
    safe_sort = str(sort or "").strip()
    api_sort = "rank" if board in {"heat", "newest"} else TWICLIP_SORT_MAP.get(safe_sort, "rank")

    cache_key = ("twiclip", board, safe_page, api_sort)
    cached = _cache_get(cache_key)
    if cached is not None:
        return cached

    offset = (safe_page - 1) * page_size
    params: Dict[str, object] = {
        "board": board,
        "offset": offset,
        "sort": api_sort,
        "likes": 0,
    }
    headers = {
        "Accept": "application/json",
        "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
        "User-Agent": USER_AGENT,
        "Referer": f"{TWICLIP_ORIGIN}/",
    }

    payload = _request_json(
        f"{TWICLIP_ORIGIN}/api/clips",
        params=params,
        headers=headers,
        proxies=proxies,
        site_name="TwiClip",
        host="twiclip.app",
    )
    raw_items = payload.get("items") or []
    items = parse_twiclip_items(raw_items)
    total = _safe_int(payload.get("total"))
    if total is not None:
        has_next = offset + len(raw_items) < total and len(raw_items) > 0
    else:
        has_next = len(raw_items) >= page_size

    _cache_set(cache_key, items, has_next)
    return items, has_next


def fetch_twiclip_source_info(proxies, clip_id: str) -> Dict[str, str]:
    """懒解析 TwiClip 条目对应的 X 原帖链接（通过 /tweet/{clip_id} 的 302 Location）。"""
    cid = str(clip_id or "").strip()
    if not _CLIP_ID_RE.match(cid):
        raise ValueError("无效的 TwiClip 条目标识 clip_id")

    now = time.monotonic()
    with _cache_lock:
        cached = _source_link_cache.get(cid)
        if cached and cached[0] > now:
            _source_link_cache.move_to_end(cid)
            return dict(cached[1])

    _throttle("twiclip.app")
    headers = {
        "Accept": "text/html,application/xhtml+xml,*/*;q=0.8",
        "User-Agent": USER_AGENT,
        "Referer": f"{TWICLIP_ORIGIN}/",
    }
    try:
        resp = requests.get(
            f"{TWICLIP_ORIGIN}/tweet/{quote(cid, safe='')}",
            headers=headers,
            timeout=PROBE_TIMEOUT,
            proxies=proxies or None,
            allow_redirects=False,
        )
    except Exception as exc:
        raise ValueError(_friendly_source_error("TwiClip", exc)) from exc

    _check_blocked_response(resp, "TwiClip")
    location = resp.headers.get("Location", "")
    tweet_url = _safe_x_url(location)
    tweet_url, tweet_account, author_url = extract_source_links(tweet_url, "")
    result = {
        "tweet_url": tweet_url,
        "tweet_account": tweet_account,
        "author_url": author_url,
    }
    if tweet_url:
        with _cache_lock:
            _source_link_cache[cid] = (now + SOURCE_CACHE_TTL_SECONDS, dict(result))
            _source_link_cache.move_to_end(cid)
            while len(_source_link_cache) > MAX_CACHE_ENTRIES:
                _source_link_cache.popitem(last=False)
    return result


# ── 统一调度与连通性探测 ──

def fetch_media_items(
    proxies,
    source: str = DEFAULT_SOURCE,
    ranking_range: str = "daily",
    page: int = 1,
    per_page: int = 30,
    category: str = "",
    sort: str = "",
    seed: str = "",
) -> Tuple[List[dict], bool]:
    """统一拉取入口：按 source 分发到 Pektino / TwiIdol / TwiClip。"""
    src = str(source or DEFAULT_SOURCE).strip().lower()
    if src == "twiidol":
        return fetch_twiidol_media(
            proxies,
            ranking_range=ranking_range,
            page=page,
            per_page=per_page,
            sort=sort,
            seed=seed,
        )
    if src == "twiclip":
        return fetch_twiclip_media(
            proxies,
            ranking_range=ranking_range,
            page=page,
            per_page=per_page,
            sort=sort,
        )

    safe_cat = str(category or "").strip()
    if safe_cat not in ALLOWED_CATEGORY_SLUGS:
        safe_cat = ""
    safe_sort = sort if sort in WATERFALL_SORT_OPTIONS else ""
    items, has_next = fetch_pektino_media(
        proxies,
        ranking_range=ranking_range,
        page=page,
        per_page=per_page,
        category=safe_cat,
        sort=safe_sort or "pv",
    )
    for item in items:
        item.setdefault("source", "pektino")
        item.setdefault("source_clip_id", None)
        item.setdefault("likes_estimated", False)
    return items, has_next


def resolve_source_links(
    proxies,
    *,
    source: str = "pektino",
    url_cd: str = "",
    clip_id: str = "",
) -> Dict[str, str]:
    """统一的原帖链接补全入口。"""
    src = str(source or "pektino").strip().lower()
    if src == "twiclip" or (not url_cd and clip_id):
        return fetch_twiclip_source_info(proxies, clip_id)
    if src == "pektino" and url_cd:
        return fetch_movie_source_info(proxies, url_cd)
    raise ValueError("当前数据源不支持按此标识补全原帖链接")


def probe_media_source(
    proxies: Optional[Dict[str, str]],
    source: str = DEFAULT_SOURCE,
    timeout: int = PROBE_TIMEOUT,
) -> dict:
    """探测指定数据源连通性，供设置页“测速”使用。"""
    src = str(source or DEFAULT_SOURCE).strip().lower()
    if src == "pektino":
        return probe_pektino_source(proxies, timeout=timeout)

    started = time.monotonic()
    try:
        if src == "twiidol":
            payload = _request_json(
                f"{TWIIDOL_ORIGIN}/api/ranking",
                params={"range": "1w", "limit": 1, "metric": "downloads"},
                headers={
                    "Accept": "application/json",
                    "User-Agent": USER_AGENT,
                    "Referer": f"{TWIIDOL_ORIGIN}/zh-cn/ranking",
                },
                proxies=proxies,
                site_name="TwiIdol",
                host="www.twiidol.com",
                timeout=timeout,
            )
            count = len(payload.get("items") or [])
        elif src == "twiclip":
            payload = _request_json(
                f"{TWICLIP_ORIGIN}/api/clips",
                params={"board": "1d", "offset": 0, "sort": "rank", "likes": 0},
                headers={
                    "Accept": "application/json",
                    "User-Agent": USER_AGENT,
                    "Referer": f"{TWICLIP_ORIGIN}/",
                },
                proxies=proxies,
                site_name="TwiClip",
                host="twiclip.app",
                timeout=timeout,
            )
            count = len(payload.get("items") or [])
        else:
            raise ValueError(f"未知数据源：{src}")
    except Exception as exc:
        elapsed = int((time.monotonic() - started) * 1000)
        return {
            "ok": False,
            "status": None,
            "elapsed_ms": elapsed,
            "items": None,
            "error": str(exc),
        }

    elapsed = int((time.monotonic() - started) * 1000)
    return {
        "ok": True,
        "status": 200,
        "elapsed_ms": elapsed,
        "items": count,
        "error": None,
    }
