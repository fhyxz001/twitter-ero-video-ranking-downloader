"""第一/二档扩展数据源客户端（零新增依赖，全部直链 MP4 且无需 Referer）。

已接入（经 2026-12-29 只读实测验证）：
- redgifs  (Tier 1 JSON API) ：竖屏短视频，匿名 Bearer Token（401 自动刷新），直链 MP4
- xxxtik   (Tier 1 JSON API) ：周期榜单聚合源，二阶段并发经 RedGIFs 解析，跨站按 RedGIFs ID 去重
- eporner  (Tier 2 HTML)     ：卡片解析 + 按需 /xhr/video/ 解析直链 MP4
- xvideos  (Tier 2 HTML)     ：卡片解析 + 按需 html5player 解析直链 MP4
- xnxx     (Tier 2 HTML)     ：卡片解析 + 按需 html5player 解析直链 MP4

暂未接入（按合规与依赖边界说明）：
- hotbunny / porn4fans / perverzija / xgroovy：2026-12-29 实测触发 Cloudflare JS 挑战（403 cf-mitigated=challenge），不绕过
- fikfap / pornhub-shorties：播放依赖 HLS（m3u8）及分片合并（且 fikfap 全程强校验 Referer + ~3h 签名过期）
- erome：直链 MP4 但强校验 Referer（无 Referer 返回 403），需额外反代
- kwiky / clapdat / xhamster：接口或鉴权细节尚待进一步抓包核实
"""
import html as html_lib
import json
import re
import threading
import time
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple
from urllib.parse import urljoin, urlparse

import requests

from app.config import REQUEST_TIMEOUT
from app.media_api import PROBE_TIMEOUT, USER_AGENT, _safe_http_url, _safe_int

# ── 站点常量 ──
REDGIFS_WEB_ORIGIN = "https://www.redgifs.com"
REDGIFS_API_ORIGIN = "https://api.redgifs.com"
XXXTIK_WEB_ORIGIN = "https://xxxtik.com"
XXXTIK_API_ORIGIN = "https://xxxtik-api-iw98m.ondigitalocean.app"
EPORNER_ORIGIN = "https://www.eporner.com"
XVIDEOS_ORIGIN = "https://www.xvideos.com"
XNXX_ORIGIN = "https://www.xnxx.com"

LAZY_RESOLVE_SOURCES = frozenset({"eporner", "xvideos", "xnxx"})

_REDGIFS_ALLOWED_DOMAINS = ("redgifs.com",)
_EPORNER_ALLOWED_DOMAINS = ("eporner.com",)
_XVIDEOS_MEDIA_DOMAINS = ("xvideos-cdn.com",)
_XNXX_MEDIA_DOMAINS = ("xnxx-cdn.com",)
_ALLOWED_X_HOSTS = {
    "x.com",
    "www.x.com",
    "mobile.x.com",
    "twitter.com",
    "www.twitter.com",
    "mobile.twitter.com",
}

CACHE_TTL_SECONDS = 900  # 15 分钟
MAX_CACHE_ENTRIES = 128
SOURCE_CACHE_TTL_SECONDS = 3600
PLAY_URL_CACHE_TTL_SECONDS = 300  # 5 分钟（直链含签名过期，短缓存不落盘）
REDGIFS_TOKEN_TTL_SECONDS = 3300  # 55 分钟（JWT 实际 24h，提前刷新）
MIN_REQUEST_INTERVAL_SECONDS = 1.0
MAX_STAGE2_WORKERS = 8

_FS_UNSAFE_RE = re.compile(r"[^A-Za-z0-9_-]")
_REDGIFS_ID_RE = re.compile(r"^[A-Za-z0-9]{4,80}$")
_REDGIFS_WATCH_RE = re.compile(r"redgifs\.com/watch/([A-Za-z0-9]{4,80})", re.IGNORECASE)
_CLIP_ID_SAFE_RE = re.compile(r"^[A-Za-z0-9]{4,32}$")
_UUID_RE = re.compile(r"^[0-9a-fA-F-]{32,40}$")
_COMPACT_COUNT_RE = re.compile(r"([\d.,]+)\s*([kKmMbB]?)")
_DURATION_HMS_RE = re.compile(r"\b(\d{1,2}):(\d{2})(?::(\d{2}))?\b")
_DURATION_UNITS_RE = re.compile(r"(\d+)\s*(h|hr|hrs|hour|hours|m|min|mins|minute|minutes|s|sec|secs|second|seconds)\b", re.IGNORECASE)
_EPORNER_VIDEO_HREF_RE = re.compile(r'href="(/video-([A-Za-z0-9]{4,32})/[^"]*)"')
_EPORNER_HASH_RE = re.compile(r"hash\s*=\s*'([0-9a-f]{32})'", re.IGNORECASE)
_EPORNER_VID_RE = re.compile(r"vid\s*=\s*'([A-Za-z0-9]{4,32})'")
_HTML5_HIGH_RE = re.compile(r"html5player\.setVideoUrlHigh\('([^']+)'\)")
_HTML5_LOW_RE = re.compile(r"html5player\.setVideoUrlLow\('([^']+)'\)")
_HTML5_HLS_RE = re.compile(r"html5player\.setVideoHLS\('([^']+)'\)")
_TAG_STRIP_RE = re.compile(r"<[^>]+>")

EXTRA_SOURCE_SPECS: Dict[str, dict] = {
    "redgifs": {
        "id": "redgifs",
        "label": "RedGIFs",
        "ranges": ["daily", "weekly", "monthly", "all", "treasure", "newest"],
        "supports_category": False,
        "supports_sort": ["default", "pv", "favorite", "newest", "duration_desc", "duration_asc"],
        "range_labels": {"treasure": "资深精选"},
        "note": "竖屏短视频 JSON API（直链 MP4、无 Referer）；部分网络可能触发 Cloudflare 451 地区限制",
    },
    "xxxtik": {
        "id": "xxxtik",
        "label": "XXXTik",
        "ranges": ["weekly", "monthly", "all", "newest"],
        "supports_category": False,
        "supports_sort": ["default", "pv", "favorite", "newest", "duration_desc", "duration_asc"],
        "note": "RedGIFs 周期榜单聚合源（二阶段并发解析直链 MP4，自动跳过已删条目，跨站按 RedGIFs ID 去重）",
    },
    "eporner": {
        "id": "eporner",
        "label": "Eporner",
        "ranges": ["all", "treasure", "trending", "newest"],
        "supports_category": False,
        "supports_sort": ["default", "pv", "newest", "duration_desc", "duration_asc"],
        "range_labels": {"all": "最多观看", "treasure": "最高评分", "trending": "精选"},
        "note": "长视频 HTML 源（500万+ 库，播放/下载时按需解析直链 MP4，无 Referer）",
    },
    "xvideos": {
        "id": "xvideos",
        "label": "XVideos",
        "ranges": ["monthly", "newest"],
        "supports_category": False,
        "supports_sort": ["default", "pv", "duration_desc", "duration_asc"],
        "range_labels": {"monthly": "月度精选"},
        "note": "长视频 HTML 源（播放/下载时按需解析直链 MP4，无 Referer）",
    },
    "xnxx": {
        "id": "xnxx",
        "label": "XNXX",
        "ranges": ["all"],
        "supports_category": False,
        "supports_sort": ["default", "pv", "duration_desc", "duration_asc"],
        "range_labels": {"all": "最热榜"},
        "note": "长视频 HTML 源（仅提供 /hits 最热榜；播放/下载时按需解析直链 MP4，无 Referer）",
    },
}

EXTRA_SOURCE_IDS = frozenset(EXTRA_SOURCE_SPECS.keys())

_EPORNER_RANGE_PATHS = {
    "newest": "/",
    "all": "/most-viewed/",
    "treasure": "/top-rated/",
    "trending": "/best-videos/",
}
_XXXTIK_RANGE_PATHS = {
    "weekly": "/post/top/week",
    "monthly": "/post/top/month",
    "all": "/post/top/all",
    "newest": "/post/new",
}
_EPORNER_QUALITY_RANK = ("1080p", "720p", "1440p", "480p", "2160p", "360p", "240p")


# ── 共享限流与缓存（同时供 app.sources 复用） ──
_rate_lock = threading.Lock()
_last_request_ts: Dict[str, float] = {}

_cache_lock = threading.Lock()
_list_cache: "OrderedDict[tuple, Tuple[float, List[dict], bool]]" = OrderedDict()
_cursor_cache: "OrderedDict[tuple, object]" = OrderedDict()
_source_link_cache: "OrderedDict[str, Tuple[float, Dict[str, str]]]" = OrderedDict()
_redgifs_gif_cache: "OrderedDict[str, Tuple[float, Optional[dict]]]" = OrderedDict()
_play_url_cache: "OrderedDict[Tuple[str, str], Tuple[float, str]]" = OrderedDict()

_token_lock = threading.Lock()
_redgifs_token_cache: Dict[str, Tuple[float, str, requests.Session]] = {}


def clear_extra_caches() -> None:
    """清空所有备用源内存缓存（含列表、游标、直链与 RedGIFs 临时 Token）。"""
    with _cache_lock:
        _list_cache.clear()
        _cursor_cache.clear()
        _source_link_cache.clear()
        _redgifs_gif_cache.clear()
        _play_url_cache.clear()
    with _token_lock:
        _redgifs_token_cache.clear()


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


def _is_allowed_domain(url: object, domain_suffixes: Tuple[str, ...]) -> str:
    safe = _safe_http_url(url)
    if not safe:
        return ""
    host = urlparse(safe).netloc.lower().split(":", 1)[0]
    for suffix in domain_suffixes:
        s = suffix.lower()
        if host == s or host.endswith(f".{s}"):
            return safe
    return ""


def _ts_to_iso(ts: object) -> str:
    if ts is None or isinstance(ts, bool):
        return ""
    try:
        value = float(ts)
    except (TypeError, ValueError):
        return ""
    if value <= 0:
        return ""
    if value > 1e11:
        value /= 1000.0
    try:
        return datetime.fromtimestamp(value, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    except (OSError, OverflowError, ValueError):
        return ""


def _normalize_duration_sec(value: object) -> Optional[int]:
    if value is None or isinstance(value, bool):
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    if num <= 0:
        return None
    if num > 10000:
        return max(1, round(num / 1000.0))
    return max(1, round(num))


def parse_compact_count(text: object) -> Optional[int]:
    """把 '76.9k' / '47.7M' / '215,853' 规整为整数；无法识别返回 None。"""
    s = html_lib.unescape(str(text or "")).strip()
    if not s:
        return None
    m = _COMPACT_COUNT_RE.search(s)
    if not m:
        return None
    raw_num = m.group(1).replace(",", "")
    suffix = m.group(2).lower()
    try:
        num = float(raw_num)
    except ValueError:
        return None
    mult = {"k": 1_000, "m": 1_000_000, "b": 1_000_000_000}.get(suffix, 1)
    val = int(round(num * mult))
    return val if val >= 0 else None


def parse_duration_text(text: object) -> Optional[int]:
    """把 '1:19' / '1:02:03' / '25 min' / '7min' / '1 h 12 min' 解析为秒数。"""
    s = html_lib.unescape(str(text or "")).strip()
    if not s:
        return None
    m_hms = _DURATION_HMS_RE.search(s)
    if m_hms:
        first = int(m_hms.group(1))
        second = int(m_hms.group(2))
        third = m_hms.group(3)
        if third is not None:
            total = first * 3600 + second * 60 + int(third)
        else:
            total = first * 60 + second
        return total if total > 0 else None
    total = 0
    matched = False
    for m in _DURATION_UNITS_RE.finditer(s):
        matched = True
        val = int(m.group(1))
        unit = m.group(2).lower()
        if unit.startswith("h"):
            total += val * 3600
        elif unit.startswith("m"):
            total += val * 60
        else:
            total += val
    return total if matched and total > 0 else None


def _strip_tags(fragment: str) -> str:
    return html_lib.unescape(_TAG_STRIP_RE.sub(" ", fragment or "")).strip()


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


def _request_text(
    url: str,
    *,
    params: Optional[dict] = None,
    headers: Optional[dict] = None,
    proxies=None,
    site_name: str,
    host: str,
    timeout: int = REQUEST_TIMEOUT,
    session: Optional[requests.Session] = None,
    allow_404: bool = False,
) -> Tuple[int, str]:
    _throttle(host)
    client = session or requests
    req_headers = {"User-Agent": USER_AGENT, "Accept-Language": "en-US,en;q=0.9"}
    if headers:
        req_headers.update(headers)
    try:
        resp = client.get(
            url,
            params=params,
            headers=req_headers,
            timeout=timeout,
            proxies=proxies or None,
        )
    except Exception as exc:
        raise ValueError(_friendly_source_error(site_name, exc)) from exc

    if allow_404 and resp.status_code == 404:
        return 404, ""
    _check_blocked_response(resp, site_name)
    if resp.status_code >= 400:
        raise ValueError(f"{site_name} 返回 HTTP {resp.status_code}")
    return resp.status_code, resp.text or ""


def _proxy_key(proxies) -> str:
    if not proxies:
        return ""
    return str(proxies.get("https") or proxies.get("http") or "")


def _hex_to_base36(hex_str: str) -> str:
    """将 Eporner 详情页 32 位十六进制 hash 按 4×8 位分段转为 base36。"""
    clean = (hex_str or "").strip().lower()
    if len(clean) != 32:
        raise ValueError("Eporner hash 长度异常")
    chars = "0123456789abcdefghijklmnopqrstuvwxyz"
    parts: List[str] = []
    for i in range(0, 32, 8):
        n = int(clean[i : i + 8], 16)
        if n == 0:
            parts.append("0")
            continue
        buf = ""
        while n:
            n, rem = divmod(n, 36)
            buf = chars[rem] + buf
        parts.append(buf)
    return "".join(parts)


# ── RedGIFs（api.redgifs.com） ──

def _get_redgifs_auth(proxies, *, force_refresh: bool = False, timeout: int = REQUEST_TIMEOUT) -> Tuple[str, requests.Session]:
    pkey = _proxy_key(proxies)
    now = time.monotonic()
    with _token_lock:
        entry = _redgifs_token_cache.get(pkey)
        if not force_refresh and entry and entry[0] > now:
            return entry[1], entry[2]

    _throttle("api.redgifs.com", 0.5)
    session = requests.Session()
    try:
        resp = session.get(
            f"{REDGIFS_API_ORIGIN}/v2/auth/temporary",
            headers={"User-Agent": USER_AGENT, "Accept": "application/json"},
            timeout=timeout,
            proxies=proxies or None,
        )
    except Exception as exc:
        raise ValueError(_friendly_source_error("RedGIFs", exc)) from exc

    _check_blocked_response(resp, "RedGIFs")
    if resp.status_code >= 400:
        raise ValueError(f"RedGIFs 鉴权失败：HTTP {resp.status_code}")
    try:
        data = resp.json()
    except ValueError as exc:
        raise ValueError("RedGIFs 鉴权响应非 JSON") from exc
    token = str((data or {}).get("token") or "").strip()
    if not token:
        raise ValueError("RedGIFs 未返回临时访问令牌")

    with _token_lock:
        _redgifs_token_cache[pkey] = (time.monotonic() + REDGIFS_TOKEN_TTL_SECONDS, token, session)
    return token, session


def _redgifs_get_json(
    path: str,
    proxies,
    *,
    params: Optional[dict] = None,
    timeout: int = REQUEST_TIMEOUT,
    allow_gone: bool = False,
    min_interval: float = MIN_REQUEST_INTERVAL_SECONDS,
) -> Optional[dict]:
    url = f"{REDGIFS_API_ORIGIN}{path}"
    last_401 = False
    for attempt in range(2):
        token, session = _get_redgifs_auth(proxies, force_refresh=(attempt == 1), timeout=timeout)
        _throttle("api.redgifs.com", min_interval)
        try:
            resp = session.get(
                url,
                params=params,
                headers={
                    "User-Agent": USER_AGENT,
                    "Accept": "application/json",
                    "Authorization": f"Bearer {token}",
                },
                timeout=timeout,
                proxies=proxies or None,
            )
        except Exception as exc:
            raise ValueError(_friendly_source_error("RedGIFs", exc)) from exc

        if resp.status_code == 401 and attempt == 0:
            last_401 = True
            continue
        if allow_gone and resp.status_code in (404, 410):
            return None
        _check_blocked_response(resp, "RedGIFs")
        if resp.status_code >= 400:
            raise ValueError(f"RedGIFs 返回 HTTP {resp.status_code}")
        try:
            payload = resp.json()
        except ValueError as exc:
            raise ValueError("RedGIFs 返回非 JSON 内容") from exc
        if not isinstance(payload, dict):
            raise ValueError("RedGIFs 响应结构异常")
        return payload

    if last_401:
        raise ValueError("RedGIFs 临时令牌失效（401），已停止重试")
    return None


def _extract_redgifs_x_url(user_obj: Optional[dict]) -> str:
    if not isinstance(user_obj, dict):
        return ""
    for key, val in user_obj.items():
        if not key.startswith("socialUrl") or not val:
            continue
        safe = _safe_http_url(val)
        if not safe:
            continue
        host = urlparse(safe).netloc.lower()
        if host in _ALLOWED_X_HOSTS:
            return safe
    return ""


def parse_redgifs_item(raw: object, users_map: Optional[Dict[str, dict]] = None, *, source: str = "redgifs") -> Optional[dict]:
    """把 RedGIFs gif 对象规整为项目统一条目格式。"""
    if not isinstance(raw, dict):
        return None
    raw_id = str(raw.get("id") or "").strip().lower()
    if not _REDGIFS_ID_RE.match(raw_id):
        return None
    urls = raw.get("urls") if isinstance(raw.get("urls"), dict) else {}
    video_url = (
        _is_allowed_domain(urls.get("hd"), _REDGIFS_ALLOWED_DOMAINS)
        or _is_allowed_domain(urls.get("sd"), _REDGIFS_ALLOWED_DOMAINS)
        or _is_allowed_domain(urls.get("silent"), _REDGIFS_ALLOWED_DOMAINS)
    )
    if not video_url:
        return None

    thumb_url = (
        _is_allowed_domain(urls.get("poster"), _REDGIFS_ALLOWED_DOMAINS)
        or _is_allowed_domain(urls.get("thumbnail"), _REDGIFS_ALLOWED_DOMAINS)
    )

    username = str(raw.get("userName") or "").strip()
    user_obj = (users_map or {}).get(username.lower()) if username else None
    x_profile = _extract_redgifs_x_url(user_obj)
    author_url = x_profile or (f"{REDGIFS_WEB_ORIGIN}/users/{username}" if username else "")

    desc = " ".join(str(raw.get("description") or "").split()).strip()
    tags = [str(t).strip() for t in (raw.get("tags") or []) if str(t).strip()]
    title = desc or (" · ".join(tags[:4]) if tags else (f"@{username}" if username else raw_id))

    return {
        "id": raw_id,
        "url": video_url,
        "preview_url": video_url,
        "thumbnail": thumb_url,
        "title": title[:200],
        "pv": _safe_int(raw.get("views")),
        "favorite": _safe_int(raw.get("likes")),
        "duration": _normalize_duration_sec(raw.get("duration")),
        "posted_at": _ts_to_iso(raw.get("createDate")),
        "comment_count": None,
        "tweet_url": f"{REDGIFS_WEB_ORIGIN}/watch/{raw_id}",
        "tweet_account": username,
        "author_url": author_url,
        "url_cd": "",
        "source": source,
        "source_clip_id": raw_id,
        "likes_estimated": False,
    }


def parse_redgifs_payload(payload: dict) -> Tuple[List[dict], bool]:
    users_map: Dict[str, dict] = {}
    for u in payload.get("users") or []:
        if isinstance(u, dict):
            uname = str(u.get("username") or u.get("name") or "").strip().lower()
            if uname:
                users_map[uname] = u
    items: List[dict] = []
    seen = set()
    for raw in payload.get("gifs") or []:
        item = parse_redgifs_item(raw, users_map=users_map)
        if item is not None and item["id"] not in seen:
            seen.add(item["id"])
            items.append(item)
    cur_page = _safe_int(payload.get("page"))
    total_pages = _safe_int(payload.get("pages"))
    if cur_page is not None and total_pages is not None:
        has_next = cur_page < total_pages and len(items) > 0
    else:
        has_next = len(items) > 0
    return items, has_next


def fetch_redgifs_media(
    proxies,
    ranking_range: str = "daily",
    page: int = 1,
    per_page: int = 30,
    sort: str = "",
) -> Tuple[List[dict], bool]:
    safe_page = max(1, int(page))
    safe_count = max(1, min(100, int(per_page or 30)))
    rng = str(ranking_range or "daily").strip()
    safe_sort = str(sort or "").strip()

    cache_key = ("redgifs", rng, safe_page, safe_count, safe_sort)
    cached = _cache_get(cache_key)
    if cached is not None:
        return cached

    if rng == "daily":
        path = "/v2/feeds/trending/popular"
        params = {"page": safe_page, "count": safe_count}
    elif rng == "treasure":
        path = "/v2/feeds/trending/established"
        params = {"page": safe_page, "count": safe_count}
    else:
        order_map = {
            "weekly": "top7",
            "monthly": "top28",
            "all": "top",
            "newest": "latest",
        }
        order = order_map.get(rng, "top7")
        if safe_sort == "newest":
            order = "latest"
        path = "/v2/gifs/search"
        params = {"order": order, "page": safe_page, "count": safe_count}

    payload = _redgifs_get_json(path, proxies, params=params)
    items, has_next = parse_redgifs_payload(payload or {})
    _cache_set(cache_key, items, has_next)
    return items, has_next


def fetch_redgifs_gif(proxies, gif_id: str) -> Optional[dict]:
    """按 RedGIFs ID 获取单条 gif（404/410 已删返回 None，带 15 分钟缓存）。"""
    clean_id = str(gif_id or "").strip().lower()
    if not _REDGIFS_ID_RE.match(clean_id):
        return None
    now = time.monotonic()
    with _cache_lock:
        entry = _redgifs_gif_cache.get(clean_id)
        if entry and entry[0] > now:
            _redgifs_gif_cache.move_to_end(clean_id)
            return dict(entry[1]) if entry[1] is not None else None

    payload = _redgifs_get_json(
        f"/v2/gifs/{clean_id}",
        proxies,
        allow_gone=True,
        min_interval=0.18,
    )
    gif = payload.get("gif") if isinstance(payload, dict) else None
    user_obj = payload.get("user") if isinstance(payload, dict) else None
    users_map = {}
    if isinstance(user_obj, dict):
        uname = str(user_obj.get("username") or user_obj.get("name") or "").strip().lower()
        if uname:
            users_map[uname] = user_obj
    parsed = parse_redgifs_item(gif, users_map=users_map) if isinstance(gif, dict) else None

    with _cache_lock:
        _redgifs_gif_cache[clean_id] = (time.monotonic() + CACHE_TTL_SECONDS, dict(parsed) if parsed else None)
        _redgifs_gif_cache.move_to_end(clean_id)
        while len(_redgifs_gif_cache) > 512:
            _redgifs_gif_cache.popitem(last=False)
    return parsed


# ── XXXTik（xxxtik.com -> RedGIFs 二阶段解析） ──

def _extract_redgifs_id_from_xxxtik(raw: dict) -> str:
    m = _REDGIFS_WATCH_RE.search(str(raw.get("source") or ""))
    if m:
        return m.group(1).lower()
    return ""


def fetch_xxxtik_media(
    proxies,
    ranking_range: str = "monthly",
    page: int = 1,
    per_page: int = 30,
) -> Tuple[List[dict], bool]:
    safe_page = max(1, int(page))
    safe_limit = max(1, min(50, int(per_page or 30)))
    rng = str(ranking_range or "monthly").strip()
    path = _XXXTIK_RANGE_PATHS.get(rng, "/post/top/month")

    cache_key = ("xxxtik", rng, safe_page, safe_limit)
    cached = _cache_get(cache_key)
    if cached is not None:
        return cached

    params: Dict[str, object] = {"limit": safe_limit}
    if safe_page > 1:
        prev_cursor = _cursor_get(("xxxtik", rng, safe_limit, safe_page - 1))
        if prev_cursor is None:
            return [], False
        params["cursor"] = prev_cursor

    _status, body = _request_text(
        f"{XXXTIK_API_ORIGIN}{path}",
        params=params,
        headers={"Accept": "application/json", "Referer": f"{XXXTIK_WEB_ORIGIN}/"},
        proxies=proxies,
        site_name="XXXTik",
        host="xxxtik-api-iw98m.ondigitalocean.app",
    )
    try:
        raw_items = json.loads(body)
    except ValueError as exc:
        raise ValueError(f"XXXTik 返回非 JSON 内容：{body[:160]}") from exc
    if not isinstance(raw_items, list):
        raise ValueError("XXXTik 响应结构异常")

    if not raw_items:
        _cache_set(cache_key, [], False)
        return [], False

    last_numeric_id = raw_items[-1].get("id") if isinstance(raw_items[-1], dict) else None
    if last_numeric_id is not None:
        _cursor_set(("xxxtik", rng, safe_limit, safe_page), last_numeric_id)
    has_next = len(raw_items) >= safe_limit and last_numeric_id is not None

    # 阶段 1：收集 RedGIFs ID
    entries: List[Tuple[dict, str]] = []
    rg_ids: List[str] = []
    seen_rg = set()
    for raw in raw_items:
        if not isinstance(raw, dict):
            continue
        rg_id = _extract_redgifs_id_from_xxxtik(raw)
        if not rg_id:
            continue
        entries.append((raw, rg_id))
        if rg_id not in seen_rg:
            seen_rg.add(rg_id)
            rg_ids.append(rg_id)

    # 先预热 RedGIFs Token，避免并发线程同时争抢鉴权接口
    resolved_map: Dict[str, Optional[dict]] = {}
    first_fatal: Optional[Exception] = None
    if rg_ids:
        try:
            _get_redgifs_auth(proxies)
        except Exception as exc:
            raise ValueError(f"XXXTik 依赖 RedGIFs 解析媒体失败：{exc}") from exc

        workers = min(MAX_STAGE2_WORKERS, len(rg_ids))
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futs = {pool.submit(fetch_redgifs_gif, proxies, gid): gid for gid in rg_ids}
            for fut in as_completed(futs):
                gid = futs[fut]
                try:
                    resolved_map[gid] = fut.result()
                except Exception as exc:
                    resolved_map[gid] = None
                    if first_fatal is None:
                        first_fatal = exc

    items: List[dict] = []
    seen_ids = set()
    for raw, rg_id in entries:
        if rg_id in seen_ids:
            continue
        rg_item = resolved_map.get(rg_id)
        if not rg_item:
            continue
        seen_ids.add(rg_id)

        desc = " ".join(str(raw.get("description") or "").split()).strip()
        uuid_str = str(raw.get("uuid") or "").strip()
        detail_url = (
            f"{XXXTIK_WEB_ORIGIN}/feed/{uuid_str}"
            if _UUID_RE.match(uuid_str)
            else rg_item["tweet_url"]
        )
        author_obj = raw.get("author") if isinstance(raw.get("author"), dict) else {}
        creator = str(author_obj.get("name") or "").strip() or rg_item["tweet_account"]
        fav = rg_item["favorite"]
        if fav is None:
            fav = _safe_int(raw.get("likes"))
        items.append({
            **rg_item,
            "id": rg_id,  # 跨站与 RedGIFs 自动去重
            "title": (desc or rg_item["title"])[:200],
            "favorite": fav,
            "posted_at": rg_item["posted_at"] or str(raw.get("createdAt") or "").strip(),
            "tweet_url": detail_url,
            "tweet_account": creator,
            "source": "xxxtik",
            "source_clip_id": rg_id,
        })

    if not items and first_fatal is not None:
        raise ValueError(f"XXXTik 二阶段解析 RedGIFs 失败：{first_fatal}")

    _cache_set(cache_key, items, has_next)
    return items, has_next


# ── Eporner（www.eporner.com） ──

def parse_eporner_cards(html_text: str) -> List[dict]:
    """解析 Eporner 列表页 div.mb[data-id] 卡片。"""
    if not html_text:
        return []
    blocks = re.split(r'(?=<div\s+class="mb"[^>]*\bdata-id="\d+")', html_text)
    items: List[dict] = []
    seen = set()
    for block in blocks[1:]:
        m_href = _EPORNER_VIDEO_HREF_RE.search(block)
        if not m_href:
            continue
        vid = m_href.group(2)
        if vid in seen or not _CLIP_ID_SAFE_RE.match(vid):
            continue
        seen.add(vid)
        detail_url = urljoin(EPORNER_ORIGIN, m_href.group(1))

        m_img = re.search(r'<img[^>]+(?:data-src|src)="([^"]+)"', block)
        thumb = _is_allowed_domain(m_img.group(1), _EPORNER_ALLOWED_DOMAINS) if m_img else ""

        m_tit = re.search(r'<p\s+class="mbtit"[^>]*>.*?<a[^>]*>(.*?)</a>', block, re.S)
        title = _strip_tags(m_tit.group(1)) if m_tit else vid

        m_dur = re.search(r'<span\s+class="mbtim"[^>]*>(.*?)</span>', block, re.S)
        duration = parse_duration_text(_strip_tags(m_dur.group(1))) if m_dur else None

        m_views = re.search(r'<span\s+class="mbvie"[^>]*>(.*?)</span>', block, re.S)
        pv = parse_compact_count(_strip_tags(m_views.group(1))) if m_views else None

        m_up = re.search(r'<span\s+class="mb-uploader"[^>]*>.*?<a[^>]+href="([^"]+)"[^>]*>(.*?)</a>', block, re.S)
        uploader = _strip_tags(m_up.group(2)) if m_up else ""
        author_url = _is_allowed_domain(urljoin(EPORNER_ORIGIN, m_up.group(1)), _EPORNER_ALLOWED_DOMAINS) if m_up else ""

        items.append({
            "id": f"eporner_{vid}",
            "url": detail_url,
            "preview_url": f"/api/waterfall/play/eporner/{vid}.mp4",
            "thumbnail": thumb,
            "title": title[:200] or vid,
            "pv": pv,
            "favorite": None,
            "duration": duration,
            "posted_at": "",
            "comment_count": None,
            "tweet_url": detail_url,
            "tweet_account": uploader,
            "author_url": author_url,
            "url_cd": "",
            "source": "eporner",
            "source_clip_id": vid,
            "likes_estimated": False,
        })
    return items


def fetch_eporner_media(
    proxies,
    ranking_range: str = "all",
    page: int = 1,
) -> Tuple[List[dict], bool]:
    safe_page = max(1, int(page))
    rng = str(ranking_range or "all").strip()
    base_path = _EPORNER_RANGE_PATHS.get(rng, "/most-viewed/")
    url = f"{EPORNER_ORIGIN}{base_path}" if safe_page == 1 else f"{EPORNER_ORIGIN}{base_path}{safe_page}/"

    cache_key = ("eporner", rng, safe_page)
    cached = _cache_get(cache_key)
    if cached is not None:
        return cached

    _status, body = _request_text(
        url,
        headers={"Accept": "text/html,application/xhtml+xml,*/*;q=0.8", "Referer": f"{EPORNER_ORIGIN}/"},
        proxies=proxies,
        site_name="Eporner",
        host="www.eporner.com",
    )
    items = parse_eporner_cards(body)
    has_next = len(items) >= 15
    _cache_set(cache_key, items, has_next)
    return items, has_next


def resolve_eporner_mp4(proxies, vid: str) -> str:
    clean_vid = str(vid or "").strip()
    if not _CLIP_ID_SAFE_RE.match(clean_vid):
        raise ValueError("无效的 Eporner 视频标识")
    detail_url = f"{EPORNER_ORIGIN}/video-{clean_vid}/"
    _status, body = _request_text(
        detail_url,
        headers={"Accept": "text/html,application/xhtml+xml,*/*;q=0.8", "Referer": f"{EPORNER_ORIGIN}/"},
        proxies=proxies,
        site_name="Eporner",
        host="www.eporner.com",
        timeout=PROBE_TIMEOUT,
    )
    m_hash = _EPORNER_HASH_RE.search(body)
    if not m_hash:
        raise ValueError("Eporner 详情页未找到播放 hash")
    m_vid = _EPORNER_VID_RE.search(body)
    xhr_vid = m_vid.group(1) if m_vid else clean_vid
    b36_hash = _hex_to_base36(m_hash.group(1))

    _s2, xhr_body = _request_text(
        f"{EPORNER_ORIGIN}/xhr/video/{xhr_vid}",
        params={
            "hash": b36_hash,
            "device": "generic",
            "domain": "www.eporner.com",
            "fallback": "false",
            "embed": "false",
            "supportedFormats": "mp4",
        },
        headers={"Accept": "application/json", "Referer": detail_url},
        proxies=proxies,
        site_name="Eporner",
        host="www.eporner.com",
        timeout=PROBE_TIMEOUT,
    )
    try:
        data = json.loads(xhr_body)
    except ValueError as exc:
        raise ValueError("Eporner 播放接口返回非 JSON 内容") from exc
    mp4s = ((data or {}).get("sources") or {}).get("mp4") or {}
    if not isinstance(mp4s, dict) or not mp4s:
        raise ValueError("Eporner 未返回可用 MP4 直链")

    ranked: List[Tuple[int, str]] = []
    for key, info in mp4s.items():
        if not isinstance(info, dict):
            continue
        src = _is_allowed_domain(info.get("src"), _EPORNER_ALLOWED_DOMAINS)
        if not src:
            continue
        label = f"{info.get('labelShort') or ''} {key}".lower()
        score = len(_EPORNER_QUALITY_RANK)
        for idx, q in enumerate(_EPORNER_QUALITY_RANK):
            if q in label:
                score = idx
                break
        ranked.append((score, src))
    if not ranked:
        raise ValueError("Eporner 未返回受信任域名的 MP4 直链")
    ranked.sort(key=lambda pair: pair[0])
    return ranked[0][1]


# ── XVideos（www.xvideos.com） ──

def parse_xvideos_cards(html_text: str) -> List[dict]:
    """解析 XVideos 列表页 thumb-block 卡片（兼容 data-id/data-eid 与 data-video JSON）。"""
    if not html_text:
        return []
    blocks = re.split(r'(?=<div[^>]*class="[^"]*\bthumb-block\b[^"]*")', html_text)
    items: List[dict] = []
    seen = set()
    for block in blocks[1:]:
        head_tag_end = block.find(">")
        if head_tag_end < 0:
            continue
        head_tag = block[:head_tag_end]
        eid = ""
        m_eid = re.search(r'\bdata-eid="([A-Za-z0-9]{4,32})"', head_tag)
        if m_eid:
            eid = m_eid.group(1)
        m_dv = re.search(r"\bdata-video='([^']+)'", head_tag)
        dv_json: dict = {}
        if m_dv:
            try:
                parsed = json.loads(html_lib.unescape(m_dv.group(1)))
                if isinstance(parsed, dict):
                    dv_json = parsed
                    if not eid:
                        cand = str(parsed.get("eid") or parsed.get("id") or "").strip()
                        if _CLIP_ID_SAFE_RE.match(cand):
                            eid = cand
            except ValueError:
                pass
        if not eid or eid in seen:
            continue

        m_href = re.search(r'href="(/video\.?[A-Za-z0-9]+/[^"]*)"', block)
        if not m_href:
            continue
        seen.add(eid)
        detail_url = urljoin(XVIDEOS_ORIGIN, m_href.group(1))

        m_img = re.search(r'\bdata-src="([^"]+)"', block)
        thumb = _is_allowed_domain(m_img.group(1), _XVIDEOS_MEDIA_DOMAINS) if m_img else ""
        if not thumb:
            thumb = _is_allowed_domain(dv_json.get("sfwThumbUrl"), _XVIDEOS_MEDIA_DOMAINS)

        m_title = re.search(r'<p\s+class="title"[^>]*>.*?<a[^>]+title="([^"]+)"', block, re.S)
        if not m_title:
            m_title = re.search(r'<p\s+class="title"[^>]*>.*?<a[^>]*>(.*?)</a>', block, re.S)
        title = _strip_tags(m_title.group(1)) if m_title else eid

        m_dur = re.search(r'<span\s+class="duration"[^>]*>(.*?)</span>', block, re.S)
        duration = parse_duration_text(_strip_tags(m_dur.group(1))) if m_dur else None

        m_meta = re.search(r'<p\s+class="metadata"[^>]*>(.*?)</p>', block, re.S)
        pv = None
        uploader = ""
        author_url = ""
        if m_meta:
            meta_html = m_meta.group(1)
            m_views = re.search(r'([\d.,]+\s*[kKmMbB]?)\s*<span[^>]*>\s*Views\s*</span>', meta_html, re.I)
            if m_views:
                pv = parse_compact_count(m_views.group(1))
            m_up = re.search(r'<a[^>]+href="([^"]+)"[^>]*>\s*<span\s+class="name"[^>]*>(.*?)</span>', meta_html, re.S)
            if m_up:
                uploader = _strip_tags(m_up.group(2))
                author_url = _is_allowed_domain(urljoin(XVIDEOS_ORIGIN, m_up.group(1)), ("xvideos.com",))

        items.append({
            "id": f"xvideos_{eid}",
            "url": detail_url,
            "preview_url": f"/api/waterfall/play/xvideos/{eid}.mp4",
            "thumbnail": thumb,
            "title": title[:200] or eid,
            "pv": pv,
            "favorite": None,
            "duration": duration,
            "posted_at": "",
            "comment_count": None,
            "tweet_url": detail_url,
            "tweet_account": uploader,
            "author_url": author_url,
            "url_cd": "",
            "source": "xvideos",
            "source_clip_id": eid,
            "likes_estimated": False,
        })
    return items


def fetch_xvideos_media(
    proxies,
    ranking_range: str = "newest",
    page: int = 1,
) -> Tuple[List[dict], bool]:
    safe_page = max(1, int(page))
    rng = str(ranking_range or "newest").strip()
    cache_key = ("xvideos", rng, safe_page)
    cached = _cache_get(cache_key)
    if cached is not None:
        return cached

    if rng == "monthly":
        now = datetime.now(timezone.utc)
        ym = now.strftime("%Y-%m")
        url = f"{XVIDEOS_ORIGIN}/best/{ym}/{safe_page - 1}"
        status, body = _request_text(
            url,
            headers={"Accept": "text/html,application/xhtml+xml,*/*;q=0.8", "Referer": f"{XVIDEOS_ORIGIN}/"},
            proxies=proxies,
            site_name="XVideos",
            host="www.xvideos.com",
            allow_404=True,
        )
        items = parse_xvideos_cards(body) if status == 200 else []
        if not items and safe_page == 1:
            prev_year = now.year - 1 if now.month == 1 else now.year
            prev_month = 12 if now.month == 1 else now.month - 1
            prev_ym = f"{prev_year:04d}-{prev_month:02d}"
            _s2, body2 = _request_text(
                f"{XVIDEOS_ORIGIN}/best/{prev_ym}/0",
                headers={"Accept": "text/html,application/xhtml+xml,*/*;q=0.8", "Referer": f"{XVIDEOS_ORIGIN}/"},
                proxies=proxies,
                site_name="XVideos",
                host="www.xvideos.com",
            )
            items = parse_xvideos_cards(body2)
    else:
        url = f"{XVIDEOS_ORIGIN}/" if safe_page == 1 else f"{XVIDEOS_ORIGIN}/new/{safe_page - 1}"
        _status, body = _request_text(
            url,
            headers={"Accept": "text/html,application/xhtml+xml,*/*;q=0.8", "Referer": f"{XVIDEOS_ORIGIN}/"},
            proxies=proxies,
            site_name="XVideos",
            host="www.xvideos.com",
        )
        items = parse_xvideos_cards(body)

    has_next = len(items) >= 15
    _cache_set(cache_key, items, has_next)
    return items, has_next


def _extract_html5_mp4(html_text: str, allowed_domains: Tuple[str, ...], site_name: str) -> str:
    for pattern in (_HTML5_HIGH_RE, _HTML5_LOW_RE):
        m = pattern.search(html_text or "")
        if m:
            url = _is_allowed_domain(m.group(1), allowed_domains)
            if url:
                return url
    raise ValueError(f"{site_name} 详情页未提供可直接播放的 MP4 直链")


def resolve_xvideos_mp4(proxies, eid: str) -> str:
    clean = str(eid or "").strip()
    if not _CLIP_ID_SAFE_RE.match(clean):
        raise ValueError("无效的 XVideos 视频标识")
    _status, body = _request_text(
        f"{XVIDEOS_ORIGIN}/video.{clean}/_",
        headers={"Accept": "text/html,application/xhtml+xml,*/*;q=0.8", "Referer": f"{XVIDEOS_ORIGIN}/"},
        proxies=proxies,
        site_name="XVideos",
        host="www.xvideos.com",
        timeout=PROBE_TIMEOUT,
    )
    return _extract_html5_mp4(body, _XVIDEOS_MEDIA_DOMAINS, "XVideos")


# ── XNXX（www.xnxx.com） ──

def parse_xnxx_cards(html_text: str) -> List[dict]:
    """解析 XNXX /hits 列表页 thumb-block 卡片。"""
    if not html_text:
        return []
    blocks = re.split(r'(?=<div[^>]*class="[^"]*\bthumb-block\b[^"]*")', html_text)
    items: List[dict] = []
    seen = set()
    for block in blocks[1:]:
        head_end = block.find(">")
        if head_end < 0:
            continue
        head_tag = block[:head_end]
        dv_json: dict = {}
        eid = ""
        m_dv = re.search(r"\bdata-video='([^']+)'", head_tag)
        if m_dv:
            try:
                parsed = json.loads(html_lib.unescape(m_dv.group(1)))
                if isinstance(parsed, dict):
                    dv_json = parsed
                    cand = str(parsed.get("id") or "").strip()
                    if _CLIP_ID_SAFE_RE.match(cand):
                        eid = cand
            except ValueError:
                pass
        if not eid:
            m_eid = re.search(r'\bdata-eid="([A-Za-z0-9]{4,32})"', head_tag)
            if m_eid:
                eid = m_eid.group(1)
        if not eid or eid in seen:
            continue

        m_href = re.search(r'href="(/video-[A-Za-z0-9]+/[^"]*)"', block)
        if not m_href:
            continue
        seen.add(eid)
        detail_url = urljoin(XNXX_ORIGIN, m_href.group(1))

        m_img = re.search(r'\bdata-src="([^"]+)"', block)
        thumb = _is_allowed_domain(m_img.group(1), _XNXX_MEDIA_DOMAINS) if m_img else ""
        if not thumb:
            thumb = _is_allowed_domain(dv_json.get("sfwThumbUrl"), _XNXX_MEDIA_DOMAINS)

        m_title = re.search(r'<a\s+class="title"[^>]+title="([^"]+)"', block)
        if not m_title:
            m_title = re.search(r'<a\s+class="title"[^>]*>(.*?)</a>', block, re.S)
        title = _strip_tags(m_title.group(1)) if m_title else eid

        m_up = re.search(r'<div\s+class="uploader"[^>]*>.*?<a[^>]+href="([^"]+)"[^>]*>(.*?)</a>', block, re.S)
        uploader = _strip_tags(m_up.group(2)) if m_up else ""
        author_url = _is_allowed_domain(urljoin(XNXX_ORIGIN, m_up.group(1)), ("xnxx.com",)) if m_up else ""

        m_left = re.search(r'<span\s+class="left"[^>]*>(.*?)</span>', block, re.S)
        duration = parse_duration_text(_strip_tags(m_left.group(1))) if m_left else None

        m_right = re.search(r'<span\s+class="right"[^>]*>(.*?)(?:<span\s+class="icon-f|</span>)', block, re.S)
        pv = parse_compact_count(_strip_tags(m_right.group(1))) if m_right else None

        items.append({
            "id": f"xnxx_{eid}",
            "url": detail_url,
            "preview_url": f"/api/waterfall/play/xnxx/{eid}.mp4",
            "thumbnail": thumb,
            "title": title[:200] or eid,
            "pv": pv,
            "favorite": None,
            "duration": duration,
            "posted_at": "",
            "comment_count": None,
            "tweet_url": detail_url,
            "tweet_account": uploader,
            "author_url": author_url,
            "url_cd": "",
            "source": "xnxx",
            "source_clip_id": eid,
            "likes_estimated": False,
        })
    return items


def fetch_xnxx_media(
    proxies,
    ranking_range: str = "all",
    page: int = 1,
) -> Tuple[List[dict], bool]:
    safe_page = max(1, int(page))
    cache_key = ("xnxx", "hits", safe_page)
    cached = _cache_get(cache_key)
    if cached is not None:
        return cached

    url = f"{XNXX_ORIGIN}/hits" if safe_page == 1 else f"{XNXX_ORIGIN}/hits/{safe_page - 1}"
    _status, body = _request_text(
        url,
        headers={"Accept": "text/html,application/xhtml+xml,*/*;q=0.8", "Referer": f"{XNXX_ORIGIN}/"},
        proxies=proxies,
        site_name="XNXX",
        host="www.xnxx.com",
    )
    items = parse_xnxx_cards(body)
    has_next = len(items) >= 15
    _cache_set(cache_key, items, has_next)
    return items, has_next


def resolve_xnxx_mp4(proxies, eid: str) -> str:
    clean = str(eid or "").strip()
    if not _CLIP_ID_SAFE_RE.match(clean):
        raise ValueError("无效的 XNXX 视频标识")
    _status, body = _request_text(
        f"{XNXX_ORIGIN}/video-{clean}/_",
        headers={"Accept": "text/html,application/xhtml+xml,*/*;q=0.8", "Referer": f"{XNXX_ORIGIN}/"},
        proxies=proxies,
        site_name="XNXX",
        host="www.xnxx.com",
        timeout=PROBE_TIMEOUT,
    )
    return _extract_html5_mp4(body, _XNXX_MEDIA_DOMAINS, "XNXX")


# ── 统一调度、按需解析与连通性探测 ──

def fetch_extra_media(
    proxies,
    source: str,
    ranking_range: str = "daily",
    page: int = 1,
    per_page: int = 30,
    sort: str = "",
) -> Tuple[List[dict], bool]:
    src = str(source or "").strip().lower()
    if src == "redgifs":
        return fetch_redgifs_media(proxies, ranking_range=ranking_range, page=page, per_page=per_page, sort=sort)
    if src == "xxxtik":
        return fetch_xxxtik_media(proxies, ranking_range=ranking_range, page=page, per_page=per_page)
    if src == "eporner":
        return fetch_eporner_media(proxies, ranking_range=ranking_range, page=page)
    if src == "xvideos":
        return fetch_xvideos_media(proxies, ranking_range=ranking_range, page=page)
    if src == "xnxx":
        return fetch_xnxx_media(proxies, ranking_range=ranking_range, page=page)
    raise ValueError(f"未知扩展数据源：{src}")


def resolve_direct_media_url(
    proxies,
    source: str,
    clip_id: str,
    *,
    force_refresh: bool = False,
) -> str:
    """为延迟解析源（eporner / xvideos / xnxx）现解析直链 MP4（短缓存 5 分钟，不落盘）。"""
    src = str(source or "").strip().lower()
    cid = str(clip_id or "").strip()
    if src not in LAZY_RESOLVE_SOURCES:
        raise ValueError(f"数据源 {src} 不支持延迟解析直链")
    if not _CLIP_ID_SAFE_RE.match(cid):
        raise ValueError("非法的视频标识")

    key = (src, cid)
    now = time.monotonic()
    if not force_refresh:
        with _cache_lock:
            entry = _play_url_cache.get(key)
            if entry and entry[0] > now:
                _play_url_cache.move_to_end(key)
                return entry[1]

    if src == "eporner":
        mp4_url = resolve_eporner_mp4(proxies, cid)
    elif src == "xvideos":
        mp4_url = resolve_xvideos_mp4(proxies, cid)
    else:
        mp4_url = resolve_xnxx_mp4(proxies, cid)

    with _cache_lock:
        _play_url_cache[key] = (time.monotonic() + PLAY_URL_CACHE_TTL_SECONDS, mp4_url)
        _play_url_cache.move_to_end(key)
        while len(_play_url_cache) > 256:
            _play_url_cache.popitem(last=False)
    return mp4_url


def probe_extra_source(
    proxies: Optional[Dict[str, str]],
    source: str,
    timeout: int = PROBE_TIMEOUT,
) -> dict:
    src = str(source or "").strip().lower()
    started = time.monotonic()
    try:
        if src == "redgifs":
            payload = _redgifs_get_json(
                "/v2/feeds/trending/popular",
                proxies,
                params={"page": 1, "count": 1},
                timeout=timeout,
            )
            count = len((payload or {}).get("gifs") or [])
        elif src == "xxxtik":
            _s, body = _request_text(
                f"{XXXTIK_API_ORIGIN}/post/new",
                params={"limit": 1},
                headers={"Accept": "application/json", "Referer": f"{XXXTIK_WEB_ORIGIN}/"},
                proxies=proxies,
                site_name="XXXTik",
                host="xxxtik-api-iw98m.ondigitalocean.app",
                timeout=timeout,
            )
            arr = json.loads(body)
            count = len(arr) if isinstance(arr, list) else 0
        elif src == "eporner":
            _s, body = _request_text(
                f"{EPORNER_ORIGIN}/",
                proxies=proxies,
                site_name="Eporner",
                host="www.eporner.com",
                timeout=timeout,
            )
            count = len(parse_eporner_cards(body))
        elif src == "xvideos":
            _s, body = _request_text(
                f"{XVIDEOS_ORIGIN}/",
                proxies=proxies,
                site_name="XVideos",
                host="www.xvideos.com",
                timeout=timeout,
            )
            count = len(parse_xvideos_cards(body))
        elif src == "xnxx":
            _s, body = _request_text(
                f"{XNXX_ORIGIN}/hits",
                proxies=proxies,
                site_name="XNXX",
                host="www.xnxx.com",
                timeout=timeout,
            )
            count = len(parse_xnxx_cards(body))
        else:
            raise ValueError(f"未知扩展数据源：{src}")
    except Exception as exc:
        elapsed = int((time.monotonic() - started) * 1000)
        return {"ok": False, "status": None, "elapsed_ms": elapsed, "items": None, "error": str(exc)}

    elapsed = int((time.monotonic() - started) * 1000)
    return {"ok": True, "status": 200, "elapsed_ms": elapsed, "items": count, "error": None}
