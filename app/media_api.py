"""Pektino 客户端（/api/media 接口 + Next.js SSR 页面）与条目规整。

解析规则与 Android 端 MediaRepository.kt 保持一致。
"""
import json
import logging
import math
import re
import time
from typing import Dict, List, Optional, Tuple
from urllib.parse import urlsplit

import requests

from app.media_rules import PEKTINO_HOSTS, safe_http_url, pektino_video_id
from app.net import USER_AGENT, decode_body, open_url, read_limited  # noqa: F401  (USER_AGENT 供其他模块使用)
from app.source_specs import ALLOWED_CATEGORY_SLUGS, resolve_range

REQUEST_TIMEOUT = 30
# 连通性探测用的轻量超时，避免设置页的检测按钮卡顿过久
PROBE_TIMEOUT = 10
MAX_RESPONSE_BYTES = 8 * 1024 * 1024
DEFAULT_PAGE_SIZE = 30
ALLOWED_PAGE_SIZES = {10, 20, 30, 50, 100}
SERVER_SORTS = {"pv", "favorite"}

SITE_ORIGIN = "https://pektino.com"
MEDIA_API_URL = f"{SITE_ORIGIN}/api/media"
# 榜单档位 → 接口 range 参数。站点的日榜取值是 timely，
# range 缺省会被接口当作无效档位返回空列表，因此必须始终携带。
RANKING_RANGE_PARAMS = {"daily": "timely", "weekly": "weekly", "monthly": "monthly", "all": "all"}
# 接口失败时，榜单第一页改读同名网页
SSR_PATHS = {
    "daily": "/zh-CN",
    "weekly": "/zh-CN/weekly",
    "monthly": "/zh-CN/monthly",
    "all": "/zh-CN/all",
    "treasure": "/zh-CN/treasure",
    "trending": "/zh-CN/trending",
    "random": "/zh-CN/random",
}

_PAGE_PARAM_RE = re.compile(r"(?:[?&]|&amp;)page=([0-9]{1,6})")
_INITIAL_ITEMS_KEY_RE = re.compile(r'"(?:initialItems|items|movies|videos)"\s*:\s*\[')
_URL_CD_RE = re.compile(r"[A-Za-z0-9_-]{6,32}")
_HANDLE_RE = re.compile(r"[A-Za-z0-9_]{1,30}")
_X_POST_URL_RE = re.compile(r"https?://(?:x|twitter)\.com/([A-Za-z0-9_]{1,30})/status/([0-9]+)", re.IGNORECASE)
_X_PROFILE_PATH_RE = re.compile(r"/([A-Za-z0-9_]{1,30})(?:/|$)")
_TWEET_PATH_RE = re.compile(r"/(?:i/web|i|[A-Za-z0-9_]{1,15})/status/([0-9]{1,25})(?:/.*)?")
X_HOSTS = {
    "x.com", "www.x.com", "mobile.x.com",
    "twitter.com", "www.twitter.com", "mobile.twitter.com",
}
_RESERVED_X_PATHS = {
    "i", "intent", "home", "share", "search", "hashtag", "explore",
    "messages", "settings", "notifications", "compose", "login", "signup",
}
_FLIGHT_MARKER = "self.__next_f.push("
# 单个数组最长的扫描范围
_MAX_ARRAY_CHARS = 400_000


# ── 通用规整 ──

def clean_handle(raw: object) -> str:
    text = str(raw or "").strip().lstrip("@")
    if text and text.lower() not in _RESERVED_X_PATHS and _HANDLE_RE.fullmatch(text):
        return text
    return ""


def author_link(handle: str) -> str:
    return f"https://x.com/{handle}" if handle else ""


def extract_source_links(tweet_url_raw: object, tweet_account_raw: object) -> Tuple[str, str, str]:
    """规整并相互推导 (tweet_url, tweet_account, author_url)。"""
    tweet_url = safe_http_url(tweet_url_raw)
    handle = clean_handle(tweet_account_raw)
    if not handle and tweet_url:
        parsed = urlsplit(tweet_url)
        if (parsed.hostname or "") in X_HOSTS:
            match = _X_PROFILE_PATH_RE.match(parsed.path)
            if match:
                handle = clean_handle(match.group(1))
    return tweet_url, handle, author_link(handle)


def parse_x_post(raw_url: object) -> Tuple[str, str, str]:
    """只接受 X 原帖地址，其他链接一律返回空，避免把别的站点当成原帖。"""
    text = str(raw_url or "").strip()
    try:
        parsed = urlsplit(text)
        port = parsed.port
    except ValueError:
        return "", "", ""
    if (len(text) > 4096 or parsed.scheme != "https" or (parsed.hostname or "") not in X_HOSTS
            or port not in (None, 443) or parsed.username or parsed.password
            or not _TWEET_PATH_RE.fullmatch(parsed.path)):
        return "", "", ""
    match = _X_PROFILE_PATH_RE.match(parsed.path)
    handle = clean_handle(match.group(1)) if match else ""
    return text, handle, author_link(handle)


def safe_int(value: object) -> Optional[int]:
    """把数字或纯数字字符串安全转为 int；非法值返回 None。"""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    text = str(value).strip()
    return int(text) if re.fullmatch(r"[+-]?[0-9]{1,18}", text) else None


def load_json(text: str) -> object:
    """json.loads，把嵌套过深也归为 ValueError。"""
    try:
        return json.loads(text)
    except RecursionError as exc:
        raise ValueError("JSON 嵌套过深") from exc


def round_half_up(value: float) -> int:
    # 与 Kotlin roundToLong 一致；Python 的 round 是四舍六入五成双
    return math.floor(value + 0.5)


def normalize_duration(value: object) -> Optional[int]:
    """规整视频时长（秒）；若数值异常大 (> 10000) 则视作毫秒换算为秒。"""
    num = safe_int(value)
    if num is None or num <= 0:
        return None
    return max(1, round_half_up(num / 1000)) if num > 10000 else num


def _text(raw: dict, key: str) -> str:
    value = raw.get(key)
    return str(value).strip() if isinstance(value, (str, int, float)) else ""


def normalize_media_item(raw: object) -> Optional[dict]:
    """把 /api/media 或 SSR initialItems 的单个条目规整为内部统一格式。"""
    if not isinstance(raw, dict):
        return None
    video_url = next(
        (url for url in (_text(raw, key) for key in ("mp4", "url", "video_url", "src", "source"))
         if url.lower().startswith(("http://", "https://"))),
        "",
    )
    if not video_url:
        return None

    url_cd = _text(raw, "url_cd")
    video_id = pektino_video_id(_text(raw, "id"), url_cd, video_url)
    tweet_url, handle, author_url = extract_source_links(
        raw.get("tweet_url"), _text(raw, "tweet_account") or _text(raw, "author")
    )
    title = (_text(raw, "title") or _text(raw, "anime_title")
             or (f"@{handle}" if handle else "") or url_cd or video_id)

    comment_count = safe_int(raw.get("commentCount"))
    if comment_count is None and isinstance(raw.get("_count"), dict):
        comment_count = safe_int(raw["_count"].get("comments"))
    duration = safe_int(raw.get("time"))
    if duration is None:
        duration = safe_int(raw.get("duration"))

    return {
        "id": video_id,
        "url": video_url,
        "thumbnail": safe_http_url(raw.get("thumbnail")),
        "title": title,
        "pv": safe_int(raw.get("pv")),
        "favorite": safe_int(raw.get("favorite")),
        "duration": normalize_duration(duration),
        "posted_at": _text(raw, "posted_at"),
        "comment_count": comment_count,
        "tweet_url": tweet_url,
        "tweet_account": handle,
        "author_url": author_url,
        "url_cd": url_cd,
        "source": "pektino",
        "source_clip_id": None,
        "likes_estimated": False,
    }


def distinct_items(items: List[dict]) -> List[dict]:
    seen = set()
    return [it for it in items if not (it["id"] in seen or seen.add(it["id"]))]


# ── SSR 页面解析 ──

class _ArrayScanner:
    """提取括号配对完整的 JSON 数组。

    总扫描量有上限：异常页面里可能有几十万个没有闭合的数组，逐个扫到底会让耗时随长度的平方增长。
    """

    def __init__(self, text: str):
        self.text = text
        self.budget = 2 * len(text) + 500_000

    def extract(self, start: int) -> Optional[str]:
        """从 '[' 所在位置取出整个数组，不完整或扫描量用完时返回 None。"""
        text, depth, idx = self.text, 0, start
        limit = min(len(text), start + min(_MAX_ARRAY_CHARS, self.budget))
        found = None
        while idx < limit:
            ch = text[idx]
            if ch == '"':
                idx += 1
                while idx < limit and text[idx] != '"':
                    idx += 2 if text[idx] == "\\" else 1
            elif ch == "[":
                depth += 1
            elif ch == "]":
                depth -= 1
                if depth == 0:
                    found = text[start:idx + 1]
                    break
            idx += 1
        self.budget -= idx - start
        return found


def _extract_flight_payload(html: str) -> Optional[str]:
    """拼接 Next.js App Router 内嵌的 self.__next_f.push 片段；页面里没有时返回 None。"""
    chunks: List[str] = []
    scanner = _ArrayScanner(html)
    search_from = 0
    while scanner.budget > 0:
        marker = html.find(_FLIGHT_MARKER, search_from)
        if marker < 0:
            break
        idx = marker + len(_FLIGHT_MARKER)
        while idx < len(html) and html[idx].isspace():
            idx += 1
        search_from = idx
        if idx >= len(html) or html[idx] != "[":
            continue
        raw = scanner.extract(idx)
        if raw is None:
            continue
        search_from = idx + len(raw)
        try:
            payload = load_json(raw)
        except ValueError:
            continue
        if len(payload) > 1 and isinstance(payload[1], str):
            chunks.append(payload[1])
    return "\n".join(chunks) if chunks else None


def parse_ssr_media_items(html: str) -> List[dict]:
    """从 Pektino 的 SSR HTML 中提取并规整视频条目列表。"""
    text = _extract_flight_payload(html) or html
    best: List[dict] = []
    scanner = _ArrayScanner(text)
    for match in _INITIAL_ITEMS_KEY_RE.finditer(text):
        if scanner.budget <= 0:
            break
        raw = scanner.extract(match.end() - 1)
        if raw is None:
            continue
        try:
            rows = load_json(raw)
        except ValueError:
            continue
        first = rows[0] if rows else None
        if not isinstance(first, dict):
            continue
        # 识别视频条目特征：含直链 url/mp4 与 id/url_cd
        if not (("url" in first or "mp4" in first) and ("id" in first or "url_cd" in first)):
            continue
        parsed = [item for item in map(normalize_media_item, rows) if item is not None]
        if len(parsed) > len(best):
            best = parsed
    return distinct_items(best)


def parse_movie_source_links(html: str) -> Dict[str, str]:
    """从 /zh-CN/movie/<url_cd> 的 HTML/RSC 中提取原帖与作者链接。"""
    blob = f"{_extract_flight_payload(html) or ''}\n{html}"
    tweet_url = ""
    tweet_account = ""
    match = re.search(r'"tweet_url"\s*:\s*"([^"]+)"', blob)
    if match:
        tweet_url = safe_http_url(match.group(1).replace("\\/", "/").replace("\\u0026", "&"))
    match = re.search(r'"tweet_account"\s*:\s*"([^"]+)"', blob)
    if match:
        tweet_account = clean_handle(match.group(1))
    if not tweet_url:
        match = _X_POST_URL_RE.search(blob)
        if match:
            tweet_url = match.group(0)
            tweet_account = tweet_account or clean_handle(match.group(1))
    tweet_url, tweet_account, author_url = extract_source_links(tweet_url, tweet_account)
    return {"tweet_url": tweet_url, "tweet_account": tweet_account, "author_url": author_url}


# ── 请求 ──

class SourceBlocked(ValueError):
    """站点拒绝访问，需要暂停一段时间。"""


def is_restricted(response: requests.Response) -> bool:
    """限流、拒绝访问或验证页。遇到时要暂停，不能重试或换个入口绕过去。"""
    return (response.status_code in {403, 429, 451}
            or response.headers.get("cf-mitigated", "").lower() == "challenge")


def friendly_request_error(exc: Exception, site: str = "pektino.com") -> str:
    """把连接类错误翻译成带排查提示的信息，区分代理故障与目标站点超时。"""
    logging.getLogger(__name__).debug("request failed", exc_info=exc)
    if isinstance(exc, requests.exceptions.ProxyError):
        return "HTTP 代理连接失败：请确认代理地址与端口正确且部署环境可访问（Docker 容器内勿填 127.0.0.1）"
    if isinstance(exc, requests.exceptions.Timeout):
        return f"连接 {site} 超时：若当前网络无法直连，请配置可用的 HTTP 代理后重试"
    if isinstance(exc, requests.exceptions.ConnectionError):
        return f"无法连通 {site}：若当前网络无法直连，请配置可用的 HTTP 代理后重试"
    return str(exc)[:300]


def _site_policy(url: str, hop: int) -> str:
    parsed = urlsplit(url)
    if parsed.scheme != "https" or parsed.hostname not in PEKTINO_HOSTS or "@" in parsed.netloc:
        raise ValueError("Pektino 跳转到了其他站点，已停止请求")
    return url


def _get_text(url: str, *, params=None, headers=None, proxies=None, timeout=REQUEST_TIMEOUT) -> Tuple[int, str]:
    target = requests.Request("GET", url, params=params).prepare().url
    try:
        with open_url(target, policy=_site_policy, proxies=proxies, headers=headers, timeout=timeout) as resp:
            if is_restricted(resp):
                raise SourceBlocked(f"Pektino 限流或需要验证（HTTP {resp.status_code}），已暂停请求 15 分钟")
            return resp.status_code, decode_body(resp, read_limited(resp, MAX_RESPONSE_BYTES))
    except requests.RequestException as exc:
        raise ValueError(friendly_request_error(exc)) from exc


_HTML_HEADERS = {
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
}


def _api_params(page: int, per_page: int, range_param: str, category: str, sort: str) -> Dict[str, object]:
    return {"page": page, "per_page": per_page, "range": range_param, "ids": "",
            "category": category, "isFilteredOnly": "0", "sort": sort or "pv"}


def _fetch_api(proxies, range_id: str, page: int, per_page: int, category: str, sort: str) -> Tuple[List[dict], bool]:
    params = _api_params(page, per_page, RANKING_RANGE_PARAMS.get(range_id, "all"), category, sort)
    status, body = _get_text(MEDIA_API_URL, params=params, headers={"Accept": "application/json"}, proxies=proxies)
    if not 200 <= status < 300:
        raise ValueError(f"Pektino 返回 HTTP {status}")
    if not body.strip():
        raise ValueError(f"API 返回空响应（HTTP {status}），请检查接口或代理设置")
    try:
        payload = load_json(body)
    except ValueError as exc:
        raise ValueError(f"API 返回非 JSON 内容：{body.strip()[:120]}") from exc
    rows = payload.get("items") if isinstance(payload, dict) else None
    if not isinstance(rows, list):
        raise ValueError("API 返回的 items 不是数组")
    items = distinct_items([it for it in map(normalize_media_item, rows) if it is not None])
    current_page, last_page = safe_int(payload.get("currentPage")), safe_int(payload.get("lastPage"))
    if current_page is not None and last_page is not None:
        return items, current_page < last_page
    return items, len(rows) >= per_page


def _fetch_ssr(proxies, range_id: str, page: int, sort: str) -> Tuple[List[dict], bool]:
    params: Dict[str, object] = {}
    headers = dict(_HTML_HEADERS)
    if range_id == "random":
        headers["Cache-Control"] = "no-cache"
    else:
        sort = sort or ("favorite" if range_id == "treasure" else "")
        if sort:
            params["sort"] = sort
        if page > 1:
            params["page"] = page
    status, html = _get_text(f"{SITE_ORIGIN}{SSR_PATHS[range_id]}", params=params, headers=headers, proxies=proxies)
    if not 200 <= status < 300:
        raise ValueError(f"Pektino 返回 HTTP {status}")
    if not html.strip():
        raise ValueError(f"页面返回空响应（HTTP {status}），请检查网络或代理设置")
    items = parse_ssr_media_items(html)
    if range_id == "random":
        return items, bool(items)
    pages = [int(n) for n in _PAGE_PARAM_RE.findall(html)]
    return items, page < max(pages) if pages else len(items) >= 20


def fetch_pektino_media(
    proxies,
    ranking_range: str = "daily",
    page: int = 1,
    per_page: int = DEFAULT_PAGE_SIZE,
    category: str = "",
    sort: str = "",
) -> Tuple[List[dict], bool]:
    """榜单和分类走 JSON 接口，发现页走 SSR 页面，返回 (items, has_next)。"""
    safe_page = max(1, int(page))
    size = int(per_page)
    size = size if size in ALLOWED_PAGE_SIZES else DEFAULT_PAGE_SIZE
    range_id = resolve_range("pektino", ranking_range)
    safe_cat = category if category in ALLOWED_CATEGORY_SLUGS else ""
    safe_sort = sort if sort in SERVER_SORTS else ""
    is_ranking = range_id in RANKING_RANGE_PARAMS

    if not is_ranking and not safe_cat:
        return _fetch_ssr(proxies, range_id, safe_page, safe_sort)
    try:
        return _fetch_api(proxies, range_id, safe_page, size, safe_cat, safe_sort)
    except SourceBlocked:
        raise
    except ValueError:
        # 接口故障时，榜单第一页改读网页；网页也失败则报接口的错误
        if is_ranking and safe_page == 1 and not safe_cat:
            try:
                items, has_next = _fetch_ssr(proxies, range_id, 1, safe_sort)
            except SourceBlocked:
                raise
            except ValueError:
                items = []
            if items:
                return items, has_next
        raise


def fetch_movie_source_info(proxies, url_cd: str) -> Dict[str, str]:
    """按 url_cd 请求详情页补全原帖链接与作者主页链接。"""
    slug = str(url_cd or "").strip()
    if not _URL_CD_RE.fullmatch(slug):
        raise ValueError("无效的视频标识 url_cd")
    status, html = _get_text(f"{SITE_ORIGIN}/zh-CN/movie/{slug}", headers=_HTML_HEADERS,
                             proxies=proxies, timeout=PROBE_TIMEOUT)
    if not 200 <= status < 300:
        raise ValueError(f"Pektino 返回 HTTP {status}")
    return parse_movie_source_links(html)


def probe_source(proxies: Optional[Dict[str, str]], timeout: int = PROBE_TIMEOUT) -> dict:
    """对数据源做一次轻量连通性探测，供设置页"检测连接"使用。

    ok 表示网络链路可用（拿到 HTTP 200 且响应是合法 JSON），与榜单当前是否有数据无关。
    """
    started = time.monotonic()
    status: Optional[int] = None
    count: Optional[int] = None
    error: Optional[str] = None
    try:
        status, body = _get_text(MEDIA_API_URL, params=_api_params(1, 1, "all", "", "pv"),
                                 headers={"Accept": "application/json"}, proxies=proxies, timeout=timeout)
        if status != 200:
            error = f"HTTP {status}"
        else:
            payload = load_json(body)
            if not isinstance(payload, dict):
                raise ValueError("响应不是合法 JSON")
            rows = payload.get("items", [])
            count = len(rows) if isinstance(rows, list) else None
    except json.JSONDecodeError:
        error = "响应不是合法 JSON"
    except ValueError as exc:
        error = str(exc)
    return {"ok": error is None, "status": status, "elapsed_ms": int((time.monotonic() - started) * 1000),
            "items": count, "error": error}


# ── 网页输出 ──

def normalize_waterfall_item(item: object) -> Optional[dict]:
    """把内部条目映射为远程视频接口的输出格式。"""
    if not isinstance(item, dict):
        return None
    video_id = str(item.get("id") or "").strip()
    video_url = safe_http_url(item.get("url"))
    if not video_id or not video_url:
        return None
    tweet_url, tweet_account, author_url = extract_source_links(item.get("tweet_url"), item.get("tweet_account"))
    return {
        "id": video_id,
        "url": video_url,
        "preview_url": video_url,
        "thumbnail": safe_http_url(item.get("thumbnail")),
        "title": str(item.get("title") or video_id),
        "pv": safe_int(item.get("pv")),
        "favorite_count": safe_int(item.get("favorite")),
        "duration": safe_int(item.get("duration")),
        "posted_at": str(item.get("posted_at") or "").strip() or None,
        "comment_count": safe_int(item.get("comment_count")),
        "tweet_url": tweet_url or None,
        "tweet_account": tweet_account or None,
        "author_url": author_url or None,
        "url_cd": str(item.get("url_cd") or "").strip() or None,
        "source": str(item.get("source") or "pektino"),
        "source_clip_id": str(item.get("source_clip_id") or "").strip() or None,
        "likes_estimated": bool(item.get("likes_estimated", False)),
    }
