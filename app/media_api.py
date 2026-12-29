"""pektino.com /api/media 客户端与条目规整。"""
import hashlib
import json
import re
import time
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from urllib.parse import urlparse

import requests

from app.config import (
    ALLOWED_CATEGORY_SLUGS,
    MEDIA_API_URL,
    RANKING_RANGE_PARAMS,
    REQUEST_TIMEOUT,
    SSR_TAB_DEFAULT_PARAMS,
    SSR_TAB_PATHS,
    WATERFALL_SORT_OPTIONS,
)

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36"
)

# 连通性探测用的轻量超时，避免设置页的检测按钮卡顿过久
PROBE_TIMEOUT = 10


def generate_video_id(url: str) -> str:
    """从视频 URL 提取稳定 ID：优先取路径里的 Twitter 数字 ID，其次文件名，最后 MD5。"""
    parsed = urlparse(url)
    path_parts = parsed.path.strip("/").split("/")
    for part in path_parts:
        if part.isdigit() and len(part) >= 15:
            return part
    filename = Path(parsed.path).stem
    if filename:
        return filename
    return hashlib.md5(url.encode()).hexdigest()[:16]


_NEXT_F_PUSH_RE = re.compile(r'self\.__next_f\.push\(\[1,"((?:\\.|[^"\\])*)"\]\)')
_PAGE_PARAM_RE = re.compile(r'(?:[?&]|&amp;)page=(\d+)')
_INITIAL_ITEMS_KEY_RE = re.compile(r'"(?:initialItems|items|movies|videos)"\s*:\s*\[')
_URL_CD_RE = re.compile(r'^[A-Za-z0-9_-]{6,32}$')
_HANDLE_RE = re.compile(r'^[A-Za-z0-9_]{1,30}$')
_X_POST_URL_RE = re.compile(r'https?://(?:x|twitter)\.com/([A-Za-z0-9_]{1,30})/status/(\d+)', re.IGNORECASE)
_X_PROFILE_PATH_RE = re.compile(r'^/([A-Za-z0-9_]{1,30})(?:/|$)')
_RESERVED_X_PATHS = {
    "i", "intent", "home", "share", "search", "hashtag", "explore",
    "messages", "settings", "notifications", "compose", "login", "signup",
}
_SITE_ORIGIN = "https://pektino.com"


def _safe_http_url(value: object) -> str:
    text = str(value or "").strip()
    if not text:
        return ""
    parsed = urlparse(text)
    if parsed.scheme in {"http", "https"} and parsed.netloc:
        return text
    return ""


def _clean_handle(raw: object) -> str:
    text = str(raw or "").strip().lstrip("@")
    if text and text.lower() not in _RESERVED_X_PATHS and _HANDLE_RE.match(text):
        return text
    return ""


def extract_source_links(tweet_url_raw: object, tweet_account_raw: object) -> Tuple[str, str, str]:
    """规整并相互推导 (tweet_url, tweet_account, author_url)。"""
    tweet_url = _safe_http_url(tweet_url_raw)
    handle = _clean_handle(tweet_account_raw)

    if not handle and tweet_url:
        parsed = urlparse(tweet_url)
        host = parsed.netloc.lower()
        if host in {"x.com", "www.x.com", "mobile.x.com", "twitter.com", "www.twitter.com", "mobile.twitter.com"}:
            m = _X_PROFILE_PATH_RE.match(parsed.path)
            if m:
                handle = _clean_handle(m.group(1))

    author_url = f"https://x.com/{handle}" if handle else ""
    return tweet_url, handle, author_url


def _safe_int(value: object) -> Optional[int]:
    """把数字或纯数字字符串安全转为 int；非法值返回 None。"""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    text = str(value).strip()
    if text.isdigit():
        return int(text)
    return None


def _normalize_duration(value: object) -> Optional[int]:
    """规整视频时长（秒）；若数值异常大 (> 10000) 则视作毫秒换算为秒。"""
    num = _safe_int(value)
    if num is None or num <= 0:
        return None
    if num > 10000:
        return max(1, round(num / 1000))
    return num


def _extract_balanced_array(text: str, start_idx: int) -> Optional[str]:
    """从 '[' 位置起提取括号配对完整的 JSON 数组字符串。"""
    depth = 0
    in_str = False
    esc = False
    limit = min(len(text), start_idx + 250_000)
    for i in range(start_idx, limit):
        ch = text[i]
        if in_str:
            if esc:
                esc = False
            elif ch == "\\":
                esc = True
            elif ch == '"':
                in_str = False
            continue
        if ch == '"':
            in_str = True
        elif ch == "[":
            depth += 1
        elif ch == "]":
            depth -= 1
            if depth == 0:
                return text[start_idx : i + 1]
    return None


def _extract_rsc_text(html: str) -> str:
    """提取并反转义 Next.js App Router 内嵌的 self.__next_f 脚本片段。"""
    parts: List[str] = []
    for match in _NEXT_F_PUSH_RE.finditer(html):
        raw = match.group(1)
        try:
            parts.append(json.loads(f'"{raw}"'))
        except json.JSONDecodeError:
            parts.append(raw.replace('\\"', '"').replace("\\\\", "\\"))
    return "\n".join(parts)


def parse_ssr_media_items(html: str) -> List[dict]:
    """从 pektino.com 的 Next.js SSR HTML 中提取并规整视频条目列表。"""
    rsc_text = _extract_rsc_text(html)
    if not rsc_text:
        return []

    candidates: List[List[object]] = []
    # 优先匹配 initialItems / items / movies / videos 数组
    for match in _INITIAL_ITEMS_KEY_RE.finditer(rsc_text):
        arr_start = rsc_text.find("[", match.start())
        if arr_start < 0:
            continue
        raw_arr = _extract_balanced_array(rsc_text, arr_start)
        if not raw_arr:
            continue
        try:
            parsed = json.loads(raw_arr)
        except json.JSONDecodeError:
            continue
        if isinstance(parsed, list) and parsed and isinstance(parsed[0], dict):
            # 识别视频条目特征：含 http 直链 url/mp4 与 id/url_cd
            first = parsed[0]
            if ("url" in first or "mp4" in first) and ("id" in first or "url_cd" in first):
                candidates.append(parsed)

    if not candidates:
        return []

    best = max(candidates, key=len)
    result: List[dict] = []
    seen_ids = set()
    for raw in best:
        item = normalize_media_item(raw)
        if item is not None and item["id"] not in seen_ids:
            seen_ids.add(item["id"])
            result.append(item)
    return result


def fetch_pektino_ssr_media(
    proxies,
    tab_key: str,
    page: int = 1,
    sort: str = "",
) -> Tuple[List[dict], bool]:
    """抓取 pektino.com 的 SSR 发现页（宝藏发掘 / 飙升 / 随机），返回 (items, has_next)。"""
    safe_page = max(1, int(page))
    path = SSR_TAB_PATHS[tab_key]
    url = f"{_SITE_ORIGIN}{path}"
    params: Dict[str, object] = {}
    if tab_key != "random":
        base_params = dict(SSR_TAB_DEFAULT_PARAMS.get(tab_key, {}))
        if sort in WATERFALL_SORT_OPTIONS:
            base_params["sort"] = sort
        if safe_page > 1 or (sort in WATERFALL_SORT_OPTIONS and tab_key == "treasure"):
            params.update(base_params)
            if safe_page > 1:
                params["page"] = safe_page

    headers = {
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
        "User-Agent": USER_AGENT,
    }
    if tab_key == "random":
        headers["Cache-Control"] = "no-cache"

    try:
        resp = requests.get(
            url,
            params=params or None,
            headers=headers,
            timeout=REQUEST_TIMEOUT,
            proxies=proxies,
        )
    except Exception as exc:
        raise ValueError(_friendly_request_error(exc)) from exc
    resp.raise_for_status()
    html = resp.text or ""
    if not html.strip():
        raise ValueError(f"页面返回空响应（HTTP {resp.status_code}），请检查网络或代理设置")

    items = parse_ssr_media_items(html)
    if tab_key == "random":
        has_next = len(items) > 0
    else:
        page_nums = [int(n) for n in _PAGE_PARAM_RE.findall(html)]
        if page_nums:
            has_next = safe_page < max(page_nums)
        else:
            has_next = len(items) >= 20
    return items, has_next


def normalize_media_item(raw: object) -> Optional[dict]:
    """把 /api/media 或 SSR initialItems 的单个条目规整为内部统一格式。"""
    if not isinstance(raw, dict):
        return None
    video_id = str(raw.get("id", "")).strip()
    mp4_url = str(raw.get("mp4", "")).strip()
    thumb_url = str(raw.get("thumbnail", "")).strip()
    url_cd = str(raw.get("url_cd", "")).strip()

    tweet_url, tweet_account, author_url = extract_source_links(
        raw.get("tweet_url"), raw.get("tweet_account") or raw.get("author")
    )

    # 只认真实 http/https 下载地址；兼容 url / mp4 两种字段名。
    video_url = mp4_url if mp4_url.startswith("http") else ""
    if not video_url:
        for key in ("url", "video_url", "src", "source"):
            candidate = str(raw.get(key, "")).strip()
            if candidate.startswith("http"):
                video_url = candidate
                break
    if not video_url:
        return None

    if not video_id:
        video_id = generate_video_id(video_url)
        if not video_id:
            return None

    title = (
        str(raw.get("title") or "").strip()
        or str(raw.get("anime_title") or "").strip()
        or (f"@{tweet_account}" if tweet_account else "")
        or url_cd
        or video_id
    )

    count_obj = raw.get("_count")
    comment_count = _safe_int(raw.get("commentCount"))
    if comment_count is None and isinstance(count_obj, dict):
        comment_count = _safe_int(count_obj.get("comments"))

    return {
        "id": video_id,
        "url": video_url,
        "thumbnail": _safe_http_url(thumb_url),
        "title": title,
        "pv": _safe_int(raw.get("pv")),
        "favorite": _safe_int(raw.get("favorite")),
        "duration": _normalize_duration(raw.get("time") or raw.get("duration")),
        "posted_at": str(raw.get("posted_at") or "").strip(),
        "comment_count": comment_count,
        "tweet_url": tweet_url,
        "tweet_account": tweet_account,
        "author_url": author_url,
        "url_cd": url_cd,
    }


def parse_movie_source_links(html: str) -> Dict[str, str]:
    """从 /zh-CN/movie/<url_cd> 的 HTML/RSC 中提取原帖与作者链接。"""
    rsc_text = _extract_rsc_text(html)
    blob = f"{rsc_text}\n{html}"

    tweet_url = ""
    tweet_account = ""

    m_url = re.search(r'"tweet_url"\s*:\s*"([^"]+)"', blob)
    if m_url:
        tweet_url = _safe_http_url(m_url.group(1))
    m_acc = re.search(r'"tweet_account"\s*:\s*"([^"]+)"', blob)
    if m_acc:
        tweet_account = _clean_handle(m_acc.group(1))

    if not tweet_url:
        m_post = _X_POST_URL_RE.search(blob)
        if m_post:
            tweet_url = m_post.group(0)
            if not tweet_account:
                tweet_account = _clean_handle(m_post.group(1))

    tweet_url, tweet_account, author_url = extract_source_links(tweet_url, tweet_account)
    return {
        "tweet_url": tweet_url,
        "tweet_account": tweet_account,
        "author_url": author_url,
    }


def fetch_movie_source_info(proxies, url_cd: str) -> Dict[str, str]:
    """按 url_cd 请求详情页补全原帖链接与作者主页链接。"""
    slug = str(url_cd or "").strip()
    if not _URL_CD_RE.match(slug):
        raise ValueError("无效的视频标识 url_cd")

    headers = {
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
        "User-Agent": USER_AGENT,
    }
    try:
        resp = requests.get(
            f"{_SITE_ORIGIN}/zh-CN/movie/{slug}",
            headers=headers,
            timeout=PROBE_TIMEOUT,
            proxies=proxies or None,
        )
    except Exception as exc:
        raise ValueError(_friendly_request_error(exc)) from exc
    resp.raise_for_status()
    return parse_movie_source_links(resp.text or "")


def _friendly_request_error(exc: Exception) -> str:
    """把连接类错误翻译成带排查提示的信息，区分代理故障与目标站点超时。"""
    msg = str(exc)[:300]
    if isinstance(exc, requests.exceptions.ProxyError):
        return (
            f"{msg}（HTTP 代理连接失败：请确认代理地址与端口正确且部署环境可访问，"
            "Docker 容器内勿填 127.0.0.1）"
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
            f"{msg}（无法连通 pektino.com 或连接超时：若当前网络无法直连，"
            "请填写可用的 HTTP 代理后重试）"
        )
    return msg


def probe_source(proxies: Optional[Dict[str, str]], timeout: int = PROBE_TIMEOUT) -> dict:
    """对数据源做一次轻量连通性探测，供设置页"检测连接"使用。

    ok 表示网络链路可用（拿到 HTTP 200 且响应是合法 JSON），与榜单当前是否有数据无关。
    """
    params: Dict[str, object] = {
        "page": 1,
        "per_page": 1,
        "range": "all",
        "ids": "",
        "category": "",
        "isFilteredOnly": "0",
        "sort": "pv",
    }
    started = time.monotonic()
    try:
        resp = requests.get(
            MEDIA_API_URL,
            params=params,
            headers={"Accept": "application/json", "User-Agent": USER_AGENT},
            timeout=timeout,
            proxies=proxies or None,
        )
    except Exception as exc:
        elapsed = int((time.monotonic() - started) * 1000)
        return {"ok": False, "status": None, "elapsed_ms": elapsed, "items": None,
                "error": _friendly_request_error(exc)}

    elapsed = int((time.monotonic() - started) * 1000)
    if resp.status_code != 200:
        return {"ok": False, "status": resp.status_code, "elapsed_ms": elapsed, "items": None,
                "error": f"HTTP {resp.status_code}"}
    try:
        items = resp.json().get("items", [])
    except (json.JSONDecodeError, ValueError):
        return {"ok": False, "status": resp.status_code, "elapsed_ms": elapsed, "items": None,
                "error": "响应不是合法 JSON"}
    return {"ok": True, "status": resp.status_code, "elapsed_ms": elapsed,
            "items": len(items) if isinstance(items, list) else None, "error": None}


def fetch_pektino_media(
    proxies,
    ranking_range: str = "daily",
    page: int = 1,
    per_page: int = 30,
    category: str = "",
    sort: str = "pv",
) -> Tuple[List[dict], bool]:
    """调用 pektino.com 的 /api/media 接口或 SSR 发现页，返回 (items, has_next)。"""
    tab_key = str(ranking_range or "daily").strip()
    safe_sort = sort if sort in WATERFALL_SORT_OPTIONS else ""
    safe_cat = str(category or "").strip()
    if safe_cat not in ALLOWED_CATEGORY_SLUGS:
        safe_cat = ""

    if tab_key in SSR_TAB_PATHS and not safe_cat:
        return fetch_pektino_ssr_media(proxies, tab_key, page=page, sort=safe_sort)

    range_param = RANKING_RANGE_PARAMS.get(tab_key, "all" if safe_cat else "timely")
    params: Dict[str, object] = {
        "page": max(1, int(page)),
        "per_page": max(1, int(per_page)),
        "range": range_param,
        "ids": "",
        "category": safe_cat,
        "isFilteredOnly": "0",
        "sort": safe_sort or "pv",
    }
    headers = {
        "Accept": "application/json",
        "User-Agent": USER_AGENT,
    }
    try:
        resp = requests.get(
            MEDIA_API_URL,
            params=params,
            headers=headers,
            timeout=REQUEST_TIMEOUT,
            proxies=proxies,
        )
    except Exception as exc:
        raise ValueError(_friendly_request_error(exc)) from exc
    resp.raise_for_status()
    raw_text = resp.text.strip()
    if not raw_text:
        raise ValueError(f"API 返回空响应（HTTP {resp.status_code}），请检查接口或代理设置")
    try:
        payload = resp.json()
    except json.JSONDecodeError as exc:
        preview = raw_text[:200]
        raise ValueError(f"API 返回非 JSON 内容（{exc}）：{preview}") from exc
    raw_items = payload.get("items", [])
    if not isinstance(raw_items, list):
        raise ValueError("API 返回的 items 不是数组")
    items = [
        normalized
        for normalized in (normalize_media_item(raw) for raw in raw_items)
        if normalized is not None
    ]
    current_page = payload.get("currentPage")
    last_page = payload.get("lastPage")
    if isinstance(current_page, int) and isinstance(last_page, int):
        has_next = current_page < last_page
    else:
        has_next = len(items) >= int(per_page)
    return items, has_next


def normalize_waterfall_item(item: dict) -> Optional[dict]:
    """把内部条目映射为远程视频接口的输出格式。"""
    if not isinstance(item, dict):
        return None
    video_id = str(item.get("id", "")).strip()
    video_url = str(item.get("url", "")).strip()
    thumbnail_url = str(item.get("thumbnail", "")).strip()
    parsed = urlparse(video_url)
    if not video_id or parsed.scheme not in {"http", "https"} or not parsed.netloc:
        return None
    source = str(item.get("source") or "pektino").strip().lower() or "pektino"
    if source in {"redgifs", "xxxtik", "eporner", "xvideos", "xnxx"}:
        tweet_url = _safe_http_url(item.get("tweet_url"))
        tweet_account = str(item.get("tweet_account") or item.get("author") or "").strip().lstrip("@")
        author_url = _safe_http_url(item.get("author_url"))
    else:
        tweet_url, tweet_account, author_url = extract_source_links(
            item.get("tweet_url"), item.get("tweet_account") or item.get("author")
        )
    raw_preview = str(item.get("preview_url") or "").strip()
    if raw_preview.startswith("/api/waterfall/play/") and ".." not in raw_preview and "//" not in raw_preview:
        preview_url = raw_preview
    else:
        preview_url = video_url
    thumb_parsed = urlparse(thumbnail_url)
    return {
        "id": video_id,
        "url": video_url,
        "preview_url": preview_url,
        "thumbnail": (
            thumbnail_url
            if thumb_parsed.scheme in {"http", "https"} and thumb_parsed.netloc
            else ""
        ),
        "title": str(item.get("title") or video_id),
        "pv": _safe_int(item.get("pv")),
        "favorite_count": _safe_int(item.get("favorite")),
        "duration": _normalize_duration(item.get("duration") or item.get("time")),
        "posted_at": str(item.get("posted_at") or "").strip() or None,
        "comment_count": _safe_int(item.get("comment_count")),
        "tweet_url": tweet_url or None,
        "tweet_account": tweet_account or None,
        "author_url": author_url or None,
        "url_cd": str(item.get("url_cd", "")).strip() or None,
        "source": source,
        "source_clip_id": str(item.get("source_clip_id") or "").strip() or None,
        "likes_estimated": bool(item.get("likes_estimated", False)),
    }
