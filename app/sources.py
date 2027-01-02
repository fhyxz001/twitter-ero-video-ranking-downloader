"""TwiIdol / TwiClip / SFMCompile 客户端与四个数据源的统一入口。

解析、分页、限流和退避规则与 Android 端保持一致：
- 同一站点的请求串行执行，最小间隔 1 秒（SFMCompile 1.2 秒）；
- 遇到 403/429/451、非预期重定向或验证页立即暂停 15 分钟，不重试、不绕过；
- 其他失败按 2 秒起翻倍退避，最长 60 秒；
- 非随机榜单缓存 15 分钟。单站失效不影响其他数据源。
"""
import re
import threading
import time
from collections import OrderedDict
from datetime import datetime, timezone
from typing import Callable, Dict, List, Optional, Tuple
from urllib.parse import urlencode, urlsplit

import requests

from app.media_api import (
    PROBE_TIMEOUT,
    REQUEST_TIMEOUT,
    SourceBlocked,
    author_link,
    clean_handle,
    distinct_items,
    fetch_movie_source_info,
    fetch_pektino_media,
    friendly_request_error,
    is_restricted,
    load_json,
    parse_x_post,
    probe_source as probe_pektino_source,
    round_half_up,
)
from app.media_rules import (
    CLIP_ID_RE,
    PEKTINO_HOSTS,
    TWIIDOL_HOST,
    TWICLIP_HOST,
    SFMCOMPILE_HOST,
    X_IMAGE_HOST,
    check_video_url,
    clip_identity,
    sfmcompile_video_id,
)
from app.net import decode_body, open_url, read_limited
from app.source_specs import (
    DEFAULT_SOURCE,
    SOURCE_IDS,
    SOURCE_SPECS,
    find_range,
    public_source,
    resolve_range,
)

TWIIDOL_ORIGIN = f"https://{TWIIDOL_HOST}"
TWICLIP_ORIGIN = f"https://{TWICLIP_HOST}"
SFMCOMPILE_ORIGIN = f"https://{SFMCOMPILE_HOST}"

CACHE_TTL_SECONDS = 15 * 60
LINK_CACHE_TTL_SECONDS = 3600
MAX_CACHE_ENTRIES = 128
BLOCK_SECONDS = 15 * 60
MIN_BACKOFF_SECONDS = 2.0
MAX_BACKOFF_SECONDS = 60.0
QUEUE_TIMEOUT_SECONDS = 45

# 榜单 → (range, metric)
TWIIDOL_BOARDS = {
    "daily": ("24h", "downloads"),
    "weekly": ("1w", "downloads"),
    "monthly": ("1m", "downloads"),
    "yearly": ("1y", "downloads"),
    "weekly_likes": ("1w", "likes"),
    "monthly_likes": ("1m", "likes"),
    "yearly_likes": ("1y", "likes"),
}
TWICLIP_BOARDS = {
    "trending": "heat", "daily": "1d", "weekly": "7d", "monthly": "30d", "newest": "newest", "all": "all",
}
TWICLIP_SORTS = {"pv": "views", "favorite": "likes", "duration_desc": "duration", "newest": "recent"}
TWICLIP_PAGE_SIZE = 40
TWICLIP_NEWEST_PAGE_SIZE = 20


# ── 限流与退避 ──

class SourcePaused(ValueError):
    """仍在暂停期内，没有发出请求。"""


class SiteGate:
    """单个站点的访问闸门。serial 为 False 时只负责暂停，不排队也不限间隔。"""

    def __init__(self, name: str, interval: float, clock: Callable[[], float] = time.monotonic,
                 sleep: Callable[[float], None] = time.sleep, serial: bool = True):
        self.name = name
        self.interval = interval
        self.serial = serial
        self.clock = clock
        self.sleep = sleep
        self._lock = threading.Lock()
        self.reset()

    def reset(self) -> None:
        self._next = float("-inf")
        self._blocked_until = float("-inf")  # 站点明确要求暂停
        self._retry_at = float("-inf")  # 普通失败后的退避
        self._backoff = MIN_BACKOFF_SECONDS

    def _check_paused(self, until: float) -> None:
        if self.clock() < until:
            raise SourcePaused(f"{self.name} 已暂停请求，请稍后再试")

    def _take_slot(self) -> None:
        wait = self._next - self.clock()
        if wait > 0:
            self.sleep(wait)
        self._next = self.clock() + self.interval

    def block(self) -> None:
        self._blocked_until = self.clock() + BLOCK_SECONDS

    def resume(self) -> None:
        self._blocked_until = self._retry_at = float("-inf")

    def pace(self) -> None:
        """下载走同一站点时占一个请求名额，但不在传输期间占住闸门。"""
        if not self._lock.acquire(timeout=QUEUE_TIMEOUT_SECONDS):
            raise ValueError(f"{self.name} 请求排队超时，请稍后再试")
        try:
            self._check_paused(self._blocked_until)
            self._take_slot()
        finally:
            self._lock.release()

    def call(self, fetch: Callable[[], object], *, backoff: bool = True, probe: bool = False):
        """probe 用于设置页手动测速：暂停期间也放行一次，失败不影响正常请求，成功则解除暂停。"""
        if self.serial and not self._lock.acquire(timeout=QUEUE_TIMEOUT_SECONDS):
            raise ValueError(f"{self.name} 请求排队超时，请稍后再试")
        try:
            if not probe:
                self._check_paused(max(self._blocked_until, self._retry_at))
            if self.serial:
                self._take_slot()
            try:
                result = fetch()
            except SourceBlocked:
                self.block()
                raise
            except Exception:
                if backoff and not probe:
                    self._retry_at = self.clock() + self._backoff
                    self._backoff = min(self._backoff * 2, MAX_BACKOFF_SECONDS)
                raise
            self._backoff = MIN_BACKOFF_SECONDS
            if probe:
                self.resume()
            return result
        finally:
            if self.serial:
                self._lock.release()


GATES: Dict[str, SiteGate] = {
    "pektino": SiteGate("Pektino", 0.0, serial=False),
    "twiidol": SiteGate("TwiIdol", 1.0),
    "twiclip": SiteGate("TwiClip", 1.0),
    "sfmcompile": SiteGate("SFMCompile", 1.2),
}
_GATE_BY_HOST = {
    **{host: GATES["pektino"] for host in PEKTINO_HOSTS},
    TWIIDOL_HOST: GATES["twiidol"], TWICLIP_HOST: GATES["twiclip"], SFMCOMPILE_HOST: GATES["sfmcompile"],
}


def gate_for_url(url: str) -> Optional[SiteGate]:
    return _GATE_BY_HOST.get(urlsplit(url).hostname or "")


def _own_host_policy(host: str):
    def policy(url: str, hop: int) -> str:
        parsed = urlsplit(url)
        if parsed.scheme != "https" or parsed.hostname != host or "@" in parsed.netloc:
            raise ValueError("不允许访问该地址")
        return url
    return policy


def _fetch_text(
    source: str,
    url: str,
    *,
    headers: Dict[str, str],
    proxies,
    limit: int,
    html_expected: bool = False,
    missing_ok: bool = False,
    timeout=REQUEST_TIMEOUT,
) -> str:
    """取一个列表页的文本。不跟随重定向；missing_ok 时 404 返回空串。"""
    name = GATES[source].name
    host = urlsplit(url).hostname or ""
    try:
        # max_redirects=0：重定向原样返回，由下面按「需要验证」处理
        with open_url(url, policy=_own_host_policy(host), proxies=proxies, headers=headers,
                      timeout=timeout, max_redirects=0) as resp:
            content_type = resp.headers.get("Content-Type", "").lower()
            if missing_ok and resp.status_code == 404:
                return ""
            if (is_restricted(resp) or 300 <= resp.status_code < 400
                    or ("html" in content_type and not html_expected)):
                raise SourceBlocked(f"{name} 限流或需要验证（HTTP {resp.status_code}），已暂停请求 15 分钟")
            if not 200 <= resp.status_code < 300:
                raise ValueError(f"{name} 返回 HTTP {resp.status_code}")
            return decode_body(resp, read_limited(resp, limit))
    except requests.RequestException as exc:
        raise ValueError(f"{name}：{friendly_request_error(exc, host)}") from exc


def _json_rows(text: str, name: str) -> Tuple[dict, list]:
    try:
        payload = load_json(text)
    except ValueError as exc:
        raise ValueError(f"{name} 返回非 JSON 内容") from exc
    rows = payload.get("items") if isinstance(payload, dict) else None
    if not isinstance(rows, list):
        raise ValueError(f"{name} 列表格式已变更")
    return payload, rows


# ── 缓存 ──

_cache_lock = threading.Lock()
# 两者的键都是 (榜单, 页码)，榜单是包含数据源、排序和每页条数的元组
_list_cache: "OrderedDict[tuple, Tuple[float, List[dict], bool]]" = OrderedDict()
_cursor_cache: "OrderedDict[tuple, object]" = OrderedDict()
_link_cache: "OrderedDict[str, Tuple[float, Dict[str, str]]]" = OrderedDict()


def reset_gates() -> None:
    """更换代理后出口已经不同，之前的暂停不再适用。"""
    for gate in GATES.values():
        gate.reset()


def clear_source_caches() -> None:
    """清空列表、游标与原帖缓存，并复位限流状态（供测试使用）。"""
    with _cache_lock:
        _list_cache.clear()
        _cursor_cache.clear()
        _link_cache.clear()
    reset_gates()


def _remember(cache: OrderedDict, key, value) -> None:
    with _cache_lock:
        cache[key] = value
        cache.move_to_end(key)
        while len(cache) > MAX_CACHE_ENTRIES:
            cache.popitem(last=False)


def _recall(cache: OrderedDict, key):
    """读取带过期时间的缓存条目，值的首元素为过期时刻。"""
    with _cache_lock:
        entry = cache.get(key)
        if entry is None:
            return None
        if entry[0] <= time.monotonic():
            del cache[key]
            return None
        cache.move_to_end(key)
        return entry


def _cached_page(board: tuple, page: int, refresh: bool,
                 load: Callable[[Optional[object]], Tuple[List[dict], Optional[object]]]) -> Tuple[List[dict], bool]:
    """取某个榜单的一页。load 接收本页游标（不知道时为 None），返回 (条目, 下一页游标)。"""
    hit = None if refresh else _recall(_list_cache, (board, page))
    if hit is None:
        with _cache_lock:
            cursor = _cursor_cache.get((board, page))
        items, following = load(cursor)
        if page == 1:
            # 榜单已经变化，之前缓存的后续页与新的第一页会重复或漏掉条目
            with _cache_lock:
                for cache in (_list_cache, _cursor_cache):
                    for key in [key for key in cache if key[0] == board]:
                        del cache[key]
        has_next = following is not None
        _remember(_list_cache, (board, page), (time.monotonic() + CACHE_TTL_SECONDS, items, has_next))
        if has_next:
            _remember(_cursor_cache, (board, page + 1), following)
    else:
        _, items, has_next = hit
    return [dict(item) for item in items], has_next


# ── 字段工具 ──

def _text(row: dict, key: str) -> str:
    value = row.get(key)
    if value is None or isinstance(value, (bool, dict, list)):
        return ""
    return str(value).strip()


def _count(row: dict, key: str) -> Optional[int]:
    text = _text(row, key).removeprefix("≈").replace(",", "").strip()
    return int(text) if re.fullmatch(r"[0-9]{1,18}", text) else None


def _epoch_to_iso(value: str) -> str:
    if not re.fullmatch(r"[0-9]{1,18}", value) or int(value) <= 0:
        return ""
    number = int(value)
    try:
        moment = datetime.fromtimestamp(number // 1000 if number > 100_000_000_000 else number, tz=timezone.utc)
    except (OSError, OverflowError, ValueError):
        return ""
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


def _trusted_image(value: str, *hosts: str) -> str:
    try:
        parsed = urlsplit(value)
        port = parsed.port
    except ValueError:
        return ""
    if (len(value) <= 4096 and parsed.scheme == "https" and parsed.hostname in hosts
            and port in (None, 443) and not parsed.username and not parsed.password):
        return value
    return ""


# ── TwiIdol（JSON 接口，游标分页） ──

def twiidol_api_url(range_id: str, limit: int = 30, cursor: Optional[str] = None, seed: str = "") -> str:
    size = max(1, min(100, int(limit)))
    if range_id in TWIIDOL_BOARDS:
        api_range, metric = TWIIDOL_BOARDS[range_id]
        params = {"range": api_range, "limit": size, "metric": metric}
        endpoint = f"{TWIIDOL_ORIGIN}/api/ranking"
    else:
        params = {"range": "1y", "limit": size}
        endpoint = f"{TWIIDOL_ORIGIN}/api/history"
        if range_id == "random":
            return f"{endpoint}?{urlencode({**params, 'random': 1, 'seed': seed.strip() or '1'})}"
    if cursor:
        params["cursor"] = cursor
    return f"{endpoint}?{urlencode(params)}"


def parse_twiidol_page(text: str) -> Tuple[List[dict], Optional[str]]:
    """返回 (条目, 下一页游标)。

    站内 count 是下载/点赞行为计数，不代表 X 的播放和点赞，因此 pv / favorite 保持为空；
    updatedAt 是站点更新时间，也不能当作发帖时间。
    """
    payload, rows = _json_rows(text, "TwiIdol")
    items: List[dict] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        try:
            video_url = check_video_url("twiidol", _text(row, "bestVideoUrl"))
        except ValueError:
            continue
        tweet_id = _text(row, "tweetId") or _text(row, "mediaKey")
        if not re.fullmatch(r"[0-9]{10,25}", tweet_id):
            continue
        handle = clean_handle(row.get("userName"))
        items.append({
            "id": tweet_id,
            "url": video_url,
            "thumbnail": _trusted_image(_text(row, "thumbnailUrl"), X_IMAGE_HOST, TWIIDOL_HOST),
            "title": _text(row, "userDisplayName")[:200] or (f"@{handle}" if handle else tweet_id),
            "pv": None,
            "favorite": None,
            "duration": None,
            "posted_at": _text(row, "createdAt") or _epoch_to_iso(_text(row, "ts")),
            "comment_count": None,
            "tweet_url": f"https://x.com/i/web/status/{tweet_id}",
            "tweet_account": handle,
            "author_url": author_link(handle),
            "url_cd": "",
            "source": "twiidol",
            "source_clip_id": None,
            "likes_estimated": False,
        })
    items = distinct_items(items)
    cursor = _text(payload, "nextCursor")
    return items, (cursor if cursor and items else None)


_TWIIDOL_HEADERS = {
    "Accept": "application/json",
    "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.7",
    "Referer": f"{TWIIDOL_ORIGIN}/zh-cn/ranking",
}


def _request_twiidol(proxies, url: str, timeout=REQUEST_TIMEOUT, probe=False) -> Tuple[List[dict], Optional[str]]:
    return GATES["twiidol"].call(lambda: parse_twiidol_page(_fetch_text(
        "twiidol", url, headers=_TWIIDOL_HEADERS, proxies=proxies, limit=1024 * 1024, timeout=timeout)), probe=probe)


def fetch_twiidol_media(proxies, ranking_range: str = "weekly", page: int = 1, per_page: int = 30,
                        sort: str = "", seed: str = "", refresh: bool = False) -> Tuple[List[dict], bool]:
    safe_page = max(1, int(page))
    limit = max(1, min(100, int(per_page or 30)))
    range_id = resolve_range("twiidol", ranking_range)
    # 旧版把点赞榜做成「按收藏排序」，旧链接仍按原意处理
    if sort == "favorite" and f"{range_id}_likes" in TWIIDOL_BOARDS:
        range_id = f"{range_id}_likes"

    if range_id == "random":
        # 随机流没有游标：同一 seed 总是返回同一批，翻页时换成派生 seed
        base = seed.strip() or str(int(time.time() * 1000))
        page_seed = base if safe_page == 1 else (
            str(int(base) + safe_page - 1) if base.isdecimal() else f"{base}-{safe_page}")
        items, _ = _request_twiidol(proxies, twiidol_api_url(range_id, limit, seed=page_seed))
        return items, bool(items)

    def load(cursor):
        # 服务刚重启、没有上一页游标时，按条目偏移续上（站点游标就是偏移量）
        if cursor is None and safe_page > 1:
            cursor = str((safe_page - 1) * limit)
        return _request_twiidol(proxies, twiidol_api_url(range_id, limit, cursor))

    return _cached_page(("twiidol", range_id, limit), safe_page, refresh, load)


# ── TwiClip（JSON 接口，偏移分页） ──

def twiclip_page_size(range_id: str) -> int:
    return TWICLIP_NEWEST_PAGE_SIZE if range_id == "newest" else TWICLIP_PAGE_SIZE


def twiclip_api_url(range_id: str, offset: int = 0, sort: str = "") -> str:
    board = find_range("twiclip", range_id)
    code = TWICLIP_SORTS.get(sort, "rank") if board and board["sortable"] else "rank"
    return (f"{TWICLIP_ORIGIN}/api/clips?board={TWICLIP_BOARDS[board['id']]}"
            f"&sort={code}&offset={offset}&likes=0")


_CAPTION_HANDLE_RE = re.compile(r"^@[A-Za-z0-9_]{1,30}(?:\s*·\s*|\s+|$)")


def parse_twiclip_page(text: str, range_id: str, offset: int) -> Tuple[List[dict], Optional[int]]:
    """返回 (条目, 下一页偏移)。

    列表不预取视频和原帖：播放/下载时走 302 到视频 CDN，原帖按 clip_id 懒解析。
    """
    payload, rows = _json_rows(text, "TwiClip")
    items: List[dict] = []
    for index, row in enumerate(rows):
        if not isinstance(row, dict):
            continue
        clip_id = _text(row, "id")
        if not CLIP_ID_RE.fullmatch(clip_id):
            continue
        video_id, url_cd = clip_identity(clip_id)
        rank = _count(row, "rank") or offset + index + 1
        tweet_url, page_handle, _ = parse_x_post(row.get("page"))
        handle = clean_handle(row.get("author")) or page_handle
        caption = _text(row, "caption")[:500]
        if handle and caption:
            caption = _CAPTION_HANDLE_RE.sub("", caption).strip()
        try:
            seconds = float(_text(row, "duration_seconds") or 0)
        except ValueError:
            seconds = 0.0
        items.append({
            "id": video_id,
            "url": f"{TWICLIP_ORIGIN}/media/video/{clip_id}",
            "thumbnail": f"{TWICLIP_ORIGIN}/media/cover/{clip_id}",
            "title": caption or (f"@{handle}" if handle else f"TwiClip #{rank}"),
            "pv": _count(row, "views"),
            "favorite": _count(row, "likes"),
            "duration": max(1, round_half_up(seconds)) if 0 < seconds < float("inf") else None,
            "posted_at": "",
            "comment_count": None,
            "tweet_url": tweet_url,
            "tweet_account": handle,
            "author_url": author_link(handle),
            "url_cd": url_cd,
            "source": "twiclip",
            "source_clip_id": clip_id,
            "likes_estimated": _count(row, "estimated_likes") is not None or _text(row, "likes").startswith("≈"),
        })
    items = distinct_items(items)
    if rows and not items:
        raise ValueError("TwiClip 未返回有效条目")
    # 接口按原始名次计数，不是去重后的条数
    following = offset + len(rows)
    total = _count(payload, "total")
    more = len(rows) >= twiclip_page_size(range_id) and (total is None or following < total)
    return items, (following if more else None)


_TWICLIP_HEADERS = {
    "Accept": "application/json",
    "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.7",
    "Referer": f"{TWICLIP_ORIGIN}/",
}


def _request_twiclip(proxies, range_id: str, offset: int, sort: str, timeout=REQUEST_TIMEOUT, probe=False):
    return GATES["twiclip"].call(lambda: parse_twiclip_page(_fetch_text(
        "twiclip", twiclip_api_url(range_id, offset, sort), headers=_TWICLIP_HEADERS, proxies=proxies,
        limit=1024 * 1024, timeout=timeout), range_id, offset), probe=probe)


def fetch_twiclip_media(proxies, ranking_range: str = "daily", page: int = 1, per_page: int = 40,
                        sort: str = "", refresh: bool = False) -> Tuple[List[dict], bool]:
    """每页条数由站点决定，per_page 不生效。"""
    range_id = resolve_range("twiclip", ranking_range)
    safe_page = max(1, int(page))
    api_sort = sort if find_range("twiclip", range_id)["sortable"] and sort in TWICLIP_SORTS else ""

    def load(offset):
        # 站点实际返回的行数可能与固定页长不同，优先用上一页算出的偏移
        if offset is None:
            offset = (safe_page - 1) * twiclip_page_size(range_id)
        return _request_twiclip(proxies, range_id, offset, api_sort)

    return _cached_page(("twiclip", range_id, api_sort), safe_page, refresh, load)


def fetch_twiclip_source_info(proxies, clip_id: str) -> Dict[str, str]:
    """懒解析 TwiClip 条目对应的 X 原帖链接（通过 /tweet/{clip_id} 的 302 Location）。"""
    cid = str(clip_id or "").strip()
    if not CLIP_ID_RE.fullmatch(cid):
        raise ValueError("无效的 TwiClip 条目标识 clip_id")
    hit = _recall(_link_cache, cid)
    if hit is not None:
        return dict(hit[1])

    def fetch() -> Dict[str, str]:
        try:
            with open_url(f"{TWICLIP_ORIGIN}/tweet/{cid}", policy=_own_host_policy(TWICLIP_HOST), proxies=proxies,
                          headers={**_TWICLIP_HEADERS, "Accept": "text/html,application/xhtml+xml,*/*;q=0.8"},
                          timeout=PROBE_TIMEOUT, max_redirects=0) as resp:
                if is_restricted(resp):
                    raise SourceBlocked("TwiClip 限流或需要验证，已暂停请求 15 分钟")
                tweet_url, handle, author_url = parse_x_post(resp.headers.get("Location"))
        except requests.RequestException as exc:
            raise ValueError(f"TwiClip：{friendly_request_error(exc, TWICLIP_HOST)}") from exc
        return {"tweet_url": tweet_url, "tweet_account": handle, "author_url": author_url}

    info = GATES["twiclip"].call(fetch, backoff=False)
    if info["tweet_url"]:
        _remember(_link_cache, cid, (time.monotonic() + LINK_CACHE_TTL_SECONDS, dict(info)))
    return info


# ── SFMCompile（WordPress HTML） ──

# 每段长度都有上限：页面异常（例如大量没有闭合的 <a）时，不设上限的写法耗时随长度的平方增长。
# 手机和鸿蒙端用同一套规则，修改时要一起改
_ARTICLE_RE = re.compile(r"<article\b", re.IGNORECASE)
_ARTICLE_END_RE = re.compile(r"</article>", re.IGNORECASE)
_SFM_MP4_RE = re.compile(
    r"""https?://sfmcompile\.club/wp-content/uploads/[^\s"'<>]{1,1000}\.mp4""", re.IGNORECASE | re.ASCII)
_SFM_POSTER_RE = re.compile(r"""poster=["'](https?://[^"']{1,1000})["']""", re.IGNORECASE)
_SFM_TITLE_RE = re.compile(
    r"""<a[^<>]{1,500}href=["'](https://sfmcompile\.club/([a-z0-9-]{1,200})/)["'][^<>]{0,500}>([^<]{2,200})</a>""",
    re.IGNORECASE | re.ASCII)
_HTML_ENTITIES = (("&amp;", "&"), ("&lt;", "<"), ("&gt;", ">"), ("&quot;", '"'), ("&#039;", "'"), ("&#39;", "'"))


def sfmcompile_page_url(page: int = 1) -> str:
    return f"{SFMCOMPILE_ORIGIN}/" if page <= 1 else f"{SFMCOMPILE_ORIGIN}/page/{page}/"


def parse_sfmcompile_page(html: str) -> List[dict]:
    items: List[dict] = []
    for chunk in _ARTICLE_RE.split(html)[1:]:
        block = _ARTICLE_END_RE.split(chunk, maxsplit=1)[0]
        video = _SFM_MP4_RE.search(block)
        if video is None:
            continue
        video_url = video.group(0).replace("http://", "https://", 1)
        link = _SFM_TITLE_RE.search(block)
        slug = link.group(2) if link else video_url.rsplit("/", 1)[-1].rsplit(".", 1)[0]
        if not slug:
            continue
        title = link.group(3).strip() if link else ""
        for entity, char in _HTML_ENTITIES:
            title = title.replace(entity, char)
        poster = _SFM_POSTER_RE.search(block)
        items.append({
            "id": sfmcompile_video_id(slug),
            "url": video_url,
            "thumbnail": poster.group(1).replace("http://", "https://", 1) if poster else "",
            "title": (title or slug)[:200],
            "pv": None,
            "favorite": None,
            "duration": None,
            "posted_at": "",
            "comment_count": None,
            "tweet_url": link.group(1) if link else video_url,
            "tweet_account": "",
            "author_url": "",
            "url_cd": "",
            "source": "sfmcompile",
            "source_clip_id": None,
            "likes_estimated": False,
        })
    return distinct_items(items)


_SFMCOMPILE_HEADERS = {
    "Accept": "text/html,application/xhtml+xml",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": f"{SFMCOMPILE_ORIGIN}/",
}


def _request_sfmcompile(proxies, page: int, timeout=REQUEST_TIMEOUT, probe=False) -> List[dict]:
    return GATES["sfmcompile"].call(lambda: parse_sfmcompile_page(_fetch_text(
        "sfmcompile", sfmcompile_page_url(page), headers=_SFMCOMPILE_HEADERS, proxies=proxies, limit=2 * 1024 * 1024,
        html_expected=True, missing_ok=True, timeout=timeout)), probe=probe)


def fetch_sfmcompile_media(proxies, ranking_range: str = "newest", page: int = 1,
                        refresh: bool = False) -> Tuple[List[dict], bool]:
    """每页条数由站点决定；翻过最后一页时站点返回 404，按空页处理。"""
    safe_page = max(1, int(page))

    def load(_):
        items = _request_sfmcompile(proxies, safe_page)
        return items, safe_page + 1 if items else None

    return _cached_page(("sfmcompile",), safe_page, refresh, load)


# ── 统一入口 ──

def get_sources_info(enabled_sources: Optional[List[str]] = None) -> List[dict]:
    """返回所有已登记数据源的能力与启用状态。"""
    enabled = set(SOURCE_IDS if enabled_sources is None else enabled_sources)
    return [{**public_source(spec), "enabled": sid in enabled} for sid, spec in SOURCE_SPECS.items()]


def _sort_page(items: List[dict], sort: str) -> List[dict]:
    """Pektino 接口不支持的排序只在本页内进行，与 App 对已加载列表排序的做法一致。"""
    if sort == "newest":
        return sorted(items, key=lambda it: it["posted_at"] or "", reverse=True)
    if sort == "duration_desc":
        return sorted(items, key=lambda it: it["duration"] or 0, reverse=True)
    if sort == "duration_asc":
        return sorted(items, key=lambda it: it["duration"] or float("inf"))
    return items


def fetch_media_items(
    proxies,
    source: str = DEFAULT_SOURCE,
    ranking_range: str = "daily",
    page: int = 1,
    per_page: int = 30,
    category: str = "",
    sort: str = "",
    seed: str = "",
    refresh: bool = False,
) -> Tuple[List[dict], bool]:
    """统一拉取入口：按 source 分发，返回 (items, has_next)。"""
    src = str(source or DEFAULT_SOURCE).strip().lower()
    if src == "twiidol":
        return fetch_twiidol_media(proxies, ranking_range, page, per_page, sort, seed, refresh)
    if src == "twiclip":
        return fetch_twiclip_media(proxies, ranking_range, page, per_page, sort, refresh)
    if src == "sfmcompile":
        return fetch_sfmcompile_media(proxies, ranking_range, page, refresh)
    if src != "pektino":
        raise ValueError(f"不支持的数据源：{src}")
    items, has_next = GATES["pektino"].call(lambda: fetch_pektino_media(
        proxies, ranking_range, page, per_page, str(category or "").strip(), sort), backoff=False)
    return _sort_page(items, sort), has_next


def resolve_source_links(proxies, *, source: str = "pektino", url_cd: str = "", clip_id: str = "") -> Dict[str, str]:
    """统一的原帖链接补全入口。"""
    src = str(source or "pektino").strip().lower()
    if src == "twiclip" or (not url_cd and clip_id):
        return fetch_twiclip_source_info(proxies, clip_id)
    if src == "pektino" and url_cd:
        return GATES["pektino"].call(lambda: fetch_movie_source_info(proxies, url_cd), backoff=False)
    raise ValueError("当前数据源不支持按此标识补全原帖链接")


def probe_media_source(proxies, source: str = DEFAULT_SOURCE, timeout: int = PROBE_TIMEOUT) -> dict:
    """探测指定数据源连通性，供设置页“测速”使用。"""
    src = str(source or DEFAULT_SOURCE).strip().lower()
    if src == "pektino":
        result = probe_pektino_source(proxies, timeout=timeout)
        if result["ok"]:
            GATES["pektino"].resume()
        return result
    started = time.monotonic()
    count, error = None, None
    try:
        if src == "twiidol":
            count = len(_request_twiidol(proxies, twiidol_api_url("weekly", 1), timeout, probe=True)[0])
        elif src == "twiclip":
            count = len(_request_twiclip(proxies, "daily", 0, "", timeout, probe=True)[0])
        elif src == "sfmcompile":
            count = len(_request_sfmcompile(proxies, 1, timeout, probe=True))
        else:
            raise ValueError(f"未知数据源：{src}")
    except ValueError as exc:
        error = str(exc)
    return {
        "ok": error is None,
        "status": 200 if error is None else None,
        "elapsed_ms": int((time.monotonic() - started) * 1000),
        "items": count,
        "error": error,
    }
