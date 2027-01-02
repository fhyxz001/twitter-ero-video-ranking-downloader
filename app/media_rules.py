"""视频 ID 生成规则与各数据源允许的媒体地址。

ID 规则与 Android 端 DiscoverySources.kt / MediaRepository.kt 逐条一致：
同一视频在手机、鸿蒙和 NAS 上必须得到相同的 ID，才能互相判重和同步。
"""
import hashlib
import re
from typing import Optional, Tuple
from urllib.parse import SplitResult, unquote, urlsplit

VIDEO_ID_RE = re.compile(r"[A-Za-z0-9_-]{1,100}")
CLIP_ID_RE = re.compile(r"[A-Za-z0-9_-]{4,128}")

_FS_UNSAFE_RE = re.compile(r"[^A-Za-z0-9_-]")
_BAD_URI_RE = re.compile(r"[\s\"<>\\^`{|}]|%(?![0-9A-Fa-f]{2})")
_PEKTINO_CLIP_RE = re.compile(r"pektino-([A-Za-z0-9_-]{6,32})")
_MEDIA_CLIP_RE = re.compile(r"(?:twixive|cosxive)-([0-9]{10,25})")
_X_CLIP_RE = re.compile(r"x-([0-9]{10,25})(?:-([0-9]+))?")

MAX_URL_LENGTH = 4096

PEKTINO_HOSTS = frozenset({"pektino.com", "www.pektino.com"})
TWIIDOL_HOST = "www.twiidol.com"
TWICLIP_HOST = "twiclip.app"
SFMCOMPILE_HOST = "sfmcompile.club"
X_VIDEO_HOST = "video.twimg.com"
X_IMAGE_HOST = "pbs.twimg.com"

_CLIP_VIDEO_PREFIX = "/media/video/"
COVER_HOSTS = PEKTINO_HOSTS | {
    TWIIDOL_HOST, TWICLIP_HOST, SFMCOMPILE_HOST, X_VIDEO_HOST, X_IMAGE_HOST,
}


# ── 视频 ID ──

def safe_id(text: str) -> str:
    """逐个替换非法字符，不合并、不去首尾，最后截到 100 位。"""
    return _FS_UNSAFE_RE.sub("_", text)[:100]


def _id_from_path(path: str) -> str:
    """路径里的长数字 ID 优先，其次是不带扩展名的文件名。"""
    path = path.strip("/")
    for part in path.split("/"):
        if len(part) >= 15 and part.isdigit():
            return part
    return path.rsplit("/", 1)[-1].rsplit(".", 1)[0]


def _url_path(url: str) -> str:
    try:
        return urlsplit(url).path
    except ValueError:
        return ""


def _url_digest(url: str) -> str:
    return hashlib.md5(url.encode("utf-8")).hexdigest()[:16]


def generate_video_id(url: str) -> str:
    """从视频 URL 提取稳定标识：路径里的长数字 ID → 文件名 → MD5 前 16 位。文件名可能含有不允许的字符。"""
    # Android 用 java.net.URI 解析：路径会先解码，含非法字符的地址直接落到 MD5
    found = "" if _BAD_URI_RE.search(url) else _id_from_path(unquote(_url_path(url)))
    return found or _url_digest(url)


def pektino_video_id(raw_id: object, url_cd: str, url: str) -> str:
    """Pektino：接口 id（空或 0 视为没有）→ url_cd，都做「替换」；都没有时从视频地址生成。"""
    text = "" if raw_id is None else str(raw_id).strip()
    if text and text != "0":
        return safe_id(text)
    if url_cd:
        return safe_id(url_cd)
    # 文件名不合法时不能替换：中文名会全部变成「_」，不同视频撞到同一个 ID
    found = generate_video_id(url)
    return found if VIDEO_ID_RE.fullmatch(found) else _url_digest(url)


def clip_identity(clip_id: str) -> Tuple[str, str]:
    """TwiClip 的 clip_id → (video_id, Pektino url_cd)。"""
    match = _PEKTINO_CLIP_RE.fullmatch(clip_id)
    if match:
        return safe_id(f"twiclip_{clip_id}"), match.group(1)
    match = _MEDIA_CLIP_RE.fullmatch(clip_id)
    if match:
        return match.group(1), ""
    match = _X_CLIP_RE.fullmatch(clip_id)
    if match:
        tweet_id, index = match.groups()
        return (f"{tweet_id}_{index}" if index and index != "1" else tweet_id), ""
    return safe_id(f"twiclip_{clip_id}"), ""


def sfmcompile_video_id(slug: str) -> str:
    return safe_id(f"sfmcompile_{slug}")


def legacy_ids(video_id: str, *, source: str = "", url_cd: str = "", url: str = "") -> Tuple[str, ...]:
    """旧规则给同一视频生成过的 ID，只用于判重，可能含有现在不允许的字符。

    旧版服务端会去掉 TwiClip ID 末尾的「_」；Pektino 缺 id 时不看 url_cd，直接用地址生成，
    而且不解码、不替换（summer%20clip）。旧版 App 会解码但不替换（summer clip）。
    """
    found = []
    if video_id.startswith("twiclip_") and video_id.endswith("_"):
        found.append(video_id.rstrip("_"))
    if source == "pektino" and url:
        # 只有这条视频确实缺 id 时，地址生成的结果才是它的旧 ID
        if video_id in {safe_id(url_cd), pektino_video_id(None, "", url)}:
            found += [generate_video_id(url), _id_from_path(_url_path(url))]
    return tuple(dict.fromkeys(i for i in found if i and i != video_id))


# ── 媒体地址 ──

def _split_https(value: object) -> Optional[SplitResult]:
    """只放行 HTTPS、443、无账号信息、无 fragment 的地址。"""
    text = value if isinstance(value, str) else ""
    if not text or len(text) > MAX_URL_LENGTH or "\\" in text:
        return None
    if any(ch.isspace() or ord(ch) < 0x20 or ord(ch) == 0x7F for ch in text):
        return None
    try:
        url = urlsplit(text)
        port = url.port
    except ValueError:
        return None
    if (url.scheme != "https" or not url.hostname or url.username is not None
            or url.password is not None or port not in (None, 443) or "#" in text):
        return None
    return url


def _is_mp4(url: SplitResult) -> bool:
    return url.path.lower().endswith(".mp4")


def _clip_path_id(url: SplitResult) -> str:
    if url.hostname == TWICLIP_HOST and url.path.startswith(_CLIP_VIDEO_PREFIX):
        clip_id = url.path[len(_CLIP_VIDEO_PREFIX):]
        if CLIP_ID_RE.fullmatch(clip_id):
            return clip_id
    return ""


def clip_id_from_url(value: object) -> str:
    """从 TwiClip 视频地址取出 clip_id，不是 TwiClip 地址时返回空串。"""
    url = _split_https(value)
    return _clip_path_id(url) if url else ""


def _pektino_video(url: SplitResult) -> bool:
    return url.hostname in PEKTINO_HOSTS | {X_VIDEO_HOST} and _is_mp4(url)


def _twiidol_video(url: SplitResult) -> bool:
    return url.hostname == X_VIDEO_HOST and _is_mp4(url)


def _sfmcompile_video(url: SplitResult) -> bool:
    return (url.hostname == SFMCOMPILE_HOST and url.path.startswith("/wp-content/uploads/")
            and _is_mp4(url))


def check_video_url(source: str, value: object, hop: int = 0) -> str:
    """校验视频地址，hop 是第几次重定向（0 为提交的原始地址）。非法时抛 ValueError。"""
    url = _split_https(value)
    if url is not None:
        if source == "pektino" and _pektino_video(url):
            return value
        if source == "twiidol" and _twiidol_video(url):
            return value
        if source == "sfmcompile" and _sfmcompile_video(url):
            return value
        if source == "twiclip" and (_clip_path_id(url) or (hop > 0 and _pektino_video(url))):
            return value
    raise ValueError("视频地址不在该数据源的允许范围内" if hop == 0
                     else "视频源跳转到了不允许的地址")


def check_cover_url(value: object, hop: int = 0) -> str:
    url = _split_https(value)
    if url is None or url.hostname not in COVER_HOSTS:
        raise ValueError("封面地址不在允许范围内")
    return value


def check_relay_video_url(value: object, hop: int = 0) -> str:
    """中转与网页代理播放：任一数据源的视频地址。"""
    url = _split_https(value)
    if url is None or not (_pektino_video(url) or _sfmcompile_video(url) or _clip_path_id(url)):
        raise ValueError("不允许代理该视频地址")
    return value


def is_cover_url(value: object) -> bool:
    try:
        check_cover_url(value)
    except ValueError:
        return False
    return True


def is_relay_video_url(value: object) -> bool:
    try:
        check_relay_video_url(value)
    except ValueError:
        return False
    return True


def clean_text(value: object) -> str:
    """转成可以安全存储和输出的文本：去掉无法编码成 UTF-8 的孤立代理字符。"""
    return ("" if value is None else str(value)).encode("utf-8", "ignore").decode("utf-8")


def safe_http_url(value: object) -> str:
    """展示用链接（原帖、作者主页）：只接受 http(s)，其余返回空串。"""
    text = clean_text(value or "").strip()
    if len(text) > 4096 or any(ord(ch) < 0x20 for ch in text):
        return ""
    try:
        url = urlsplit(text)
        if url.scheme.lower() in {"http", "https"} and url.hostname:
            return text
    except ValueError:
        pass
    return ""
