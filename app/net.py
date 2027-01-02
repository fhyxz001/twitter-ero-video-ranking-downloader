"""对外 HTTP 的统一出口：代理、逐跳校验的重定向、大小限制与内网地址拦截。"""
import codecs
import ipaddress
import re
import socket
from contextlib import contextmanager
from typing import Callable, Dict, Iterator, Optional
from urllib.parse import urljoin, urlsplit, urlunsplit

import requests
from requests.adapters import HTTPAdapter
from requests.utils import get_environ_proxies
from urllib3.connection import HTTPConnection, HTTPSConnection
from urllib3.connectionpool import HTTPConnectionPool, HTTPSConnectionPool

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36"
)
STREAM_TIMEOUT = (10, 30)
MAX_REDIRECTS = 5
CHUNK_SIZE = 64 * 1024

# 测试用它换成指向本地假站点的会话
session_factory: Callable[[], requests.Session] = requests.Session

# policy(url, hop) 返回可以访问的地址；不允许时抛 ValueError。hop 为第几次重定向
UrlPolicy = Callable[[str, int], str]


class BlockedAddress(ValueError):
    """目标落在内网、本机等非公网地址。

    不能继承 OSError 一系（包括 RequestException）：urllib3 会把它当成普通连接错误包装掉。
    """


# ── 代理 ──

def build_proxies(proxy: str) -> Optional[Dict[str, str]]:
    """配置里的代理地址 → requests 参数；未配置返回 None。"""
    text = str(proxy or "").strip()
    if not text:
        return None
    return {"http": text, "https": text}


def _effective_proxies(url: str, proxies: Optional[Dict[str, str]]) -> Dict[str, str]:
    # Session 一律关闭 trust_env（否则会读取 .netrc），系统代理在这里显式沿用
    return dict(proxies) if proxies else get_environ_proxies(url, no_proxy=None)


MASK = "******"


def mask_url_account(url: str) -> str:
    """隐藏代理地址里的账号和密码，用于接口输出和日志。令牌可能写在用户名里，所以整段隐藏。"""
    try:
        parts = urlsplit(url)
        account, at, host = parts.netloc.rpartition("@")
        return urlunsplit(parts._replace(netloc=f"{MASK}@{host}")) if at else url
    except ValueError:
        return url


# ── 地址规范化 ──

_AUTHORITY_RE = re.compile(r"[a-z][a-z0-9+.-]*://([^/?#]*)", re.I)
_HOST_RE = re.compile(r"[a-z0-9_-]+(?:\.[a-z0-9_-]+)*\.?", re.I)


def has_plain_host(url: str) -> bool:
    """主机部分只含域名或 IP 的正常字符，标准库和请求库不会解析出不同的主机。"""
    match = _AUTHORITY_RE.match(url)
    if match is None or "\\" in match.group(1):
        return False
    try:
        host = urlsplit(url).hostname or ""
        return bool(_HOST_RE.fullmatch(host) or ipaddress.ip_address(host))
    except ValueError:
        return False


def normalize_target(url: str) -> str:
    """转成请求库实际会访问的地址，让校验和请求看到同一个主机。写法含糊的一律拒绝。"""
    match = _AUTHORITY_RE.match(url)
    if match and "\\" not in match.group(1):
        try:
            target = requests.Request("GET", url).prepare().url
        except (ValueError, requests.RequestException):
            target = ""
        if has_plain_host(target):
            return target
    raise ValueError("地址格式不正确")


# ── 内网地址拦截 ──

_NUMERIC_HOST_RE = re.compile(r"(?:0x[0-9a-f]+|[0-9]+)(?:\.(?:0x[0-9a-f]+|[0-9]+))*", re.I)
# 代理软件的 fake-ip 网段：本机 DNS 会把所有外网域名解析到这里，实际仍访问外网
_FAKE_IP_NET = ipaddress.ip_network("198.18.0.0/15")


def is_public_ip(address: str) -> bool:
    try:
        ip = ipaddress.ip_address(address.split("%", 1)[0])
    except ValueError:
        return False
    mapped = getattr(ip, "ipv4_mapped", None)
    if mapped is not None:
        ip = mapped
    if ip.version == 4 and ip in _FAKE_IP_NET:
        return True
    return ip.is_global and not ip.is_multicast


def _ensure_public_peer(sock):
    # 连接建立后、发出任何数据前检查真实对端，DNS 重绑定也绕不过去
    if not is_public_ip(sock.getpeername()[0]):
        sock.close()
        raise BlockedAddress("不允许访问内网或本机地址")
    return sock


class _PublicHTTPConnection(HTTPConnection):
    def _new_conn(self):
        return _ensure_public_peer(super()._new_conn())


class _PublicHTTPSConnection(HTTPSConnection):
    def _new_conn(self):
        return _ensure_public_peer(super()._new_conn())


class _PublicHTTPPool(HTTPConnectionPool):
    ConnectionCls = _PublicHTTPConnection


class _PublicHTTPSPool(HTTPSConnectionPool):
    ConnectionCls = _PublicHTTPSConnection


class _PublicOnlyAdapter(HTTPAdapter):
    """直连时只允许公网地址。走代理的连接由 requests 另建连接池，不经过这里，靠 check_public_host 预先检查。"""

    def init_poolmanager(self, *args, **kwargs):
        super().init_poolmanager(*args, **kwargs)
        self.poolmanager.pool_classes_by_scheme = {
            "http": _PublicHTTPPool, "https": _PublicHTTPSPool,
        }


def check_public_host(url: str) -> None:
    """拒绝字面内网地址，以及本机 DNS 能解析且指向内网的主机名。"""
    host = (urlsplit(url).hostname or "").rstrip(".")
    if not host:
        raise BlockedAddress("地址缺少主机名")
    try:
        infos = socket.getaddrinfo(host, None, type=socket.SOCK_STREAM)
    except (OSError, UnicodeError):
        # 本机解析不了的域名可能只有代理能解析；localhost 一类的名字必须拒绝
        if host == "localhost" or host.endswith(".localhost") or _NUMERIC_HOST_RE.fullmatch(host):
            raise BlockedAddress("不允许访问内网或本机地址") from None
        return
    if any(not is_public_ip(info[4][0]) for info in infos):
        raise BlockedAddress("不允许访问内网或本机地址")


def public_http_url(url: str, hop: int = 0) -> str:
    """UrlPolicy：任意公网 http(s) 直链。"""
    parts = urlsplit(url)
    if (parts.scheme not in {"http", "https"} or not parts.hostname
            or parts.username is not None or parts.password is not None):
        raise ValueError("下载链接必须是 http/https 直链")
    check_public_host(url)
    return url


def any_http_url(url: str, hop: int = 0) -> str:
    """UrlPolicy：不限制目标地址，仅供管理员明确放开内网时使用。"""
    parts = urlsplit(url)
    if parts.scheme not in {"http", "https"} or not parts.hostname:
        raise ValueError("下载链接必须是 http/https 直链")
    return url


# ── 请求 ──

@contextmanager
def open_url(
    url: str,
    *,
    policy: UrlPolicy,
    proxies: Optional[Dict[str, str]] = None,
    headers: Optional[Dict[str, str]] = None,
    timeout=STREAM_TIMEOUT,
    max_redirects: int = MAX_REDIRECTS,
    public_only: bool = False,
) -> Iterator[requests.Response]:
    """流式 GET。每一跳都先经过 policy，再建立连接。"""
    session = session_factory()
    session.trust_env = False
    if public_only:
        session.mount("http://", _PublicOnlyAdapter())
        session.mount("https://", _PublicOnlyAdapter())
    response = None
    try:
        for hop in range(max_redirects + 1):
            target = policy(normalize_target(url), hop)
            response = session.get(
                target,
                headers={"User-Agent": USER_AGENT, "Accept-Encoding": "identity", **(headers or {})},
                proxies=_effective_proxies(target, proxies),
                stream=True,
                allow_redirects=False,
                timeout=timeout,
            )
            if not response.is_redirect or max_redirects == 0:
                yield response
                return
            url = urljoin(target, response.headers["Location"])
            response.close()
        raise ValueError("重定向次数过多")
    finally:
        if response is not None:
            response.close()
        session.close()


def read_limited(response: requests.Response, limit: int) -> bytes:
    """读取响应体，超过上限立即放弃。"""
    body = bytearray()
    for chunk in response.iter_content(CHUNK_SIZE):
        body += chunk
        if len(body) > limit:
            raise ValueError("响应超出大小限制")
    return bytes(body)


def decode_body(response: requests.Response, body: bytes) -> str:
    """按响应头的 charset 解码，缺省 UTF-8（requests 对 text/html 会默认成 Latin-1）。"""
    match = re.search(r"charset=[\"']?([A-Za-z0-9_.:-]+)", response.headers.get("Content-Type", ""), re.I)
    encoding = match.group(1) if match else "utf-8"
    try:
        codecs.lookup(encoding)
    except LookupError:
        encoding = "utf-8"
    return body.decode(encoding, errors="replace").lstrip("\ufeff")
