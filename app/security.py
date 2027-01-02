"""后台登录、跨站请求防护、限流与安全响应头。"""
import hashlib
import hmac
import ipaddress
import os
import secrets
import sqlite3
import threading
import time
from collections import OrderedDict
from typing import Callable, Optional
from urllib.parse import urlsplit

from fastapi import HTTPException, Request
from starlette.datastructures import Headers, MutableHeaders
from starlette.responses import JSONResponse

from app.state import state

SESSION_COOKIE = "xtok_admin"
SESSION_SECONDS = 30 * 86400
MIN_PASSWORD_LENGTH = 6
MAX_PASSWORD_LENGTH = 128

_SAFE_METHODS = {"GET", "HEAD", "OPTIONS"}


def client_ip(request: Request) -> str:
    return request.client.host if request.client else ""


# ── 限流 ──

class FailureLimiter:
    """按来源统计失败次数，窗口内达到上限后拒绝，直到最早一次失败过期。"""

    def __init__(self, limit: int, window: float, clock: Callable[[], float] = time.monotonic):
        self.limit = limit
        self.window = window
        self.clock = clock
        self._lock = threading.Lock()
        self._failures: "OrderedDict[str, list]" = OrderedDict()

    def retry_after(self, key: str) -> int:
        """仍在限制中时返回需要等待的秒数，否则返回 0。"""
        now = self.clock()
        with self._lock:
            recent = [t for t in self._failures.get(key, []) if now - t < self.window]
            if recent:
                self._failures[key] = recent
            else:
                self._failures.pop(key, None)
            if len(recent) < self.limit:
                return 0
            return max(1, int(self.window - (now - recent[0])) + 1)

    def fail(self, key: str) -> None:
        with self._lock:
            self._failures.setdefault(key, []).append(self.clock())
            self._failures.move_to_end(key)
            while len(self._failures) > 1024:
                self._failures.popitem(last=False)

    def reset(self, key: str) -> None:
        with self._lock:
            self._failures.pop(key, None)


login_limiter = FailureLimiter(limit=5, window=300)


# ── 后台密码与会话 ──

class AuthRequired(Exception):
    """后台接口未登录，由 server.py 统一转成 401。"""


class HostNotAllowed(Exception):
    """没设密码时用了不认识的域名访问，由 server.py 统一转成 403。"""


class WrongPassword(Exception):
    pass


class LoginLocked(Exception):
    def __init__(self, wait: int):
        super().__init__(wait)
        self.wait = wait


# 校验一次密码要占 16 MB 内存，逐个进行；也保证并发请求不能一起越过次数检查
_verify_lock = threading.Lock()


def _hash_password(password: str, salt: bytes) -> str:
    digest = hashlib.scrypt(password.encode("utf-8"), salt=salt, n=2**14, r=8, p=1, dklen=32)
    return f"{salt.hex()}${digest.hex()}"


def _stored_password() -> Optional[str]:
    try:
        return state.get("admin_password")
    except (OSError, sqlite3.Error) as exc:
        if state.path.exists():
            # 已有状态库却读不出来时不能当作「没设密码」放行
            raise HTTPException(503, "状态数据库无法读取，请检查持久化目录") from exc
        return None


def password_set() -> bool:
    return _stored_password() is not None


def _matches(password: str, stored: str) -> bool:
    if len(password) > MAX_PASSWORD_LENGTH:
        return False
    return hmac.compare_digest(_hash_password(password, bytes.fromhex(stored.split("$", 1)[0])), stored)


def _verify(ip: str, password: str) -> Optional[str]:
    """校验密码并返回校验时的哈希；没设密码时返回 None。次数过多抛 LoginLocked，不对抛 WrongPassword。"""
    if _stored_password() is None:
        return None
    _refuse_locked(ip)  # 已被限制的来源不必排队
    with _verify_lock:
        stored = _stored_password()
        _refuse_locked(ip)
        if stored is None:
            return None
        if not _matches(password, stored):
            login_limiter.fail(ip)
            raise WrongPassword()
        login_limiter.reset(ip)
        return stored


def _refuse_locked(ip: str) -> None:
    wait = login_limiter.retry_after(ip)
    if wait:
        raise LoginLocked(wait)


def login(ip: str, password: str) -> Optional[str]:
    """登录并返回会话令牌；没设密码时返回 None。"""
    stored = _verify(ip, password)
    if stored is None:
        return None
    with state.connect(write=True) as db:
        if state.read(db, "admin_password") != stored:
            raise WrongPassword()  # 校验之后密码刚被改掉，旧密码不能再换到会话
        return _create_session(db)


def change_password(ip: str, current: str, new: str) -> Optional[str]:
    """核对当前密码后更换（new 为空表示取消），其他会话全部失效。返回当前页面的新会话。"""
    hashed = _new_password_hash(new)
    stored = _verify(ip, current)
    with state.connect(write=True) as db:
        if state.read(db, "admin_password") != stored:
            raise WrongPassword()
        _replace_password(db, hashed)
        return _create_session(db) if hashed else None


def set_password(password: str) -> None:
    """不核对当前密码，直接设置或清除。只供命令行重置使用。"""
    hashed = _new_password_hash(password)
    with state.connect(write=True) as db:
        _replace_password(db, hashed)


def _new_password_hash(password: str) -> Optional[str]:
    if not password:
        return None
    if not MIN_PASSWORD_LENGTH <= len(password) <= MAX_PASSWORD_LENGTH:
        raise ValueError(f"密码长度需为 {MIN_PASSWORD_LENGTH}–{MAX_PASSWORD_LENGTH} 位")
    return _hash_password(password, secrets.token_bytes(16))


def _replace_password(db: sqlite3.Connection, hashed: Optional[str]) -> None:
    state.write(db, "admin_password", hashed)
    db.execute("DELETE FROM sessions")


def _token_hash(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def _create_session(db: sqlite3.Connection) -> str:
    token = secrets.token_urlsafe(32)
    now = int(time.time())
    db.execute("DELETE FROM sessions WHERE expires_at <= ?", (now,))
    db.execute("INSERT INTO sessions VALUES (?,?)", (_token_hash(token), now + SESSION_SECONDS))
    return token


def drop_session(token: str) -> None:
    with state.connect(write=True) as db:
        db.execute("DELETE FROM sessions WHERE token_hash=?", (_token_hash(token),))


def session_valid(token: str) -> bool:
    if not token:
        return False
    with state.connect() as db:
        row = db.execute("SELECT expires_at FROM sessions WHERE token_hash=?", (_token_hash(token),)).fetchone()
    return row is not None and row["expires_at"] > time.time()


def is_authenticated(request: Request) -> bool:
    return not password_set() or session_valid(request.cookies.get(SESSION_COOKIE, ""))


def require_admin(request: Request) -> None:
    """后台路由依赖：设置了密码就必须登录；没设密码时只接受自家地址。"""
    if password_set():
        if not session_valid(request.cookies.get(SESSION_COOKIE, "")):
            raise AuthRequired()
    elif not _is_home_host(request.headers.get("host", "")):
        raise HostNotAllowed()


def set_session_cookie(response, request: Request, token: str) -> None:
    forwarded = request.headers.get("x-forwarded-proto", "").split(",")[0].strip().lower()
    response.set_cookie(
        SESSION_COOKIE, token, max_age=SESSION_SECONDS, path="/", httponly=True, samesite="strict",
        secure=request.url.scheme == "https" or forwarded == "https",
    )


# ── 跨站请求防护 ──

def _trusted_origins() -> set:
    return {o.strip().rstrip("/").lower() for o in os.getenv("TRUSTED_ORIGINS", "").split(",") if o.strip()}


_HOME_SUFFIXES = (".local", ".lan", ".home.arpa")


def _host_name(netloc: str) -> str:
    try:
        return (urlsplit(f"//{netloc}").hostname or "").rstrip(".")
    except ValueError:
        return ""


def _is_home_host(netloc: str) -> bool:
    """是否为 IP、局域网主机名，或 TRUSTED_ORIGINS 里写明的地址。

    外部网页可以把自己的域名解析到 NAS（DNS 重绑定），此时 Origin 与 Host 一致，跨站检查拦不住，
    而设了密码后它拿不到登录 Cookie，所以只在没设密码时检查。
    """
    host = _host_name(netloc)
    try:
        ipaddress.ip_address(host.split("%", 1)[0])
        return True
    except ValueError:
        pass
    if "." not in host or host.endswith(_HOME_SUFFIXES):
        return bool(host)
    return host in {_host_name(origin.rpartition("://")[2]) for origin in _trusted_origins()}


def is_cross_site(headers: Headers) -> bool:
    """判断请求是否来自别的网站。

    浏览器对 HTTPS 和本机地址会带 Sec-Fetch-Site；局域网 HTTP 地址不带，改比对 Origin 与 Host。
    非浏览器客户端两者都没有，放行。自定义头 X-Requested-With 跨站时必须先过预检，可视为同源证明。
    """
    if headers.get("x-requested-with"):
        return False
    origin = headers.get("origin", "").strip().lower()
    if origin and origin.rstrip("/") in _trusted_origins():
        return False
    site = headers.get("sec-fetch-site", "").strip().lower()
    if site:
        return site not in {"same-origin", "none"}
    if not origin:
        return False
    try:
        source = urlsplit(origin).netloc
    except ValueError:
        return True
    hosts = {headers.get("host", "").lower(), headers.get("x-forwarded-host", "").split(",")[0].strip().lower()}
    return not source or source not in hosts


def add_security_headers(path: str, headers: MutableHeaders) -> None:
    headers["X-Content-Type-Options"] = "nosniff"
    headers.setdefault("Referrer-Policy", "same-origin")
    if headers.get("content-type", "").startswith("text/html"):
        headers["X-Frame-Options"] = "DENY"
    if path.startswith("/api/") or path in {"/status", "/save", "/save-quick", "/run-now"}:
        headers.setdefault("Cache-Control", "no-store")


class RequestGuard:
    """最外层 ASGI 中间件：拦截跨站写请求，限制请求体大小，补安全响应头。

    用纯 ASGI 实现，不缓冲响应，视频流和 Range 不受影响。
    """

    def __init__(self, app, max_body: int = 6 * 1024 * 1024, upload_paths: Optional[dict] = None):
        self.app = app
        self.max_body = max_body
        self.upload_paths = upload_paths or {}

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        headers = Headers(scope=scope)
        path = scope["path"]

        # 开放下载接口凭请求体里的 key 鉴权，不依赖登录态，允许脚本和浏览器扩展调用
        if (scope["method"] not in _SAFE_METHODS and not path.startswith("/api/open/")
                and is_cross_site(headers)):
            await self._reject(scope, receive, send, path, 403, "已拒绝来自其他网站的请求")
            return

        limit = self.upload_paths.get(path, self.max_body)
        length = headers.get("content-length", "")
        if length.isdecimal() and int(length) > limit:
            await self._reject(scope, receive, send, path, 413, "请求内容过大")
            return
        received = 0

        async def limited_receive():
            nonlocal received
            message = await receive()
            if message["type"] == "http.request":
                received += len(message.get("body", b""))
                if received > limit:
                    # 分块上传没有 Content-Length，只能边收边数
                    raise HTTPException(413, "请求内容过大")
            return message

        async def secured_send(message):
            if message["type"] == "http.response.start":
                add_security_headers(path, MutableHeaders(scope=message))
            await send(message)

        await self.app(scope, limited_receive, secured_send)

    async def _reject(self, scope, receive, send, path: str, status: int, text: str) -> None:
        body = {"detail": text} if path.startswith("/api/xtok/") else {"ok": False, "error": text}
        response = JSONResponse(body, status_code=status)
        add_security_headers(path, response.headers)
        await response(scope, receive, send)
