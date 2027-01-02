"""手机配对、设备令牌与签名链接。"""
import hashlib
import hmac
import os
import re
import secrets
import sqlite3
import threading
import time
from dataclasses import dataclass
from typing import Dict, List, Optional
from urllib.parse import urlencode

from app.state import state

PAIRING_SECONDS = 300
PAIRING_ATTEMPTS = 5
MAX_DEVICES = 50
ENV_DEVICE_ID = "env"

LINK_SECONDS = 6 * 3600
# 过期时刻按整点取整：同一小时内重复请求得到相同链接，播放器和图片缓存才能命中
LINK_BUCKET = 3600


@dataclass(frozen=True)
class Device:
    id: str
    name: str
    platform: str
    token_hash: str


class PairingError(Exception):
    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status = status


def _hash(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


# ── 环境变量令牌 ──

def env_token() -> str:
    """XTOK_API_TOKEN：至少 24 位 ASCII，否则视为未设置。"""
    token = os.getenv("XTOK_API_TOKEN", "").strip()
    return token if len(token) >= 24 and token.isascii() else ""


def _env_device() -> Optional[Device]:
    token = env_token()
    return Device(ENV_DEVICE_ID, "访问密钥", "", _hash(token)) if token else None


# ── 配对码 ──

class Pairing:
    """同一时间只有一个配对码，只存在内存里，重启即失效。"""

    def __init__(self, clock=time.time):
        self.clock = clock
        self._lock = threading.Lock()
        self._code = ""
        self._expires = 0
        self._failures = 0

    def create(self) -> Dict[str, object]:
        with self._lock:
            self._code = f"{secrets.randbelow(1_000_000):06d}"
            self._expires = int(self.clock()) + PAIRING_SECONDS
            self._failures = 0
            return {"code": self._code, "expires_at": self._expires}

    def cancel(self) -> None:
        with self._lock:
            self._code, self._expires = "", 0

    def _usable(self) -> bool:
        return bool(self._code) and self.clock() < self._expires and self._failures < PAIRING_ATTEMPTS

    def current(self) -> Optional[Dict[str, object]]:
        with self._lock:
            return {"code": self._code, "expires_at": self._expires} if self._usable() else None

    def consume(self, code: str) -> None:
        """校验并用掉配对码，失败抛 PairingError。"""
        with self._lock:
            if not self._code or self.clock() >= self._expires:
                raise PairingError(410, "没有有效的配对码，请在 NAS 网页后台重新生成")
            if self._failures >= PAIRING_ATTEMPTS:
                raise PairingError(429, "尝试次数过多，配对码已作废，请重新生成")
            if not hmac.compare_digest(code.encode("utf-8"), self._code.encode("ascii")):
                self._failures += 1
                if self._failures >= PAIRING_ATTEMPTS:
                    raise PairingError(429, "尝试次数过多，配对码已作废，请重新生成")
                raise PairingError(403, f"配对码错误，还可以再试 {PAIRING_ATTEMPTS - self._failures} 次")
            self._code, self._expires = "", 0


pairing = Pairing()


# ── 设备 ──

def _clean_name(value: str) -> str:
    return re.sub(r"[\x00-\x1f\x7f]+", " ", value).strip()[:60] or "未命名设备"


def register(name: str, platform: str) -> Dict[str, str]:
    """登记设备并返回令牌明文；明文只在这里出现一次。"""
    token = f"xt_{secrets.token_urlsafe(32)}"
    device_id = secrets.token_hex(6)
    with state.connect(write=True) as db:
        if db.execute("SELECT count(*) FROM devices").fetchone()[0] >= MAX_DEVICES:
            raise PairingError(429, f"已连接设备达到 {MAX_DEVICES} 台上限，请先在网页后台移除不用的设备")
        db.execute("INSERT INTO devices VALUES (?,?,?,?,?,NULL)",
                   (device_id, _clean_name(name), platform, _hash(token), int(time.time())))
    return {"token": token, "device_id": device_id}


def list_devices() -> List[dict]:
    with state.connect() as db:
        rows = db.execute("SELECT id, name, platform, created_at, last_seen FROM devices ORDER BY created_at DESC")
        return [dict(row) for row in rows]


def revoke(device_id: str) -> bool:
    with state.connect(write=True) as db:
        return db.execute("DELETE FROM devices WHERE id=?", (device_id,)).rowcount > 0


def find_device(device_id: str) -> Optional[Device]:
    if device_id == ENV_DEVICE_ID:
        return _env_device()
    with state.connect() as db:
        row = db.execute("SELECT id, name, platform, token_hash FROM devices WHERE id=?", (device_id,)).fetchone()
    return Device(**row) if row else None


def authenticate(token: str) -> Optional[Device]:
    """设备令牌与环境变量令牌同时有效，都用常量时间比较哈希。"""
    digest = _hash(token)
    env = _env_device()
    matched = env if env and hmac.compare_digest(digest, env.token_hash) else None
    now = int(time.time())
    with state.connect() as db:
        rows = db.execute("SELECT id, name, platform, token_hash, last_seen FROM devices").fetchall()
    for row in rows:
        if hmac.compare_digest(digest, row["token_hash"]):
            matched = Device(row["id"], row["name"], row["platform"], row["token_hash"])
            if now - (row["last_seen"] or 0) >= 60:
                _touch(row["id"], now)
    return matched


def _touch(device_id: str, now: int) -> None:
    try:
        with state.connect(write=True) as db:
            db.execute("UPDATE devices SET last_seen=? WHERE id=?", (now, device_id))
    except sqlite3.Error:
        pass


# ── 签名链接 ──

def _signature(resource: str, expires: int, device: Device) -> str:
    # 带上令牌哈希：吊销设备或更换环境变量令牌后，旧链接立即失效
    text = f"xtok-link-v1\n{resource}\n{expires}\n{device.id}\n{device.token_hash}"
    return hmac.new(state.secret(), text.encode("utf-8"), hashlib.sha256).hexdigest()


def sign_link(path: str, device: Device, **params: str) -> str:
    """生成自带 exp / d / sig 的相对链接，params 一并纳入签名。"""
    expires = (int(time.time()) + LINK_SECONDS + LINK_BUCKET - 1) // LINK_BUCKET * LINK_BUCKET
    resource = f"{path}?{urlencode(sorted(params.items()))}"
    query = {**params, "exp": str(expires), "d": device.id, "sig": _signature(resource, expires, device)}
    return f"{path}?{urlencode(query)}"


def verify_link(path: str, exp: str, device_id: str, sig: str, **params: str) -> Optional[Device]:
    """校验签名链接，有效时返回对应设备。"""
    if not re.fullmatch(r"[0-9]{1,12}", exp) or int(exp) <= time.time():
        return None
    device = find_device(device_id)
    if device is None:
        return None
    resource = f"{path}?{urlencode(sorted(params.items()))}"
    expected = _signature(resource, int(exp), device)
    return device if hmac.compare_digest(sig.encode("utf-8"), expected.encode("ascii")) else None
