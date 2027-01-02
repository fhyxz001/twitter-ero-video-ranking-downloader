"""持久化状态库（SQLite）：下载任务、设备、后台会话、同步数据与服务设置。

数据库就是原来的 XTOK_TASK_DB，启动时按 user_version 逐级升级表结构；
只新增表和列，旧版本程序仍能打开升级后的库，便于回滚镜像。
"""
import json
import os
import secrets
import sqlite3
import threading
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator, Optional

from app.paths import TASK_DB_PATH

_V1 = """
CREATE TABLE IF NOT EXISTS jobs (
    video_id TEXT PRIMARY KEY, title TEXT NOT NULL, url TEXT NOT NULL,
    status TEXT NOT NULL, error TEXT NOT NULL DEFAULT '', path TEXT NOT NULL DEFAULT '',
    updated REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS submissions (
    request_id TEXT PRIMARY KEY, video_id TEXT NOT NULL
);
"""

_V2 = """
ALTER TABLE jobs ADD COLUMN source TEXT NOT NULL DEFAULT 'pektino';
ALTER TABLE jobs ADD COLUMN clip_id TEXT NOT NULL DEFAULT '';
ALTER TABLE jobs ADD COLUMN meta TEXT NOT NULL DEFAULT '{}';
ALTER TABLE jobs ADD COLUMN origin TEXT NOT NULL DEFAULT 'app';
ALTER TABLE jobs ADD COLUMN priority INTEGER NOT NULL DEFAULT 1;
ALTER TABLE jobs ADD COLUMN created REAL NOT NULL DEFAULT 0;
ALTER TABLE jobs ADD COLUMN size INTEGER;
ALTER TABLE jobs ADD COLUMN run TEXT NOT NULL DEFAULT '';
ALTER TABLE jobs ADD COLUMN part TEXT NOT NULL DEFAULT '';
UPDATE jobs SET created = updated;
CREATE INDEX idx_jobs_status ON jobs(status, priority, updated);
CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE devices (
    id TEXT PRIMARY KEY, name TEXT NOT NULL, platform TEXT NOT NULL,
    token_hash TEXT NOT NULL UNIQUE, created_at INTEGER NOT NULL, last_seen INTEGER
);
CREATE TABLE sessions (token_hash TEXT PRIMARY KEY, expires_at INTEGER NOT NULL);
CREATE TABLE sync (
    kind TEXT NOT NULL, key TEXT NOT NULL, updated_at INTEGER NOT NULL,
    deleted INTEGER NOT NULL DEFAULT 0, data TEXT NOT NULL DEFAULT '{}',
    seq INTEGER NOT NULL, device TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (kind, key)
);
CREATE UNIQUE INDEX idx_sync_seq ON sync(seq);
"""

MIGRATIONS = (_V1, _V2)


class StateDB:
    def __init__(self, path: Path = TASK_DB_PATH):
        self.path = Path(path)
        self._ready = False
        self._lock = threading.Lock()
        self._secret: Optional[bytes] = None

    def use(self, path: Path) -> None:
        """切换数据库位置（测试用）。"""
        self.path, self._ready, self._secret = Path(path), False, None

    @contextmanager
    def connect(self, write: bool = False) -> Iterator[sqlite3.Connection]:
        """打开连接；write=True 时整个代码块在一个立即写事务里，出错自动回滚。"""
        self.initialize()
        db = self._open()
        try:
            if write:
                db.execute("BEGIN IMMEDIATE")
            yield db
            if write:
                db.execute("COMMIT")
        except BaseException:
            if db.in_transaction:
                db.execute("ROLLBACK")
            raise
        finally:
            db.close()

    def _open(self) -> sqlite3.Connection:
        db = sqlite3.connect(self.path, timeout=10, isolation_level=None)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA synchronous=NORMAL")
        return db

    def initialize(self) -> None:
        if self._ready:
            return
        with self._lock:
            if self._ready:
                return
            self.path.parent.mkdir(parents=True, exist_ok=True)
            db = self._open()
            try:
                db.execute("PRAGMA journal_mode=WAL")
                version = db.execute("PRAGMA user_version").fetchone()[0]
                for number, script in enumerate(MIGRATIONS[version:], start=version + 1):
                    # executescript 会先提交，因此把整级升级放进同一个事务
                    db.executescript(f"BEGIN IMMEDIATE;\n{script}\nPRAGMA user_version={number};\nCOMMIT;")
            except BaseException:
                if db.in_transaction:
                    db.execute("ROLLBACK")
                raise
            finally:
                db.close()
            try:
                # 库里有签名密钥和令牌哈希，不给同机其他用户读
                os.chmod(self.path, 0o600)
            except OSError:
                pass
            self._ready = True

    # ── 键值设置 ──

    @staticmethod
    def read(db: sqlite3.Connection, key: str, default=None):
        """在已打开的连接里读设置，供需要和其他写入放进同一事务的场合使用。"""
        row = db.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
        return default if row is None else json.loads(row["value"])

    @staticmethod
    def write(db: sqlite3.Connection, key: str, value) -> None:
        if value is None:
            db.execute("DELETE FROM settings WHERE key=?", (key,))
        else:
            db.execute("INSERT OR REPLACE INTO settings VALUES (?,?)", (key, json.dumps(value, ensure_ascii=False)))

    def get(self, key: str, default=None):
        with self.connect() as db:
            return self.read(db, key, default)

    def set(self, key: str, value) -> None:
        with self.connect(write=True) as db:
            self.write(db, key, value)

    def secret(self) -> bytes:
        """签名链接与媒体标识共用的服务端密钥，首次使用时生成。"""
        if self._secret is None:
            with self.connect(write=True) as db:
                db.execute("INSERT OR IGNORE INTO settings VALUES ('secret', ?)", (json.dumps(secrets.token_hex(32)),))
                row = db.execute("SELECT value FROM settings WHERE key='secret'").fetchone()
            self._secret = bytes.fromhex(json.loads(row["value"]))
        return self._secret


state = StateDB()
