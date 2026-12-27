"""SQLite 下载历史与作者关注/屏蔽库（零外部依赖，使用标准库 sqlite3）。

用途：
- 记录已下载 / 已删除 / 已忽略的视频 ID，防止手动删除后定时任务重复抓回。
- 记录作者的关注（follow）与屏蔽（block）关系。
"""
import sqlite3
import threading
import time
from pathlib import Path
from typing import Dict, List, Optional, Set, Tuple

from app.paths import APP_DIR

DB_PATH = APP_DIR / "history.db"
_db_lock = threading.RLock()
_initialized_path: Optional[Path] = None


def _now_text() -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S")


def _connect() -> sqlite3.Connection:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(DB_PATH), timeout=10, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    return conn


def ensure_db() -> None:
    global _initialized_path
    with _db_lock:
        if _initialized_path == DB_PATH and DB_PATH.exists():
            return
        with _connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS videos (
                    id TEXT PRIMARY KEY,
                    status TEXT NOT NULL,
                    title TEXT DEFAULT '',
                    tweet_url TEXT DEFAULT '',
                    tweet_account TEXT DEFAULT '',
                    author_url TEXT DEFAULT '',
                    url_cd TEXT DEFAULT '',
                    file_path TEXT DEFAULT '',
                    duration INTEGER,
                    pv INTEGER,
                    favorite INTEGER,
                    posted_at TEXT DEFAULT '',
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_videos_status ON videos(status)
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS authors (
                    handle TEXT PRIMARY KEY,
                    display_handle TEXT DEFAULT '',
                    relation TEXT NOT NULL,
                    note TEXT DEFAULT '',
                    created_at TEXT NOT NULL
                )
                """
            )
            conn.commit()
        _initialized_path = DB_PATH


def normalize_handle(handle: object) -> str:
    return str(handle or "").strip().lstrip("@").lower()


# ── 视频历史 ──

def record_video_status(
    video_id: str,
    status: str,
    *,
    title: str = "",
    tweet_url: str = "",
    tweet_account: str = "",
    author_url: str = "",
    url_cd: str = "",
    file_path: str = "",
    duration: Optional[int] = None,
    pv: Optional[int] = None,
    favorite: Optional[int] = None,
    posted_at: str = "",
) -> None:
    vid = str(video_id or "").strip()
    if not vid or status not in {"downloaded", "deleted", "ignored"}:
        return
    ensure_db()
    now = _now_text()
    with _db_lock, _connect() as conn:
        existing = conn.execute("SELECT * FROM videos WHERE id = ?", (vid,)).fetchone()
        if existing:
            conn.execute(
                """
                UPDATE videos
                SET status = ?,
                    title = CASE WHEN ? != '' THEN ? ELSE title END,
                    tweet_url = CASE WHEN ? != '' THEN ? ELSE tweet_url END,
                    tweet_account = CASE WHEN ? != '' THEN ? ELSE tweet_account END,
                    author_url = CASE WHEN ? != '' THEN ? ELSE author_url END,
                    url_cd = CASE WHEN ? != '' THEN ? ELSE url_cd END,
                    file_path = CASE WHEN ? != '' THEN ? ELSE file_path END,
                    duration = COALESCE(?, duration),
                    pv = COALESCE(?, pv),
                    favorite = COALESCE(?, favorite),
                    posted_at = CASE WHEN ? != '' THEN ? ELSE posted_at END,
                    updated_at = ?
                WHERE id = ?
                """,
                (
                    status,
                    title, title,
                    tweet_url, tweet_url,
                    tweet_account, tweet_account,
                    author_url, author_url,
                    url_cd, url_cd,
                    file_path, file_path,
                    duration, pv, favorite,
                    posted_at, posted_at,
                    now, vid,
                ),
            )
        else:
            conn.execute(
                """
                INSERT INTO videos (
                    id, status, title, tweet_url, tweet_account, author_url, url_cd,
                    file_path, duration, pv, favorite, posted_at, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    vid, status, title, tweet_url, tweet_account, author_url, url_cd,
                    file_path, duration, pv, favorite, posted_at, now, now,
                ),
            )
        conn.commit()


def remove_video_record(video_id: str) -> bool:
    vid = str(video_id or "").strip()
    if not vid:
        return False
    ensure_db()
    with _db_lock, _connect() as conn:
        cur = conn.execute("DELETE FROM videos WHERE id = ?", (vid,))
        conn.commit()
        return cur.rowcount > 0


def get_status_map(video_ids: List[str]) -> Dict[str, str]:
    clean_ids = [str(v).strip() for v in video_ids if str(v).strip()]
    if not clean_ids:
        return {}
    ensure_db()
    result: Dict[str, str] = {}
    with _db_lock, _connect() as conn:
        for i in range(0, len(clean_ids), 400):
            chunk = clean_ids[i : i + 400]
            placeholders = ",".join("?" for _ in chunk)
            rows = conn.execute(
                f"SELECT id, status FROM videos WHERE id IN ({placeholders})",
                chunk,
            ).fetchall()
            for row in rows:
                result[str(row["id"])] = str(row["status"])
    return result


def get_video_status(video_id: str) -> Optional[str]:
    vid = str(video_id or "").strip()
    if not vid:
        return None
    ensure_db()
    with _db_lock, _connect() as conn:
        row = conn.execute("SELECT status FROM videos WHERE id = ?", (vid,)).fetchone()
        return str(row["status"]) if row else None


def list_history(
    *, status: Optional[str] = None, page: int = 1, page_size: int = 30
) -> Tuple[List[dict], int]:
    ensure_db()
    safe_page = max(1, int(page))
    safe_size = min(max(1, int(page_size)), 100)
    offset = (safe_page - 1) * safe_size
    where = ""
    params: List[object] = []
    if status in {"downloaded", "deleted", "ignored"}:
        where = "WHERE status = ?"
        params.append(status)

    with _db_lock, _connect() as conn:
        total = int(
            conn.execute(f"SELECT COUNT(*) AS cnt FROM videos {where}", params).fetchone()["cnt"]
        )
        rows = conn.execute(
            f"SELECT * FROM videos {where} ORDER BY updated_at DESC LIMIT ? OFFSET ?",
            [*params, safe_size, offset],
        ).fetchall()
        return [dict(row) for row in rows], total


# ── 作者关注 / 屏蔽 ──

def set_author_relation(handle: object, relation: str, note: str = "") -> Optional[dict]:
    norm = normalize_handle(handle)
    if not norm:
        return None
    display = str(handle or "").strip().lstrip("@")
    ensure_db()
    with _db_lock, _connect() as conn:
        if relation == "none":
            conn.execute("DELETE FROM authors WHERE handle = ?", (norm,))
            conn.commit()
            return None
        if relation not in {"follow", "block"}:
            return None
        now = _now_text()
        conn.execute(
            """
            INSERT INTO authors (handle, display_handle, relation, note, created_at)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(handle) DO UPDATE SET
                display_handle = excluded.display_handle,
                relation = excluded.relation,
                note = excluded.note
            """,
            (norm, display, relation, str(note or "").strip(), now),
        )
        conn.commit()
        return {
            "handle": norm,
            "display_handle": display,
            "relation": relation,
            "note": str(note or "").strip(),
            "created_at": now,
        }


def list_authors() -> Dict[str, List[dict]]:
    ensure_db()
    follows: List[dict] = []
    blocks: List[dict] = []
    with _db_lock, _connect() as conn:
        rows = conn.execute("SELECT * FROM authors ORDER BY created_at DESC").fetchall()
        for row in rows:
            item = dict(row)
            if item["relation"] == "follow":
                follows.append(item)
            elif item["relation"] == "block":
                blocks.append(item)
    return {"follows": follows, "blocks": blocks}


def get_author_sets() -> Tuple[Set[str], Set[str]]:
    data = list_authors()
    return (
        {x["handle"] for x in data["follows"]},
        {x["handle"] for x in data["blocks"]},
    )


def get_stats() -> dict:
    ensure_db()
    with _db_lock, _connect() as conn:
        counts = {"downloaded": 0, "deleted": 0, "ignored": 0}
        for row in conn.execute(
            "SELECT status, COUNT(*) AS cnt FROM videos GROUP BY status"
        ).fetchall():
            if row["status"] in counts:
                counts[row["status"]] = int(row["cnt"])
        follows, blocks = get_author_sets()
        return {
            **counts,
            "followed_authors": len(follows),
            "blocked_authors": len(blocks),
        }
