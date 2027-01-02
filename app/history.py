"""SQLite 下载历史（零外部依赖，使用标准库 sqlite3）。

用途：
- 记录已下载 / 已删除 / 已忽略的视频 ID，防止手动删除后定时任务重复抓回。
- 作者关注与屏蔽名单已移到状态库（见 sync.py），这里的 authors 表只供首次导入。
"""
import sqlite3
import threading
import time
from contextlib import closing, contextmanager
from pathlib import Path
from typing import Dict, Iterable, Iterator, List, Optional, Set, Tuple

from app.media_rules import legacy_ids, safe_id
from app.migrate_history import migrate, target_counts
from app.paths import HISTORY_DB_PATH, LEGACY_HISTORY_DB_PATH

DB_PATH = HISTORY_DB_PATH
VIDEO_STATUSES = {"downloaded", "deleted", "ignored"}
_db_lock = threading.RLock()
_initialized_path: Optional[Path] = None


def _now_text() -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S")


@contextmanager
def _connect() -> Iterator[sqlite3.Connection]:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    # sqlite3 自带的 with 只管事务、不关连接，这里两样都做
    with closing(sqlite3.connect(str(DB_PATH), timeout=10, check_same_thread=False)) as conn, conn:
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        yield conn


def _adopt_legacy_db() -> None:
    """把旧版放在程序目录里的历史库搬进持久目录，原文件保留。

    失败时抛出异常而不是新建空库：空库会让下次启动误以为已经迁移过。
    """
    if DB_PATH == LEGACY_HISTORY_DB_PATH or not LEGACY_HISTORY_DB_PATH.is_file() or "videos" in target_counts(DB_PATH):
        return
    migrate(LEGACY_HISTORY_DB_PATH, DB_PATH)


def ensure_db() -> None:
    global _initialized_path
    with _db_lock:
        if _initialized_path == DB_PATH and DB_PATH.exists():
            return
        _adopt_legacy_db()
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
            columns = {row["name"] for row in conn.execute("PRAGMA table_info(videos)")}
            if "source" not in columns:
                conn.execute("ALTER TABLE videos ADD COLUMN source TEXT DEFAULT ''")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_videos_url_cd ON videos(url_cd) WHERE url_cd != ''")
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
    source: str = "",
) -> None:
    vid = str(video_id or "").strip()
    if not vid or status not in VIDEO_STATUSES:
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
                    source = CASE WHEN ? != '' THEN ? ELSE source END,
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
                    source, source,
                    now, vid,
                ),
            )
        else:
            conn.execute(
                """
                INSERT INTO videos (
                    id, status, title, tweet_url, tweet_account, author_url, url_cd,
                    file_path, duration, pv, favorite, posted_at, source, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    vid, status, title, tweet_url, tweet_account, author_url, url_cd,
                    file_path, duration, pv, favorite, posted_at, source, now, now,
                ),
            )


def mark_deleted(ids: Iterable[str], *, file_path: str = "", title: str = "", source: str = "") -> None:
    """把同一条视频的所有记录标记为已删除；一条记录都没有的 ID 会补上。"""
    wanted = [vid for vid in dict.fromkeys(str(i or "").strip() for i in ids) if vid]
    for vid in wanted:
        record_video_status(vid, "deleted", title=title, source=source)
    if file_path:
        with _db_lock, _connect() as conn:
            conn.execute("UPDATE videos SET status='deleted', updated_at=? WHERE file_path=? AND status='downloaded'",
                         (_now_text(), file_path))


def remove_video_record(video_id: str) -> bool:
    vid = str(video_id or "").strip()
    if not vid:
        return False
    ensure_db()
    with _db_lock, _connect() as conn:
        cur = conn.execute("DELETE FROM videos WHERE id = ?", (vid,))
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


def get_item_statuses(items: Iterable[dict]) -> Dict[str, str]:
    """按条目查历史状态，兼容旧版服务端用另一种规则生成的 ID。

    同一视频命中多条记录时以「已下载」优先，与 Android 端 HistorySnapshot 一致。
    """
    aliases: Dict[str, Set[str]] = {}
    by_url_cd: Dict[str, str] = {}
    for item in items:
        vid, url_cd = str(item.get("id") or ""), str(item.get("url_cd") or "")
        if not vid:
            continue
        aliases.setdefault(vid, {vid}).update(
            legacy_ids(vid, source=str(item.get("source") or ""), url_cd=url_cd, url=str(item.get("url") or "")))
        if url_cd:
            aliases[vid].add(url_cd)
        if url_cd and safe_id(url_cd) == vid:
            by_url_cd[url_cd] = vid
    found = get_status_map([alias for group in aliases.values() for alias in group])
    hits = {vid: {found[a] for a in group if a in found} for vid, group in aliases.items()}
    if by_url_cd:
        keys = list(by_url_cd)
        with _db_lock, _connect() as conn:
            for i in range(0, len(keys), 400):
                chunk = keys[i : i + 400]
                marks = ",".join("?" for _ in chunk)
                for row in conn.execute(f"SELECT url_cd, status FROM videos WHERE url_cd IN ({marks})", chunk):
                    hits[by_url_cd[row["url_cd"]]].add(str(row["status"]))
    order = ("downloaded", "deleted", "ignored")
    return {vid: next(s for s in order if s in group) for vid, group in hits.items() if group}


def list_history(
    *, status: Optional[str] = None, page: int = 1, page_size: int = 30
) -> Tuple[List[dict], int]:
    ensure_db()
    safe_page = max(1, int(page))
    safe_size = min(max(1, int(page_size)), 100)
    offset = (safe_page - 1) * safe_size
    where = ""
    params: List[object] = []
    if status in VIDEO_STATUSES:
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


# ── 旧版作者名单 ──

def legacy_authors() -> List[dict]:
    """旧版存在这里的关注与屏蔽名单，只供 sync.py 首次导入。"""
    ensure_db()
    with _db_lock, _connect() as conn:
        return [dict(row) for row in conn.execute("SELECT * FROM authors")]


def get_stats() -> dict:
    ensure_db()
    with _db_lock, _connect() as conn:
        counts = {"downloaded": 0, "deleted": 0, "ignored": 0}
        for row in conn.execute(
            "SELECT status, COUNT(*) AS cnt FROM videos GROUP BY status"
        ).fetchall():
            if row["status"] in counts:
                counts[row["status"]] = int(row["cnt"])
        return counts
