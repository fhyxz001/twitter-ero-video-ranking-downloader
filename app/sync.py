"""跨设备同步（XTOK_API.md 第 6 节）：喜欢、播放进度、稍后再看、作者关注与屏蔽。

每条记录按 (kind, key) 唯一，updated_at 较新的生效；每次生效都分配新的 seq，
客户端凭 seq 游标增量拉取。网页后台以设备名 web 参与同步。

作者关注与屏蔽名单只存在这张表里，网页、定时下载和手机读的是同一份。
history.db 里旧的 authors 表只在首次启动时导入一次，之后不再读写。
"""
import json
import re
import sqlite3
import time
from typing import Dict, Iterable, List, Optional, Set, Tuple

from app.history import legacy_authors, normalize_handle
from app.media_rules import VIDEO_ID_RE, clean_text
from app.source_specs import ALLOWED_SOURCES
from app.state import state
from app.videos import clean_snapshot

VIDEO_KINDS = {"like", "progress", "later"}
KINDS = VIDEO_KINDS | {"author"}
MAX_CHANGES = 500
MAX_DATA_BYTES = 8 * 1024
MAX_CLOCK_SKEW = 300
WEB_DEVICE = "web"
RELATIONS = {"follow", "block"}
_HANDLE_RE = re.compile(r"[a-z0-9_]{1,30}")
_KEY24_RE = re.compile(r"[0-9a-f]{24}")
_LEGACY_IMPORTED = "sync_authors_seeded"


# ── 单条数据 ──

def _clean_author(key: str, payload: dict) -> dict:
    if not _HANDLE_RE.fullmatch(key):
        raise ValueError("无效的作者名")
    relation = payload.get("relation")
    if not isinstance(relation, str) or relation not in RELATIONS:
        raise ValueError("relation 仅支持 follow / block")
    handle = payload.get("handle")
    handle = handle.strip().lstrip("@") if isinstance(handle, str) else key
    return {"handle": handle if normalize_handle(handle) == key else key, "relation": relation}


def _clean_data(kind: str, key: str, data: object, deleted: bool) -> dict:
    """规整单条数据，格式不对时抛 ValueError。"""
    payload = data if isinstance(data, dict) else {}
    if len(json.dumps(payload, ensure_ascii=False).encode("utf-8", "surrogatepass")) > MAX_DATA_BYTES:
        raise ValueError("单条数据超过 8 KB")
    if kind == "author":
        if deleted and _HANDLE_RE.fullmatch(key):
            return {}
        return _clean_author(key, payload)
    if not VIDEO_ID_RE.fullmatch(key):
        raise ValueError("无效的视频编号")
    if deleted:
        return {}
    source = str(payload.get("source") or "").strip().lower()
    snapshot = clean_snapshot({**payload, "video_id": key, "source": source if source in ALLOWED_SOURCES else ""})
    if source not in ALLOWED_SOURCES:
        snapshot["source"] = None
    media_key = str(payload.get("media_key") or "")
    if _KEY24_RE.fullmatch(media_key):
        snapshot["media_key"] = media_key
    if kind == "progress":
        for name in ("position_ms", "duration_ms"):
            value = payload.get(name)
            valid = isinstance(value, (int, float)) and not isinstance(value, bool) and 0 <= value < 10**12
            snapshot[name] = int(value) if valid else 0
        snapshot["finished"] = payload.get("finished") is True
    return snapshot


def _parse_change(raw: object, now: int) -> Tuple[str, str, int, bool, object]:
    """逐条检查外层字段，返回 (kind, key, updated_at, deleted, data)。"""
    if not isinstance(raw, dict):
        raise ValueError("不是 JSON 对象")
    kind, key = raw.get("kind"), raw.get("key")
    if not isinstance(kind, str) or not isinstance(key, str) or len(key) > 200:
        raise ValueError("kind 和 key 必须是字符串")
    moment = raw.get("updated_at")
    if not isinstance(moment, (int, float)) or isinstance(moment, bool) or not 0 <= moment < 10**15:
        raise ValueError("updated_at 必须是 Unix 秒")
    moment = now if moment > now + MAX_CLOCK_SKEW else max(1, int(moment))
    return kind, normalize_handle(key) if kind == "author" else key, moment, raw.get("deleted") is True, raw.get("data")


# ── 读写 ──

def _row(db: sqlite3.Connection, kind: str, key: str) -> Optional[sqlite3.Row]:
    return db.execute("SELECT * FROM sync WHERE kind=? AND key=?", (kind, key)).fetchone()


def _write(db: sqlite3.Connection, kind: str, key: str, updated_at: int, deleted: bool, data: dict,
           device: str) -> bool:
    """较新的记录才写入，返回是否生效。"""
    row = _row(db, kind, key)
    if row is not None and row["updated_at"] >= updated_at:
        return False
    if kind == "author" and row is not None and not deleted:
        # 备注和首次添加时间只在网页上有，手机改关系时要保留
        previous = json.loads(row["data"])
        data = {**{name: previous[name] for name in ("note", "created_at") if name in previous}, **data}
    seq = db.execute("SELECT coalesce(max(seq), 0) + 1 FROM sync").fetchone()[0]
    db.execute("INSERT OR REPLACE INTO sync (kind, key, updated_at, deleted, data, seq, device) VALUES (?,?,?,?,?,?,?)",
               (kind, key, updated_at, int(deleted), json.dumps(data), seq, device))
    return True


def _public(row: sqlite3.Row) -> dict:
    data = json.loads(row["data"])
    if row["kind"] == "author":
        data = {name: data[name] for name in ("handle", "relation") if name in data}
    return {"kind": row["kind"], "key": row["key"], "updated_at": row["updated_at"],
            "deleted": bool(row["deleted"]), "data": data}


def _import_legacy_authors() -> None:
    """首次使用时导入 history.db 里的关注与屏蔽名单；导入和完成标记在同一个事务里。"""
    if state.get(_LEGACY_IMPORTED):
        return
    authors = legacy_authors()
    with state.connect(write=True) as db:
        for record in authors:
            key = normalize_handle(record["handle"])
            if not _HANDLE_RE.fullmatch(key) or record["relation"] not in RELATIONS:
                continue
            try:
                created = int(time.mktime(time.strptime(record["created_at"], "%Y-%m-%d %H:%M:%S")))
            except (ValueError, OverflowError):
                created = 1
            _write(db, "author", key, max(1, created), False, {
                "handle": record["display_handle"] or key, "relation": record["relation"],
                "note": record["note"] or "", "created_at": record["created_at"]}, WEB_DEVICE)
        db.execute("INSERT OR REPLACE INTO settings VALUES (?, 'true')", (_LEGACY_IMPORTED,))


def exchange(cursor: int, changes: Iterable[object], device: str, shared_device: bool = False) -> dict:
    """先写入客户端的变更，再返回 cursor 之后其他设备的变更。

    被更新的服务端记录覆盖的变更会连同服务端版本一起返回，让客户端纠正本地状态；
    它们也计入单次 500 条的上限。
    shared_device 用于多台手机共用环境变量令牌的情况：无法区分来源，返回全部变更。
    """
    _import_legacy_authors()
    now = int(time.time())
    pushed: Set[Tuple[str, str]] = set()
    stale: Dict[Tuple[str, str], None] = {}
    rejected: List[dict] = []
    with state.connect(write=True) as db:
        if cursor > db.execute("SELECT coalesce(max(seq), 0) FROM sync").fetchone()[0]:
            cursor = 0  # 服务端数据被重置过，让客户端从头拉取
        for raw in changes:
            try:
                kind, key, updated_at, deleted, data = _parse_change(raw, now)
                if kind not in KINDS:
                    continue
                clean = _clean_data(kind, key, data, deleted)
            except (ValueError, TypeError, OverflowError) as exc:
                # 单条数据有问题时跳过，不能让整次同步永远失败
                fields = raw if isinstance(raw, dict) else {}
                rejected.append({"kind": clean_text(fields.get("kind"))[:32], "key": clean_text(fields.get("key"))[:100],
                                 "error": str(exc)})
                continue
            if _write(db, kind, key, updated_at, deleted, clean, device):
                pushed.add((kind, key))
                stale.pop((kind, key), None)
            elif (kind, key) not in pushed:
                stale[(kind, key)] = None

        corrections = [_row(db, kind, key) for kind, key in stale]
        room = MAX_CHANGES - len(corrections)
        skip = set(stale) | (pushed if shared_device else set())
        rows: List[sqlite3.Row] = []
        has_more = False
        query = db.execute("SELECT * FROM sync WHERE seq > ? AND device != ? ORDER BY seq",
                           (cursor, "" if shared_device else device))
        for row in query:
            if (row["kind"], row["key"]) in skip:
                continue
            if len(rows) >= room:
                has_more = True
                break
            rows.append(row)
        query.close()
        if has_more:
            next_cursor = rows[-1]["seq"] if rows else cursor
        else:
            next_cursor = max(cursor, db.execute("SELECT coalesce(max(seq), 0) FROM sync").fetchone()[0])
    return {"cursor": next_cursor, "changes": [_public(row) for row in [*rows, *corrections]],
            "has_more": has_more, "rejected": rejected}


# ── 网页后台 ──

def put(kind: str, key: str, data: Optional[dict], device: str = WEB_DEVICE, extra: Optional[dict] = None) -> dict:
    """网页上的操作视为此刻发生；data 为 None 表示删除。extra 是不下发给手机的附加字段。"""
    deleted = data is None
    clean = {**_clean_data(kind, key, data, deleted), **(extra or {})}
    with state.connect(write=True) as db:
        row = _row(db, kind, key)
        if row is None and deleted:
            return clean
        # 手机时钟可能略快，保证网页的操作仍能生效
        moment = max(int(time.time()), row["updated_at"] + 1 if row else 0)
        _write(db, kind, key, moment, deleted, clean, device)
    return clean


def records(kind: str, limit: int = 500) -> List[dict]:
    """某一类未删除的记录，最近更新的在前。"""
    with state.connect() as db:
        rows = db.execute("SELECT * FROM sync WHERE kind=? AND deleted=0 ORDER BY updated_at DESC, seq DESC LIMIT ?",
                          (kind, limit)).fetchall()
    return [{**json.loads(row["data"]), "video_id": row["key"], "updated_at": row["updated_at"]} for row in rows]


def keys(kind: str) -> List[str]:
    with state.connect() as db:
        return [row["key"] for row in db.execute(
            "SELECT key FROM sync WHERE kind=? AND deleted=0 ORDER BY updated_at DESC", (kind,))]


# ── 作者关注与屏蔽 ──

def _author_view(key: str, data: dict, updated_at: int) -> dict:
    return {
        "handle": key,
        "display_handle": data.get("handle") or key,
        "relation": data["relation"],
        "note": data.get("note") or "",
        "created_at": data.get("created_at") or time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(updated_at)),
    }


def list_authors() -> Dict[str, List[dict]]:
    _import_legacy_authors()
    with state.connect() as db:
        rows = db.execute("SELECT * FROM sync WHERE kind='author' AND deleted=0").fetchall()
    authors = [_author_view(row["key"], json.loads(row["data"]), row["updated_at"]) for row in rows]
    authors.sort(key=lambda author: author["created_at"], reverse=True)
    return {"follows": [a for a in authors if a["relation"] == "follow"],
            "blocks": [a for a in authors if a["relation"] == "block"]}


def get_author_sets() -> Tuple[Set[str], Set[str]]:
    """(关注, 屏蔽) 的作者名集合。"""
    authors = list_authors()
    return {a["handle"] for a in authors["follows"]}, {a["handle"] for a in authors["blocks"]}


def set_author(handle: object, relation: str, note: str = "") -> Optional[dict]:
    """网页关注 / 屏蔽作者；relation 为 none 表示移除。"""
    _import_legacy_authors()
    display = str(handle or "").strip().lstrip("@")
    key = normalize_handle(display)
    if relation == "none":
        if _HANDLE_RE.fullmatch(key):
            put("author", key, None)
        return None
    with state.connect() as db:
        row = _row(db, "author", key)
    created = json.loads(row["data"]).get("created_at") if row and not row["deleted"] else None
    data = put("author", key, {"handle": display, "relation": relation}, extra={
        "note": str(note or "").strip()[:500], "created_at": created or time.strftime("%Y-%m-%d %H:%M:%S")})
    return _author_view(key, data, int(time.time()))
