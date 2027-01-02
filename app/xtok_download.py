"""持久下载队列：手机派单、网页下载和定时任务共用。

任务存在状态库里，进程重启后自动恢复；进度只放内存，避免频繁写盘。

取消与保存互斥：下载完成后先经过「提交点」（_commit），再把文件放到正式位置。
提交点之前取消，文件绝不会出现；之后取消会被拒绝。领取、取消、提交都在 _state 锁内进行。
"""
import json
import re
import secrets
import sqlite3
import threading
import time
import uuid
from pathlib import Path
from typing import Callable, Dict, Iterable, List, Optional, Tuple

import requests

from app.config import ConfigBroken, ensure_usable, get_current_config, resolve_download_root
from app.history import get_item_statuses, mark_deleted, normalize_handle, record_video_status
from app.library import (
    META_SUFFIX,
    Entry,
    Library,
    library as shared_library,
    media_roots,
    mp4_duration,
    read_sidecar,
)
from app.logging_utils import append_log
from app.media_rules import VIDEO_ID_RE, legacy_ids, safe_id
from app.net import build_proxies
from app.poster import invalidate_scan_cache
from app.state import StateDB, state as shared_state
from app.sync import get_author_sets
from app.transfer import (
    Canceled,
    TransferError,
    looks_like_mp4,
    publish,
    save_cover,
    stream_to_file,
    video_policy,
    write_sidecar,
)
from app.videos import clean_download

MAX_ACTIVE = 300
MAX_BATCH = 100
MAX_CONCURRENCY = 3
DEFAULT_CONCURRENCY = 2
MAX_LISTED = 200
KEEP_FINISHED = 1000
KEEP_SUBMISSIONS = 5000
MAX_ATTEMPTS = 3
RETRY_DELAYS = (2.0, 5.0)

ACTIVE = ("pending", "running")
FINISHED = ("success", "failed", "canceled")
STATUSES = ACTIVE + FINISHED
MISSING_FILE = "视频文件已移除或下载目录已更改"
OFFLINE_ROOT = "NAS 下载目录暂时无法访问"

_HISTORY_REASONS = {
    "downloaded": "历史记录显示已下载过",
    "deleted": "这条视频之前被删除过",
    "ignored": "这条视频已标记为忽略",
    "blocked": "作者已被屏蔽",
}


class QueueFull(Exception):
    pass


class TaskConflict(Exception):
    """当前状态不允许这个操作。"""


class SkippedByHistory(ValueError):
    def __init__(self, code: str):
        super().__init__(_HISTORY_REASONS[code])
        self.code = code


class _Progress:
    """一次下载的实时进度与取消信号。"""

    def __init__(self, run: str):
        self.run = run
        self.canceled = threading.Event()
        self.committed = False  # 已过提交点，不能再取消
        self.received = 0
        self.total: Optional[int] = None
        self.speed = 0.0
        self._mark = (time.monotonic(), 0)

    def update(self, received: int, total: Optional[int]) -> None:
        now = time.monotonic()
        if received < self.received:
            self.speed, self._mark = 0.0, (now, received)
        self.received, self.total = received, total
        elapsed = now - self._mark[0]
        if elapsed >= 1.0:
            current = (received - self._mark[1]) / elapsed
            self.speed = current if not self.speed else self.speed * 0.6 + current * 0.4
            self._mark = (now, received)

    def current_speed(self) -> int:
        # 长时间没有新数据时显示 0，而不是停在最后一次的速度
        return 0 if time.monotonic() - self._mark[0] > 5 else int(self.speed)


def item_dir(root: Path, archive_mode: str, author: str) -> Path:
    """根据归档策略（flat / date / author）确定单条视频的保存目录。"""
    if archive_mode == "date":
        return root / time.strftime("%Y-%m-%d")
    if archive_mode == "author":
        return root / (re.sub(r"[^\w-]", "", author.strip().lstrip("@")) or "unknown")
    return root


class DownloadQueue:
    def __init__(
        self,
        db: StateDB = shared_state,
        library: Library = shared_library,
        fetch: Callable[..., int] = stream_to_file,
    ):
        self.db = db
        self.library = library
        self.fetch = fetch
        self.stopping = threading.Event()
        self._wake = threading.Condition()
        self._finished = threading.Condition()
        self._state = threading.RLock()
        self._running: Dict[str, _Progress] = {}
        self._checked_generation = -1
        self._workers: List[threading.Thread] = []

    # ── 生命周期 ──

    def recover(self) -> None:
        """进程重启后，把没下完的任务放回队列，并清掉它们的临时文件。

        path 与 size 是提交点留下的记录，要保留：视频可能已经落盘，只差封面和元数据。
        """
        self.db.initialize()
        with self.db.connect(write=True) as db:
            rows = db.execute("SELECT video_id, part FROM jobs WHERE part != '' OR status='running'").fetchall()
            db.execute("UPDATE jobs SET status='pending', part='', run='' WHERE status='running'")
            db.execute("UPDATE jobs SET part='' WHERE part != ''")
        root = resolve_download_root(get_current_config()["download_root"])
        for row in rows:
            self._drop_part(row["part"] or str(root / f".xtok-{row['video_id']}.part"))

    @staticmethod
    def _drop_part(text: str) -> None:
        part = Path(text)
        if part.name.startswith(".xtok-") and part.name.endswith(".part"):
            try:
                part.unlink(missing_ok=True)
            except OSError:
                pass

    def requeue_orphans(self) -> None:
        """数据库里是 running、却没有线程在处理的任务，放回队列重新执行。"""
        with self._state:
            with self.db.connect() as db:
                rows = db.execute("SELECT video_id, run, part FROM jobs WHERE status='running'").fetchall()
            lost = [row for row in rows if getattr(self._running.get(row["video_id"]), "run", None) != row["run"]]
            if not lost:
                return
            with self.db.connect(write=True) as db:
                for row in lost:
                    db.execute("UPDATE jobs SET status='pending', part='', run='' "
                               "WHERE video_id=? AND run=? AND status='running'", (row["video_id"], row["run"]))
        for row in lost:
            if row["part"]:
                self._drop_part(row["part"])
        append_log(f"{len(lost)} 条中断的下载任务已重新排队")

    def start(self) -> None:
        self.recover()
        self.stopping.clear()
        self._workers = [
            threading.Thread(target=self._work, args=(index,), name=f"download-{index}", daemon=True)
            for index in range(MAX_CONCURRENCY)
        ]
        for worker in self._workers:
            worker.start()

    def stop(self, timeout: float = 5.0) -> None:
        """停止工作线程。正在下载的任务保持 running，下次启动时恢复。"""
        self.stopping.set()
        for condition in (self._wake, self._finished):
            with condition:
                condition.notify_all()
        deadline = time.monotonic() + timeout
        for worker in self._workers:
            worker.join(max(0.0, deadline - time.monotonic()))

    @property
    def alive(self) -> bool:
        return not self.stopping.is_set() and any(worker.is_alive() for worker in self._workers)

    def concurrency(self) -> int:
        value = self.db.get("concurrency", DEFAULT_CONCURRENCY)
        return max(1, min(MAX_CONCURRENCY, value)) if isinstance(value, int) else DEFAULT_CONCURRENCY

    def set_concurrency(self, value: int) -> None:
        self.db.set("concurrency", value)
        self._notify()

    def _notify(self) -> None:
        with self._wake:
            self._wake.notify_all()

    # ── 提交 ──

    def submit(self, video: dict, *, request_id: str = "", origin: str = "app", force: bool = True) -> dict:
        """提交一条下载，返回任务对象。

        同一视频只有一个任务：进行中的直接返回；NAS 已有文件时记为成功；
        失败、取消或文件已丢失的重新排队。相同 request_id 的重放不会再次触发下载。
        """
        item = clean_download(video)
        video_id = item["video_id"]
        request_id = request_id or str(uuid.uuid4())
        entry = self._find(item)
        if entry is None and not force:
            self._check_history(item)

        now = time.time()
        with self.db.connect(write=True) as db:
            prior = db.execute("SELECT video_id FROM submissions WHERE request_id=?", (request_id,)).fetchone()
            if prior and prior["video_id"] != video_id:
                raise ValueError("请求编号与原任务不一致")
            job = db.execute("SELECT * FROM jobs WHERE video_id=?", (video_id,)).fetchone()
            replayed = prior is not None and job is not None
            if entry is not None and (job is None or job["status"] != "running"):
                if job is None or job["status"] != "success" or job["path"] != str(entry.path):
                    self._upsert(db, item, "success", origin, now, path=str(entry.path), size=entry.size)
            elif entry is None and not replayed and (job is None or job["status"] not in ACTIVE):
                if origin != "schedule":
                    self._check_capacity(db)
                self._upsert(db, item, "pending", origin, now)
            elif job is not None and job["status"] == "pending" and origin != "schedule":
                # 定时任务排的队，用户又亲自点了一次：提到前面
                db.execute("UPDATE jobs SET priority=1 WHERE video_id=?", (video_id,))
            db.execute("INSERT OR IGNORE INTO submissions (request_id, video_id) VALUES (?,?)", (request_id, video_id))
            job = db.execute("SELECT * FROM jobs WHERE video_id=?", (video_id,)).fetchone()
        self._notify()
        return self.public(job)

    def submit_many(self, videos: Iterable[dict], *, origin: str = "app", force: bool = True) -> List[dict]:
        """逐条提交，单条失败不影响其他。"""
        results = []
        for video in videos:
            video_id = str(video.get("video_id") or "")[:200]
            result = {"video_id": video_id, "ok": False, "task": None, "error": None, "code": None}
            try:
                result["task"] = self.submit(
                    video, request_id=str(video.get("request_id") or ""), origin=origin, force=force)
                result["ok"] = True
            except SkippedByHistory as exc:
                result["error"], result["code"] = str(exc), exc.code
            except QueueFull as exc:
                result["error"], result["code"] = str(exc), "queue_full"
            except ValueError as exc:
                result["error"], result["code"] = str(exc), "invalid"
            results.append(result)
        return results

    @staticmethod
    def _upsert(db: sqlite3.Connection, item: dict, status: str, origin: str, now: float,
                path: str = "", size: Optional[int] = None) -> None:
        db.execute(
            """INSERT INTO jobs (video_id,title,url,status,error,path,updated,source,clip_id,meta,origin,
                                 priority,created,size,run,part)
               VALUES (?,?,?,?,'',?,?,?,?,?,?,?,?,?,'','')
               ON CONFLICT(video_id) DO UPDATE SET
                   title=excluded.title, url=excluded.url, status=excluded.status, error='', path=excluded.path,
                   updated=excluded.updated, source=excluded.source, clip_id=excluded.clip_id, meta=excluded.meta,
                   origin=excluded.origin, priority=excluded.priority, created=excluded.created,
                   size=excluded.size, run='', part=''""",
            (item["video_id"], item["title"], item["url"], status, path, now, item["source"], item["clip_id"],
             json.dumps(item, ensure_ascii=False), origin, 0 if origin == "schedule" else 1, now, size),
        )

    @staticmethod
    def _check_capacity(db: sqlite3.Connection) -> None:
        """用户提交和重试共用的上限；定时任务（priority 0）不占名额。"""
        active = db.execute("SELECT count(*) FROM jobs WHERE status IN ('pending','running') AND priority > 0")
        if active.fetchone()[0] >= MAX_ACTIVE:
            raise QueueFull("NAS 下载队列已满，请稍后再试")

    def _find(self, item: dict) -> Optional[Entry]:
        return self.library.find(item["video_id"], source=item["source"], url_cd=item["url_cd"], url=item["url"])

    @staticmethod
    def _check_history(item: dict) -> None:
        probe = {"id": item["video_id"], "source": item["source"], "url_cd": item["url_cd"], "url": item["url"]}
        status = get_item_statuses([probe]).get(item["video_id"])
        if status:
            raise SkippedByHistory(status)
        if item["author"] and normalize_handle(item["author"]) in get_author_sets()[1]:
            raise SkippedByHistory("blocked")

    # ── 查询与操作 ──

    def _row(self, video_id: str) -> Optional[sqlite3.Row]:
        if not VIDEO_ID_RE.fullmatch(video_id):
            return None
        with self.db.connect() as db:
            return db.execute("SELECT * FROM jobs WHERE video_id=?", (video_id,)).fetchone()

    @staticmethod
    def _meta(row: sqlite3.Row) -> dict:
        try:
            return json.loads(row["meta"] or "{}")
        except ValueError:
            return {}

    def _entry(self, row: sqlite3.Row) -> Optional[Entry]:
        """任务对应的文件。展示、播放、删除都从这里查，旧 ID 存下的文件才能处处认得。"""
        return self.library.find(row["video_id"], source=row["source"], url_cd=self._meta(row).get("url_cd") or "",
                                 url=row["url"])

    def _reconcile(self, everything: bool = False) -> None:
        """文件被移走或放回来后更新任务状态，让列表、统计、清理和重试看到同一个结果。

        平时只核对会展示的那些；媒体库重新扫描之后才全部核对一遍。
        """
        generation = self.library.refresh()
        everything = everything or generation != self._checked_generation
        with self.db.connect() as db:
            rows = db.execute("SELECT * FROM jobs WHERE status='success' OR (status='failed' AND error=?) "
                              "ORDER BY updated DESC LIMIT ?",
                              (MISSING_FILE, -1 if everything else MAX_LISTED)).fetchall()
        changes = []
        for row in rows:
            entry = self._entry(row)
            if row["status"] == "success" and entry is None and self._really_missing(row["path"]):
                changes.append(("failed", MISSING_FILE, row["path"], None, row["video_id"], row["status"], row["run"]))
            elif row["status"] == "failed" and entry is not None:
                changes.append(("success", "", str(entry.path), entry.size, row["video_id"], row["status"], row["run"]))
        if changes:
            with self.db.connect(write=True) as db:
                db.executemany("UPDATE jobs SET status=?, error=?, path=?, size=? "
                               "WHERE video_id=? AND status=? AND run=?", changes)
        self._checked_generation = generation

    @staticmethod
    def _really_missing(path: str) -> bool:
        """媒体目录整个不可访问（例如挂载掉线）时不下结论，免得把所有任务都改成失败。"""
        try:
            return any(root.is_dir() for root in media_roots()) and not (path and Path(path).exists())
        except OSError:
            return False

    def public(self, row: sqlite3.Row) -> dict:
        """任务对象。cover_url / stream_url 由路由层按访问方式填写，has_cover 与 thumbnail 只供它使用。"""
        status, error, meta = row["status"], row["error"], self._meta(row)
        entry = self._entry(row) if status == "success" else None
        if status == "success" and entry is None:
            error = OFFLINE_ROOT  # 确认丢失的已由 _reconcile 改成 failed
        progress = self._running.get(row["video_id"]) if status == "running" else None
        received, total, speed = 0, None, None
        if progress is not None:
            received, total, speed = progress.received, progress.total, progress.current_speed()
        elif entry is not None:
            received = total = entry.size
        return {
            "id": row["video_id"],
            "title": row["title"],
            "source": row["source"],
            "author": meta.get("author") or "",
            "status": status,
            "error": error,
            "playable": entry is not None,
            "received": received,
            "total": total,
            "progress": round(received / total, 4) if total else None,
            "speed": speed,
            "size": entry.size if entry else None,
            "created_at": int(row["created"] or row["updated"]),
            "updated_at": int(row["updated"]),
            "origin": row["origin"],
            "media_key": entry.key if entry else None,
            "cover_url": None,
            "stream_url": None,
            "has_cover": entry is not None and entry.cover is not None,
            "thumbnail": meta.get("thumbnail") or "",
        }

    def list(self) -> Tuple[List[dict], Dict[str, int]]:
        self._reconcile()
        with self.db.connect() as db:
            db.execute("BEGIN")  # 列表与计数取自同一时刻，客户端据此决定是否停止轮询
            rows = db.execute(
                """SELECT * FROM jobs ORDER BY
                       CASE status WHEN 'running' THEN 0 WHEN 'pending' THEN 1 ELSE 2 END,
                       CASE WHEN status IN ('running','pending') THEN -priority END,
                       CASE WHEN status IN ('running','pending') THEN updated ELSE -updated END
                   LIMIT ?""", (MAX_LISTED,)).fetchall()
            counts = self._count(db)
            db.execute("COMMIT")
        return [self.public(row) for row in rows], counts

    def counts(self) -> Dict[str, int]:
        self._reconcile()
        with self.db.connect() as db:
            return self._count(db)

    @staticmethod
    def _count(db: sqlite3.Connection) -> Dict[str, int]:
        found = {r["status"]: r["n"] for r in db.execute("SELECT status, count(*) AS n FROM jobs GROUP BY status")}
        return {name: found.get(name, 0) for name in STATUSES}

    def get(self, video_id: str) -> Optional[dict]:
        row = self._row(video_id)
        if row is not None and row["status"] == "success" and self._entry(row) is None:
            self._reconcile()
            row = self._row(video_id)
        return self.public(row) if row else None

    def file(self, video_id: str) -> Optional[Entry]:
        row = self._row(video_id)
        return self._entry(row) if row is not None and row["status"] == "success" else None

    def cancel(self, video_id: str) -> Optional[dict]:
        """取消任务。已经过了提交点或已结束时抛 TaskConflict，绝不先答应再反悔。"""
        with self._state:
            progress = self._running.get(video_id)
            if progress is not None and progress.committed and not progress.canceled.is_set():
                raise TaskConflict("视频已下载完成，正在保存，无法取消")
            with self.db.connect(write=True) as db:
                changed = db.execute(
                    "UPDATE jobs SET status='canceled', error='', updated=? "
                    "WHERE video_id=? AND status IN ('pending','running')", (time.time(), video_id)).rowcount
            if changed and progress is not None:
                progress.canceled.set()
        task = self.get(video_id)
        if task is not None and not changed and task["status"] != "canceled":
            raise TaskConflict("任务已经结束，无法取消")
        self._announce()
        return task

    def retry(self, video_id: str) -> Optional[dict]:
        task = self.get(video_id)
        if task is None or task["status"] not in {"failed", "canceled"}:
            return task
        with self.db.connect(write=True) as db:
            row = db.execute("SELECT status FROM jobs WHERE video_id=?", (video_id,)).fetchone()
            if row is not None and row["status"] not in ACTIVE:
                self._check_capacity(db)
                db.execute("UPDATE jobs SET status='pending', error='', path='', size=NULL, updated=?, run='', "
                           "priority=1 WHERE video_id=?", (time.time(), video_id))
        self._notify()
        return self.get(video_id)

    def remove_video(self, entry: Entry) -> Tuple[List[str], List[str]]:
        """删除视频文件，并按同一条视频的所有 ID 清理任务和历史。返回 (删掉的, 保留的) 文件名。

        NAS 上还有另一份时只删这个文件：记成「已删除」会让发现页和定时任务误判。
        """
        path = str(entry.path)
        with self.db.connect() as db:
            jobs = [row["video_id"] for row in db.execute(
                "SELECT video_id FROM jobs WHERE path=? AND status NOT IN ('pending','running')", (path,))]
        removed, kept = self.library.delete(entry)
        if self.library.find(entry.id) is None:
            ids = [str(entry.meta.get("id") or ""), entry.path.stem, *jobs]
            if not entry.id.startswith("file_"):
                ids.append(entry.id)
            mark_deleted(ids, file_path=path, title=entry.title, source=entry.source)
            for video_id in jobs:
                try:
                    self.delete(video_id)
                except TaskConflict:
                    pass
        invalidate_scan_cache()
        return removed, kept

    def delete(self, video_id: str) -> bool:
        """删除任务记录，不动视频文件。"""
        with self.db.connect(write=True) as db:
            row = db.execute("SELECT status FROM jobs WHERE video_id=?", (video_id,)).fetchone()
            if row is None:
                return False
            if row["status"] in ACTIVE:
                raise TaskConflict("任务正在进行，请先取消")
            db.execute("DELETE FROM jobs WHERE video_id=?", (video_id,))
            db.execute("DELETE FROM submissions WHERE video_id=?", (video_id,))
        return True

    def clear(self, status: Optional[str] = None) -> int:
        self._reconcile(everything=True)
        wanted = (status,) if status else FINISHED
        marks = ",".join("?" for _ in wanted)
        with self.db.connect(write=True) as db:
            return db.execute(f"DELETE FROM jobs WHERE status IN ({marks})", wanted).rowcount

    def statuses(self, video_ids: Iterable[str]) -> Dict[str, str]:
        ids = list(video_ids)
        found: Dict[str, str] = {}
        with self.db.connect() as db:
            for start in range(0, len(ids), 400):
                chunk = ids[start:start + 400]
                marks = ",".join("?" for _ in chunk)
                found.update({r["video_id"]: r["status"] for r in db.execute(
                    f"SELECT video_id, status FROM jobs WHERE video_id IN ({marks})", chunk)})
        return found

    def wait_change(self, timeout: float) -> None:
        """等到有任务结束或超时，供定时任务跟踪进度。"""
        with self._finished:
            if not self.stopping.is_set():
                self._finished.wait(timeout)

    def _announce(self) -> None:
        with self._finished:
            self._finished.notify_all()

    # ── 执行 ──

    def _claim(self) -> Optional[sqlite3.Row]:
        """领取一条任务并登记进度；配置损坏时不领取，任务留在队列里等它修好。"""
        try:
            ensure_usable()
        except ConfigBroken:
            return None
        with self.db.connect() as db:
            if db.execute("SELECT 1 FROM jobs WHERE status='pending' LIMIT 1").fetchone() is None:
                return None
        run = secrets.token_hex(8)
        with self._state:
            with self.db.connect(write=True) as db:
                row = db.execute("SELECT video_id FROM jobs WHERE status='pending' "
                                 "ORDER BY priority DESC, updated LIMIT 1").fetchone()
                if row is None:
                    return None
                db.execute("UPDATE jobs SET status='running', run=?, updated=? WHERE video_id=?",
                           (run, time.time(), row["video_id"]))
                row = db.execute("SELECT * FROM jobs WHERE video_id=?", (row["video_id"],)).fetchone()
            self._running[row["video_id"]] = _Progress(run)
            return row

    def run_one(self) -> bool:
        """执行一条排队任务；队列为空时返回 False。"""
        row = self._claim()
        if row is None:
            return False
        video_id, run = row["video_id"], row["run"]
        progress = self._running[video_id]
        try:
            path, size, error = self._execute(row, progress)
            if path is not None:
                self._finish("UPDATE jobs SET status='success', error='', path=?, size=?, part='', updated=? "
                             "WHERE video_id=? AND run=? AND status='running'",
                             (str(path), size, time.time(), video_id, run))
            elif error:
                append_log(f"下载失败：{row['title']}（{video_id}）：{error}")
                self._finish("UPDATE jobs SET status='failed', error=?, path='', size=NULL, part='', updated=? "
                             "WHERE video_id=? AND run=? AND status='running'", (error, time.time(), video_id, run))
            # 两者都没有：已取消，或服务正在停止（保持 running，下次启动时恢复）
        finally:
            # 写完结果才注销，中途不会被误认为无人处理
            with self._state:
                if self._running.get(video_id) is progress:
                    del self._running[video_id]
        return True

    def _execute(self, row: sqlite3.Row, progress: _Progress) -> Tuple[Optional[Path], int, str]:
        """下载并保存，返回 (路径, 大小, 错误说明)。"""
        video_id = row["video_id"]
        try:
            path = self._save(row, progress)
            return path, path.stat().st_size, ""
        except Canceled:
            return None, 0, ""
        except requests.RequestException:
            return None, 0, "NAS 无法连通视频源，请检查容器网络或代理"
        except ValueError as exc:
            return None, 0, str(exc) or "下载失败"
        except OSError as exc:
            append_log(f"写入下载目录失败（{video_id}）：{exc}")
            return None, 0, "NAS 无法写入下载目录，请检查空间、权限及文件系统"
        except Exception as exc:
            append_log(f"下载任务异常（{video_id}）：{exc!r}")
            return None, 0, "NAS 下载任务失败，请查看后台日志"

    def _finish(self, sql: str, args: tuple) -> None:
        """写入任务结果。数据库暂时出错时一直重试，不能留下没有结果的任务。"""
        delay = 0.5
        while True:
            try:
                with self.db.connect(write=True) as db:
                    db.execute(sql, args)
                    db.execute(
                        """DELETE FROM jobs WHERE status IN ('success','failed','canceled') AND video_id NOT IN (
                               SELECT video_id FROM jobs WHERE status IN ('success','failed','canceled')
                               ORDER BY updated DESC LIMIT ?)""", (KEEP_FINISHED,))
                    db.execute("DELETE FROM submissions WHERE rowid <= (SELECT max(rowid) FROM submissions) - ?",
                               (KEEP_SUBMISSIONS,))
                break
            except sqlite3.Error as exc:
                append_log(f"无法保存下载结果，{delay:g} 秒后重试：{exc}")
                if self.stopping.wait(delay):
                    return
                delay = min(delay * 2, 30)
        self._announce()

    def _commit(self, row: sqlite3.Row, progress: _Progress, target: Optional[Path] = None, size: int = 0) -> None:
        """提交点：从这里开始不能再取消。先记下目标位置和大小，中断后据此认出自己写的文件。"""
        with self._state:
            if progress.canceled.is_set():
                raise Canceled()
            if target is not None:
                with self.db.connect(write=True) as db:
                    db.execute("UPDATE jobs SET path=?, size=? WHERE video_id=? AND run=?",
                               (str(target), size, row["video_id"], progress.run))
            progress.committed = True

    def _save(self, row: sqlite3.Row, progress: _Progress) -> Path:
        item = {**self._meta(row), "video_id": row["video_id"], "title": row["title"],
                "url": row["url"], "source": row["source"], "clip_id": row["clip_id"]}
        # 旧版本留下的任务没有这些字段，也顺便重新校验一遍地址
        item = clean_download(item)
        video_id = item["video_id"]
        cfg = ensure_usable()
        proxies = build_proxies(str(cfg.get("proxy") or ""))
        entry = self._find(item)
        if entry is not None:
            self._commit(row, progress)
            if row["path"] == str(entry.path) and row["size"] == entry.size:
                # 上次过了提交点后中断：文件是自己写的，把封面、元数据和历史补齐
                return self._complete(item, entry.path, proxies)
            return entry.path  # 别处放进来的文件，直接使用，不改动任何东西

        root = resolve_download_root(cfg["download_root"])
        directory = item_dir(root, str(cfg.get("archive_mode") or "flat"), item["author"])
        directory.mkdir(parents=True, exist_ok=True)
        target = directory / f"{video_id}.mp4"
        # 先看一眼目标位置，冲突时不必白下载
        existing = self._occupant(item, target, row)
        if existing is not None:
            self._commit(row, progress)
            return self.library.add(existing).path
        part = directory / f".xtok-{video_id}-{progress.run}.part"
        with self.db.connect(write=True) as db:
            db.execute("UPDATE jobs SET part=? WHERE video_id=? AND run=?", (str(part), video_id, progress.run))

        try:
            size = self._transfer(item, part, progress, proxies)
            self._occupant(item, target, row)
            self._commit(row, progress, target, size)
            try:
                publish(part, target)
            except FileExistsError:
                # 下载途中有人放进了同名文件：是同一条视频就用它，不是则报冲突
                return self.library.add(self._occupant(item, target, row) or target).path
        finally:
            part.unlink(missing_ok=True)
        return self._complete(item, target, proxies)

    def _occupant(self, item: dict, target: Path, row: sqlite3.Row) -> Optional[Path]:
        """目标位置已有的同一条视频；空着返回 None，被别的视频占用时抛 TransferError。

        只读不写：无法确认是同一条视频时宁可报冲突，也不动用户的文件。
        """
        conflict = TransferError(f"下载目录里已有同名文件 {target.stem}，但不是这条视频，请移走或改名后重试")
        owner = str(read_sidecar(target.with_name(target.stem + META_SUFFIX)).get("id") or "")
        known = {item["video_id"], *legacy_ids(
            item["video_id"], source=item["source"], url_cd=item["url_cd"], url=item["url"])}
        if owner and owner not in known and safe_id(owner) not in known:
            raise conflict
        if not target.exists():
            return None
        if target.is_file() and target.stat().st_size > 0:
            return target
        if target.is_file() and row["path"] == str(target):
            target.unlink()  # 上次发布时留下的空占位文件
            return None
        raise conflict

    def _complete(self, item: dict, target: Path, proxies) -> Path:
        """自己写入的视频落盘之后的收尾：封面、元数据、索引和历史。可以重复执行。"""
        if item["duration"] is None:
            item["duration"] = mp4_duration(target)
        if item["thumbnail"]:
            save_cover(item["thumbnail"], target, proxies)
        write_sidecar(target, item)
        entry = self.library.add(target)
        self._record(item, target)
        invalidate_scan_cache()
        append_log(f"下载完成：{target.parent.name}/{target.name}")
        return entry.path

    def _transfer(self, item: dict, part: Path, progress: _Progress, proxies) -> int:
        def should_stop() -> bool:
            return progress.canceled.is_set() or self.stopping.is_set()

        for attempt in range(1, MAX_ATTEMPTS + 1):
            if should_stop():
                raise Canceled()
            try:
                return self.fetch(item["url"], part, policy=video_policy(item["source"]), proxies=proxies,
                                  sniff=looks_like_mp4, on_progress=progress.update, should_stop=should_stop)
            except (requests.RequestException, TransferError) as exc:
                if should_stop():
                    raise Canceled() from exc
                if attempt == MAX_ATTEMPTS or (isinstance(exc, TransferError) and not exc.retryable):
                    raise
            progress.update(0, None)
            resume_at = time.monotonic() + RETRY_DELAYS[attempt - 1]
            while time.monotonic() < resume_at and not should_stop():
                time.sleep(0.1)
        raise Canceled()

    @staticmethod
    def _record(item: dict, target: Path) -> None:
        try:
            record_video_status(
                item["video_id"], "downloaded", title=item["title"], tweet_url=item["source_url"],
                tweet_account=item["author"], author_url=item["author_url"], url_cd=item["url_cd"],
                file_path=str(target), duration=item["duration"], pv=item["play_count"],
                favorite=item["favorite_count"], posted_at=item["posted_at"], source=item["source"])
        except sqlite3.Error:
            append_log("视频已保存，但未能写入下载历史")

    def _work(self, index: int) -> None:
        while not self.stopping.is_set():
            try:
                if index == 0:
                    self.requeue_orphans()
                if index < self.concurrency() and self.run_one():
                    continue
            except Exception as exc:
                # 数据库暂时不可用时不能空转，也不能让工作线程退出
                append_log(f"下载队列异常，稍后重试：{exc}")
                self.stopping.wait(5)
            with self._wake:
                if not self.stopping.is_set():
                    self._wake.wait(15)


INTERNAL_FIELDS = {"has_cover", "thumbnail"}

queue = DownloadQueue()
