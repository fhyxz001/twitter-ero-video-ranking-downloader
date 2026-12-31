"""Persistent, single-worker queue for the restricted Xtok integration."""
import os
import re
import sqlite3
import threading
import time
from contextlib import closing
from pathlib import Path
from urllib.parse import urljoin, urlsplit

import requests

from app.config import VIDEO_EXTS, get_current_config, resolve_download_root
from app.downloader import _write_sidecar_meta, build_proxies
from app.history import record_video_status
from app.logging_utils import append_log
from app.media_api import USER_AGENT

VIDEO_ID = re.compile(r"[A-Za-z0-9_-]{1,100}\Z")
MEDIA_HOSTS = {"video.twimg.com", "pektino.com", "www.pektino.com"}
MAX_VIDEO_BYTES = 2 * 1024**3
MAX_ACTIVE = 100
MAX_ATTEMPTS = 2


def media_url(value):
    if not value or len(value) > 2048 or any(c.isspace() for c in value) or "\\" in value:
        raise ValueError("首版只支持 Pektino 的 HTTPS MP4 直链")
    url = urlsplit(value)
    if (url.scheme != "https" or url.hostname not in MEDIA_HOSTS or url.username is not None
            or url.password is not None or url.port not in (None, 443) or url.fragment
            or not url.path.lower().endswith(".mp4")):
        raise ValueError("首版只支持 Pektino 的 HTTPS MP4 直链")
    return value


def _looks_like_mp4(data):
    return len(data) >= 12 and data[4:8] == b"ftyp"


def download_mp4(url, part, proxies):
    """Stream only allowlisted HTTPS MP4s; revalidate each redirect before connecting."""
    with requests.Session() as session:
        session.trust_env = False
        for _ in range(5):
            with session.get(media_url(url), stream=True, allow_redirects=False, timeout=(10, 30),
                             proxies=proxies, headers={"User-Agent": USER_AGENT}) as response:
                if response.is_redirect:
                    url = urljoin(url, response.headers["Location"])
                    continue
                if response.status_code != 200:
                    raise ValueError(f"视频源返回 HTTP {response.status_code}")
                content_length = response.headers.get("Content-Length", "")
                if content_length.isdecimal() and int(content_length) > MAX_VIDEO_BYTES:
                    raise ValueError("视频超过 2 GB 限制")
                chunks = iter(response.iter_content(chunk_size=256 * 1024))
                first = next(chunks, b"")
                if not _looks_like_mp4(first):
                    raise ValueError("视频源没有返回可播放的 MP4")
                size = len(first)
                with part.open("xb") as output:
                    output.write(first)
                    for chunk in chunks:
                        size += len(chunk)
                        if size > MAX_VIDEO_BYTES:
                            raise ValueError("视频超过 2 GB 限制")
                        output.write(chunk)
                if content_length.isdecimal() and not response.headers.get("Content-Encoding") and size != int(content_length):
                    raise ValueError("视频传输不完整，请重试")
                return
    raise ValueError("视频源重定向次数过多")


def file_in_root(path, root):
    candidate = Path(path)
    try:
        return not candidate.is_symlink() and candidate.resolve().parent == root.resolve() and candidate.is_file()
    except OSError:
        return False


class XtokQueue:
    def __init__(self, path, config=get_current_config, downloader=download_mp4):
        self.path = Path(path)
        self.config = config
        self.downloader = downloader
        self.wake = threading.Event()
        self.stopping = threading.Event()
        self.worker = None

    def connect(self):
        db = sqlite3.connect(self.path, timeout=10)
        db.row_factory = sqlite3.Row
        return db

    def initialize(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(self.connect()) as db, db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript("""
                CREATE TABLE IF NOT EXISTS jobs (
                    video_id TEXT PRIMARY KEY, title TEXT NOT NULL, url TEXT NOT NULL,
                    status TEXT NOT NULL, error TEXT NOT NULL DEFAULT '', path TEXT NOT NULL DEFAULT '',
                    updated REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS submissions (
                    request_id TEXT PRIMARY KEY, video_id TEXT NOT NULL
                );
            """)
            db.execute("UPDATE jobs SET status='pending' WHERE status='running'")

    def start(self):
        self.initialize()
        self.stopping.clear()
        self.worker = threading.Thread(target=self._work, name="xtok-download", daemon=True)
        self.worker.start()

    def stop(self):
        self.stopping.set()
        self.wake.set()

    def submit(self, request_id, video_id, title, url):
        if not VIDEO_ID.fullmatch(video_id):
            raise ValueError("无效的视频编号")
        url = media_url(url)
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            prior = db.execute("SELECT video_id FROM submissions WHERE request_id=?", (request_id,)).fetchone()
            if prior and prior["video_id"] != video_id:
                raise ValueError("请求编号与原任务不一致")
            job = db.execute("SELECT * FROM jobs WHERE video_id=?", (video_id,)).fetchone()
            root = resolve_download_root(self.config()["download_root"])
            needs_queue = not job or job["status"] == "failed" or (
                job["status"] == "success" and not file_in_root(job["path"], root)
            )
            if needs_queue and not prior:
                if db.execute("SELECT count(*) FROM jobs WHERE status IN ('pending','running')").fetchone()[0] >= MAX_ACTIVE:
                    raise OverflowError("NAS 下载队列已满，请稍后再试")
                db.execute("""INSERT INTO jobs (video_id,title,url,status,updated) VALUES (?,?,?,'pending',?)
                    ON CONFLICT(video_id) DO UPDATE SET title=excluded.title, url=excluded.url,
                    status='pending', error='', path='', updated=excluded.updated""",
                    (video_id, title.strip() or video_id, url, time.time()))
            db.execute("INSERT OR IGNORE INTO submissions VALUES (?,?)", (request_id, video_id))
            job = db.execute("SELECT * FROM jobs WHERE video_id=?", (video_id,)).fetchone()
        self.wake.set()
        return self.public(job, root)

    def list(self):
        with closing(self.connect()) as db:
            rows = db.execute("SELECT * FROM jobs ORDER BY status IN ('pending','running') DESC, updated DESC LIMIT 100").fetchall()
        root = resolve_download_root(self.config()["download_root"])
        return [self.public(row, root) for row in rows]

    @staticmethod
    def public(row, root):
        status, error = row["status"], row["error"]
        playable = status == "success" and file_in_root(row["path"], root)
        if status == "success" and not playable:
            status, error = "failed", "视频文件已移除或下载目录已更改"
        return {"id": row["video_id"], "title": row["title"], "status": status,
                "error": error, "playable": playable}

    def file(self, video_id):
        with closing(self.connect()) as db:
            row = db.execute("SELECT path FROM jobs WHERE video_id=? AND status='success'", (video_id,)).fetchone()
        root = resolve_download_root(self.config()["download_root"])
        return Path(row["path"]) if row and file_in_root(row["path"], root) else None

    def _claim(self):
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT * FROM jobs WHERE status='pending' ORDER BY updated LIMIT 1").fetchone()
            if row:
                db.execute("UPDATE jobs SET status='running', updated=? WHERE video_id=?", (time.time(), row["video_id"]))
        return row

    def run_one(self):
        row = self._claim()
        if not row:
            return False
        path, error = "", ""
        try:
            path = str(self._save(row))
        except ValueError as exc:
            error = str(exc)
        except requests.RequestException:
            error = "NAS 无法连通视频源，请检查容器网络或代理"
        except OSError:
            error = "NAS 无法写入下载目录，请检查空间、权限及文件系统"
        except Exception:
            error = "NAS 下载任务失败，请检查服务状态"
        with closing(self.connect()) as db, db:
            db.execute("UPDATE jobs SET status=?, error=?, path=?, updated=? WHERE video_id=?",
                       ("success" if path else "failed", error, path, time.time(), row["video_id"]))
        return True

    def _save(self, row):
        cfg = self.config()
        root = resolve_download_root(cfg["download_root"]).resolve()
        root.mkdir(parents=True, exist_ok=True)
        video_id = row["video_id"]
        for ext in sorted({*VIDEO_EXTS, ".webm", ".m4v"}):
            existing = root / (video_id + ext)
            if file_in_root(existing, root):
                return existing
        # A dedicated temp name cannot collide with the scheduler's part files.
        part = root / (".xtok-" + video_id + ".part")
        # On restart the single worker restarts this task from the beginning.
        part.unlink(missing_ok=True)
        target = root / (video_id + ".mp4")
        proxies = build_proxies(str(cfg.get("proxy") or "").strip())
        try:
            for attempt in range(MAX_ATTEMPTS):
                try:
                    self.downloader(row["url"], part, proxies)
                    break
                except requests.RequestException:
                    part.unlink(missing_ok=True)
                    if attempt + 1 == MAX_ATTEMPTS:
                        raise
            try:
                os.link(part, target)  # atomic publication without replacing an existing file
            except FileExistsError:
                if file_in_root(target, root):
                    return target
                raise
        finally:
            part.unlink(missing_ok=True)
        try:
            _write_sidecar_meta(root, video_id, {"title": row["title"], "source": "pektino"})
            record_video_status(video_id, "downloaded", title=row["title"], file_path=str(target))
        except Exception:
            append_log("Xtok 视频已保存，但未能写入下载历史")
        return target

    def _work(self):
        while not self.stopping.is_set():
            try:
                if self.run_one():
                    continue
            except Exception:
                # SQLite failures must not spin or terminate the background worker.
                pass
            self.wake.wait(2)
            self.wake.clear()
