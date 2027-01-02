"""NAS 媒体库索引：扫描下载目录与本地视频目录，按不透明的 key 或视频 ID 反查文件。

索引只在内存里，60 秒过期后重扫；本程序自己的下载和删除会立即增量更新。
对外只暴露 key，接口永远不接收路径。
"""
import hashlib
import hmac
import json
import os
import random
import re
import shutil
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Dict, Iterable, List, Optional, Tuple

from app.config import IMAGE_EXTS, POSTER_VIDEO_EXTS, get_current_config, resolve_download_root, resolve_poster_root
from app.media_rules import VIDEO_ID_RE, legacy_ids, safe_http_url, safe_id
from app.state import state

SCAN_TTL_SECONDS = 60.0
RESCAN_ON_MISS_SECONDS = 3.0
MAX_DEPTH = 6
META_SUFFIX = ".meta.json"
MAX_META_BYTES = 64 * 1024
# 群晖、威联通等系统生成的索引和回收站目录，里面不是用户的视频
SKIP_DIRS = {"@eadir", "#recycle", "@recycle", "@recently-snapshot", "$recycle.bin", "lost+found",
             "system volume information"}

# 首次按时长排序时，当场读文件头的时间上限；读不完的转到后台继续
DURATION_BUDGET_SECONDS = 2.0

LIBRARY_SORTS = {"added_desc", "added_asc", "name_asc", "size_desc", "duration_desc", "random"}


def is_skipped_dir(name: str) -> bool:
    return name.startswith(".") or name.lower() in SKIP_DIRS


@dataclass(frozen=True)
class Entry:
    key: str
    id: str
    path: Path
    size: int
    mtime: float
    cover: Optional[Path]
    meta: dict = field(repr=False)

    @property
    def source(self) -> str:
        return str(self.meta.get("source") or "")

    @property
    def title(self) -> str:
        return str(self.meta.get("title") or "") or self.path.stem

    @property
    def author(self) -> str:
        return str(self.meta.get("tweet_account") or "")

    @property
    def source_url(self) -> str:
        return safe_http_url(self.meta.get("tweet_url"))

    @property
    def duration(self) -> Optional[int]:
        value = self.meta.get("duration")
        if isinstance(value, (int, float)) and not isinstance(value, bool) and value > 0:
            return int(value)
        return None


def pick_cover(candidates: Iterable[Path]) -> Optional[Path]:
    """同名图片有多张时取最近修改的一张，替换封面后新图才会生效。"""
    found = list(candidates)
    if len(found) < 2:
        return found[0] if found else None
    try:
        return max(found, key=lambda path: (path.stat().st_mtime_ns, path.name))
    except OSError:
        return found[0]


def read_sidecar(path: Path) -> dict:
    """读取同名 .meta.json，缺失或损坏时返回空字典。"""
    try:
        if path.stat().st_size > MAX_META_BYTES:
            return {}
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError, RecursionError):
        return {}


def media_roots(cfg: Optional[dict] = None) -> List[Path]:
    """下载目录与本地视频目录，互相包含时只保留外层。"""
    cfg = cfg or get_current_config()
    roots: List[Path] = []
    for root in (resolve_download_root(cfg["download_root"]), resolve_poster_root(cfg)):
        if any(root.is_relative_to(known) for known in roots):
            continue
        roots = [known for known in roots if not known.is_relative_to(root)] + [root]
    return roots


class Library:
    def __init__(self, roots: Callable[[], List[Path]] = media_roots):
        self.roots = roots
        self._lock = threading.RLock()
        self._entries: Dict[str, Entry] = {}
        self._ids: Dict[str, str] = {}
        self._url_cds: Dict[str, str] = {}
        self._names: Dict[str, str] = {}
        self._metas: Dict[str, Tuple[int, int, dict]] = {}
        self._durations: Dict[str, Tuple[int, Optional[int]]] = {}
        self._expires = 0.0
        self._scanned_at = float("-inf")
        self._shuffle: Dict[str, int] = {}
        self._measuring = threading.Lock()
        # 每次重扫或失效都加一，供任务队列判断要不要重新核对文件
        self.generation = 0

    # ── 扫描 ──

    @staticmethod
    def key_for(path: Path) -> str:
        text = os.path.normcase(str(path))
        return hmac.new(state.secret(), b"media:" + text.encode("utf-8", "surrogateescape"),
                        hashlib.sha256).hexdigest()[:24]

    def _read_meta(self, path: Path) -> dict:
        try:
            info = path.stat()
        except OSError:
            return {}
        cached = self._metas.get(str(path))
        if cached and cached[:2] == (info.st_mtime_ns, info.st_size):
            return cached[2]
        meta = read_sidecar(path)
        self._metas[str(path)] = (info.st_mtime_ns, info.st_size, meta)
        return meta

    def _entry(self, path: Path, size: int, mtime: float, cover: Optional[Path], has_meta: bool) -> Entry:
        meta = self._read_meta(path.with_name(path.stem + META_SUFFIX)) if has_meta else {}
        key = self.key_for(path)
        video_id = str(meta.get("id") or "")
        if video_id and not VIDEO_ID_RE.fullmatch(video_id):
            # 旧版保存的 ID 可能含空格或 %20；对外给合法的写法，判重靠下面的原始文件名
            video_id = safe_id(video_id)
        elif not video_id:
            # 手动放入的文件名不一定能当 ID，此时用 key 派生一个稳定且合法的
            video_id = path.stem if VIDEO_ID_RE.fullmatch(path.stem) else f"file_{key}"
        return Entry(key, video_id, path, size, mtime, cover, meta)

    def _scan_dir(self, directory: Path, depth: int, found: List[Entry]) -> None:
        videos: List[os.DirEntry] = []
        covers: Dict[str, List[Path]] = {}
        metas = set()
        subdirs: List[Path] = []
        try:
            with os.scandir(directory) as entries:
                for item in entries:
                    try:
                        if item.is_symlink():
                            continue
                        if item.is_dir():
                            if depth < MAX_DEPTH and not is_skipped_dir(item.name):
                                subdirs.append(Path(item.path))
                            continue
                    except OSError:
                        continue
                    if item.name.startswith("."):
                        continue
                    stem, ext = os.path.splitext(item.name)
                    ext = ext.lower()
                    if ext in POSTER_VIDEO_EXTS:
                        videos.append(item)
                    elif ext in IMAGE_EXTS:
                        covers.setdefault(stem, []).append(Path(item.path))
                    elif item.name.endswith(META_SUFFIX):
                        metas.add(item.name[:-len(META_SUFFIX)])
        except OSError:
            return
        for item in videos:
            try:
                info = item.stat()
            except OSError:
                continue
            if info.st_size <= 0:
                continue
            path = Path(item.path)
            found.append(self._entry(path, info.st_size, info.st_mtime, pick_cover(covers.get(path.stem, ())),
                                     path.stem in metas))
        for subdir in subdirs:
            self._scan_dir(subdir, depth + 1, found)

    def _index(self, entry: Entry) -> None:
        self._entries[entry.key] = entry
        self._ids[entry.id] = entry.key
        # 旧版给缺 id 的 Pektino 条目另起了 ID，靠元数据里的 url_cd 认出来
        url_cd = str(entry.meta.get("url_cd") or "")
        if url_cd and entry.source in {"", "pektino"}:
            self._url_cds[safe_id(url_cd)] = entry.key
        if entry.id != entry.path.stem:
            # 旧 ID 就是当时的文件名
            self._names[entry.path.stem] = entry.key

    def _ensure(self) -> None:
        # 任务列表轮询时每条都会走到这里，未过期时不能再做任何磁盘操作；
        # 网页修改目录后会主动调用 invalidate
        if time.monotonic() < self._expires:
            return
        found: List[Entry] = []
        for root in self.roots():
            self._scan_dir(root, 0, found)
        self._entries, self._ids, self._url_cds, self._names = {}, {}, {}, {}
        # 同一 ID 有多份时，以最新的一份为准
        for entry in sorted(found, key=lambda e: e.mtime):
            self._index(entry)
        alive = {str(e.path.with_name(e.path.stem + META_SUFFIX)) for e in found}
        self._metas = {path: value for path, value in self._metas.items() if path in alive}
        self._durations = {key: value for key, value in self._durations.items() if key in self._entries}
        self.generation += 1
        self._scanned_at = time.monotonic()
        self._expires = self._scanned_at + SCAN_TTL_SECONDS

    def invalidate(self) -> None:
        with self._lock:
            self._expires = 0.0

    def refresh(self) -> int:
        """过期时重扫，返回当前的扫描代次。"""
        with self._lock:
            self._ensure()
            return self.generation

    def add(self, path: Path) -> Entry:
        """登记刚下载好的文件，免去整库重扫。"""
        info = path.stat()
        cover = pick_cover(c for c in (path.with_suffix(ext) for ext in sorted(IMAGE_EXTS)) if c.is_file())
        with self._lock:
            entry = self._entry(path, info.st_size, info.st_mtime, cover, True)
            self._index(entry)
            return entry

    # ── 查询 ──

    def get(self, key: str) -> Optional[Entry]:
        """按 key 取条目；文件已被移走时返回 None。"""
        with self._lock:
            self._ensure()
            entry = self._entries.get(key)
            if entry is None and time.monotonic() - self._scanned_at > RESCAN_ON_MISS_SECONDS:
                # 可能是刚放进来的文件，补扫一次
                self._expires = 0.0
                self._ensure()
                entry = self._entries.get(key)
        if entry is None or not entry.path.is_file():
            return None
        return entry

    def entry_at(self, path: Path) -> Optional[Entry]:
        """按路径取已收录的条目，供已经知道路径的内部调用使用。"""
        with self._lock:
            self._ensure()
            return self._entries.get(self.key_for(path))

    def find(self, video_id: str, *, source: str = "", url_cd: str = "", url: str = "") -> Optional[Entry]:
        """按视频 ID 查找，兼容旧版规则生成的 ID。"""
        with self._lock:
            self._ensure()
            key = self._ids.get(video_id) or self._url_cds.get(video_id)
            if key is None:
                aliases = legacy_ids(video_id, source=source, url_cd=url_cd, url=url)
                key = next((found for a in aliases if (found := self._ids.get(a) or self._names.get(a))), None)
        return self.get(key) if key else None

    def existing(self, ids: Iterable[str]) -> Dict[str, str]:
        found = {}
        for video_id in ids:
            entry = self.find(video_id)
            if entry is not None:
                found[video_id] = entry.key
        return found

    def entries(self) -> List[Entry]:
        with self._lock:
            self._ensure()
            return list(self._entries.values())

    def totals(self) -> Dict[str, int]:
        entries = self.entries()
        return {"count": len(entries), "size": sum(e.size for e in entries)}

    def _measure_all(self, entries: List[Entry]) -> None:
        """补齐缺少的时长，排序才不会随着浏览而变化。文件太多时剩余部分转到后台。"""
        pending = [e for e in entries if not self._measured(e)]
        deadline = time.monotonic() + DURATION_BUDGET_SECONDS
        while pending and time.monotonic() < deadline:
            self.duration(pending.pop())
        if pending and self._measuring.acquire(blocking=False):
            def finish() -> None:
                try:
                    for entry in pending:
                        self.duration(entry)
                finally:
                    self._measuring.release()
            threading.Thread(target=finish, name="library-durations", daemon=True).start()

    def _measured(self, entry: Entry) -> bool:
        """时长已经读过，且文件之后没有变化。"""
        cached = self._durations.get(entry.key)
        return entry.duration is not None or (cached is not None and cached[0] == entry.size)

    def _known_duration(self, entry: Entry) -> Optional[int]:
        if entry.duration is not None or not self._measured(entry):
            return entry.duration
        return self._durations[entry.key][1]

    def duration(self, entry: Entry) -> Optional[int]:
        """时长优先取元数据，没有时读 MP4 文件头并记住结果。"""
        if not self._measured(entry):
            self._durations[entry.key] = (entry.size, mp4_duration(entry.path))
        return self._known_duration(entry)

    def search(self, *, q: str = "", sort: str = "added_desc", source: str = "", author: str = "",
               page: int = 1, page_size: int = 30, viewer: str = "") -> Tuple[List[Entry], int]:
        """筛选、排序并分页，返回 (本页条目, 总数)。viewer 用于让随机排序在翻页时保持稳定。"""
        entries = self.entries()
        words = q.lower().split()
        if words:
            entries = [e for e in entries
                       if all(w in f"{e.title}\n{e.author}\n{e.id}\n{e.path.stem}".lower() for w in words)]
        if source:
            entries = [e for e in entries if e.source == source]
        if author:
            wanted = author.strip().lstrip("@").lower()
            entries = [e for e in entries if e.author.lower() == wanted]

        if sort == "random":
            if page <= 1 or viewer not in self._shuffle:
                self._shuffle[viewer] = random.getrandbits(32)
            seed = self._shuffle[viewer]
            entries.sort(key=lambda e: hashlib.md5(f"{seed}:{e.key}".encode()).digest())
        elif sort == "added_asc":
            entries.sort(key=lambda e: (e.mtime, e.key))
        elif sort == "name_asc":
            entries.sort(key=lambda e: (e.title.lower(), e.key))
        elif sort == "size_desc":
            entries.sort(key=lambda e: (-e.size, e.key))
        elif sort == "duration_desc":
            self._measure_all(entries)
            entries.sort(key=lambda e: (-(self._known_duration(e) or 0), e.key))
        else:
            entries.sort(key=lambda e: (-e.mtime, e.key))
        start = (page - 1) * page_size
        return entries[start:start + page_size], len(entries)

    # ── 删除 ──

    def delete(self, entry: Entry) -> Tuple[List[str], List[str]]:
        """删除一个视频，以及只属于它的封面和元数据。返回 (删掉的, 保留的) 文件名。

        同目录还有同名不同扩展名的视频时，封面和元数据是共用的，必须保留。
        """
        path = entry.path
        companions = [c for c in (entry.cover, path.with_name(path.stem + META_SUFFIX)) if c and c.is_file()]
        path.unlink()
        removed, kept = [path.name], []
        shared = any(p.stem == path.stem and p.suffix.lower() in POSTER_VIDEO_EXTS for p in path.parent.iterdir())
        for companion in companions:
            try:
                if shared:
                    kept.append(companion.name)
                else:
                    companion.unlink()
                    removed.append(companion.name)
            except OSError:
                kept.append(companion.name)
        self.invalidate()
        return removed, kept


def disk_usage(cfg: Optional[dict] = None) -> Dict[str, Optional[int]]:
    """下载目录所在磁盘的剩余与总空间；目录尚未创建时看最近的上级目录。"""
    path = resolve_download_root((cfg or get_current_config())["download_root"])
    while not path.exists() and path != path.parent:
        path = path.parent
    try:
        usage = shutil.disk_usage(path)
    except OSError:
        return {"free": None, "total": None}
    return {"free": usage.free, "total": usage.total}


# ── MP4 时长 ──

_BOX_TYPE_RE = re.compile(rb"[\x20-\x7e\xa9]{4}")


def mp4_duration(path: Path) -> Optional[int]:
    """从 moov/mvhd 读取时长（秒）；不是 MP4 或结构异常时返回 None。"""
    try:
        with path.open("rb") as file:
            end = file.seek(0, os.SEEK_END)
            moov = _find_box(file, 0, end, b"moov")
            mvhd = _find_box(file, *moov, b"mvhd") if moov else None
            if not mvhd:
                return None
            file.seek(mvhd[0])
            data = file.read(32)
            if data[0] == 1:
                scale, length = int.from_bytes(data[20:24], "big"), int.from_bytes(data[24:32], "big")
            else:
                scale, length = int.from_bytes(data[12:16], "big"), int.from_bytes(data[16:20], "big")
            seconds = length / scale if scale else 0
            return max(1, int(seconds + 0.5)) if 0 < seconds < 7 * 86400 else None
    except (OSError, IndexError):
        return None


def _find_box(file, start: int, end: int, wanted: bytes) -> Optional[Tuple[int, int]]:
    """在 [start, end) 内顺序查找指定 box，返回其内容的起止位置。"""
    position = start
    for _ in range(64):
        if position + 8 > end:
            return None
        file.seek(position)
        header = file.read(16)
        size, kind = int.from_bytes(header[:4], "big"), header[4:8]
        if not _BOX_TYPE_RE.fullmatch(kind):
            return None
        head = 8
        if size == 1:
            size, head = int.from_bytes(header[8:16], "big"), 16
        elif size == 0:
            size = end - position
        if size < head:
            return None
        if kind == wanted:
            return position + head, min(position + size, end)
        position += size
    return None


library = Library()
