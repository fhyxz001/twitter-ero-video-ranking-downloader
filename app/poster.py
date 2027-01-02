"""本地视频：媒体扫描、缩略图生成与多级缓存。

缓存分两层：
- 文件夹/条目扫描缓存：内存 TTL 60s，任何写操作后整体清空。
- 缩略图缓存：WebP 文件，按源图 mtime 哈希命名。
"""
import hashlib
import os
import time
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from urllib.parse import quote

from PIL import Image

from app.config import IMAGE_EXTS, POSTER_VIDEO_EXTS, VIDEO_EXTS
from app.images import open_image
from app.library import META_SUFFIX, is_skipped_dir, library, pick_cover, read_sidecar
from app.paths import CACHE_DIR

POSTER_SCAN_TTL = 60.0  # 秒
POSTER_MAX_PAGE_SIZE = 100
ROOT_FOLDER_TOKEN = "__root__"

_poster_scan_cache: Dict[str, Tuple[float, dict]] = {}
_poster_folders_cache: Dict[str, Tuple[float, List[dict]]] = {}

THUMB_CACHE_DIR = CACHE_DIR / ".thumb_cache"
THUMB_MAX_EDGE = 480  # 按长边等比缩放，兼顾横屏与竖屏封面清晰度
THUMB_MAX_AGE = 90 * 86400  # 超过 90 天的缩略图在启动时清理，需要时会重新生成

# ── 扫描缓存 ──

def _scan_key(root: Path, folder: Optional[str]) -> str:
    return f"{root}::{'' if folder is None else folder}"


def _scan_cache_get(key: str):
    entry = _poster_scan_cache.get(key)
    if not entry:
        return None
    expires_at, payload = entry
    if expires_at < time.monotonic():
        _poster_scan_cache.pop(key, None)
        return None
    return payload


def _scan_cache_set(key: str, payload: dict) -> None:
    _poster_scan_cache[key] = (time.monotonic() + POSTER_SCAN_TTL, payload)


def _folders_cache_get(key: str):
    entry = _poster_folders_cache.get(key)
    if not entry:
        return None
    expires_at, payload = entry
    if expires_at < time.monotonic():
        _poster_folders_cache.pop(key, None)
        return None
    return payload


def _folders_cache_set(key: str, payload: List[dict]) -> None:
    _poster_folders_cache[key] = (time.monotonic() + POSTER_SCAN_TTL, payload)


def invalidate_scan_cache() -> None:
    """写操作后只清空扫描缓存；时长缓存按条目精确定向清理，不做全量失效。"""
    _poster_scan_cache.clear()
    _poster_folders_cache.clear()


# ── 文件夹与条目扫描 ──

def resolve_media_folder(root: Path, folder: str) -> Optional[Path]:
    """把 folder 参数（空=根目录 / 一级子文件夹名）解析为安全的目录路径。

    非法（含路径分隔符、.. 或越权、非目录）时返回 None。
    """
    folder = str(folder or "").strip()
    if not folder or folder == ROOT_FOLDER_TOKEN:
        return root
    if "/" in folder or "\\" in folder or folder in {".", ".."}:
        return None
    candidate = root / folder
    try:
        resolved = candidate.resolve()
    except OSError:
        return None
    if resolved.parent != root.resolve() or not candidate.is_dir():
        return None
    return candidate


def _count_videos(directory: Path) -> int:
    try:
        return sum(
            1 for p in directory.iterdir()
            if p.is_file() and not p.name.startswith(".") and p.suffix.lower() in POSTER_VIDEO_EXTS
        )
    except OSError:
        return 0  # 不存在或没有读取权限的目录，不应拖垮整个列表


def _media_folders(download_root: Path) -> List[dict]:
    """返回含视频的文件夹列表：根目录（folder=""）+ 各一级子文件夹。"""
    key = str(download_root)
    cached = _folders_cache_get(key)
    if cached is not None:
        return cached
    folders: List[dict] = []
    if not download_root.exists():
        return folders
    root_count = _count_videos(download_root)
    if root_count > 0:
        folders.append({"folder": "", "count": root_count})
    for d in sorted(p for p in download_root.iterdir() if p.is_dir() and not is_skipped_dir(p.name)):
        count = _count_videos(d)
        if count > 0:
            folders.append({"folder": d.name, "count": count})
    _folders_cache_set(key, folders)
    return folders


def _list_folder_items(directory: Path) -> List[dict]:
    items = []
    if not directory.exists():
        return items
    files = [p for p in directory.iterdir() if p.is_file() and not p.name.startswith(".")]
    images: Dict[str, List[Path]] = {}
    for p in files:
        if p.suffix.lower() in IMAGE_EXTS:
            images.setdefault(p.stem, []).append(p)
    # 同名不同扩展名的视频各占一条，封面和元数据共用
    for vp in (p for p in files if p.suffix.lower() in POSTER_VIDEO_EXTS):
        stem = vp.stem
        tp = pick_cover(images.get(stem, ()))
        try:
            st = vp.stat()
            thumb_version = int(tp.stat().st_mtime) if tp else 0
        except OSError:
            continue  # 扫描期间被移走
        meta = read_sidecar(directory / f"{stem}{META_SUFFIX}")
        entry = library.entry_at(vp)
        if entry is None and st.st_size > 0 and not (vp.is_symlink() or directory.is_symlink()):
            entry = library.add(vp)  # 刚放进来、索引还没扫到的文件
        items.append({
            "stem": stem,
            "video": vp.name,
            "thumb": tp.name if tp else None,
            "thumb_version": thumb_version,
            "size": st.st_size,
            "mtime": st.st_mtime,
            "media_key": entry.key if entry else None,
            "video_id": entry.id if entry else stem,
            "source": str(meta.get("source") or "").strip() or None,
            "tweet_url": str(meta.get("tweet_url") or "").strip() or None,
            "tweet_account": str(meta.get("tweet_account") or "").strip() or None,
            "author_url": str(meta.get("author_url") or "").strip() or None,
            "url_cd": str(meta.get("url_cd") or "").strip() or None,
            "meta_title": str(meta.get("title") or "").strip() or None,
            "duration": meta.get("duration"),
            "posted_at": str(meta.get("posted_at") or "").strip() or None,
            "comment_count": meta.get("comment_count"),
        })
    items.sort(key=lambda x: x.get("mtime", 0), reverse=True)
    return items


def read_strm_target(strm_path: Path) -> Optional[str]:
    """读取 .strm 文本内容，解析出播放目标。

    内容取首个非空行：http(s) 链接原样返回；否则视为本地/UNC 路径，
    相对路径按 .strm 所在目录展开。内容为空或读不了时返回 None。
    """
    try:
        with strm_path.open("r", encoding="utf-8-sig", errors="replace") as file:
            text = file.read(8192)
    except OSError:
        return None
    line = next((ln.strip() for ln in text.splitlines() if ln.strip()), "")
    if not line:
        return None
    if is_streaming_url(line):
        return line
    p = Path(line).expanduser()
    if not p.is_absolute():
        p = strm_path.parent / p
    return str(p)


def is_streaming_url(target: str) -> bool:
    return target.lower().startswith(("http://", "https://"))


def resolve_strm_file(target: str) -> Optional[Path]:
    """.strm 指向的本地文件：解析符号链接后必须仍是视频，避免借它读取任意文件。"""
    try:
        path = Path(target).resolve(strict=True)
        if path.suffix.lower() in VIDEO_EXTS and path.is_file():
            return path
    except (OSError, ValueError, RuntimeError):
        pass
    return None


def prune_cache(directory: Path, pattern: str, max_age: float) -> None:
    """清理缓存目录里长期未更新的文件，避免无限增长。"""
    deadline = time.time() - max_age
    try:
        for path in directory.glob(pattern):
            if path.stat().st_mtime < deadline:
                path.unlink(missing_ok=True)
    except OSError:
        pass


def _get_or_create_thumb(source_path: Path) -> Path:
    """生成或返回缓存的 WebP 缩略图。"""
    try:
        key = hashlib.md5(
            f"v2_{THUMB_MAX_EDGE}::{source_path.stat().st_mtime_ns}::{source_path}".encode()
        ).hexdigest()[:16]
    except OSError:
        return source_path
    cache_file = THUMB_CACHE_DIR / f"{key}.webp"
    if cache_file.exists():
        return cache_file
    # 并发请求同一张图时各写各的临时文件，避免读到半张
    tmp_file = cache_file.with_name(f"{key}.{os.urandom(4).hex()}.tmp")
    try:
        THUMB_CACHE_DIR.mkdir(parents=True, exist_ok=True)
        with open_image(source_path) as img:
            img.thumbnail((THUMB_MAX_EDGE, THUMB_MAX_EDGE), Image.Resampling.LANCZOS)
            # 转为 RGB（处理 RGBA/P 模式）
            image = img if img.mode == "RGB" else img.convert("RGB")
            image.save(tmp_file, "WEBP", quality=82)
        os.replace(tmp_file, cache_file)
    except Exception:
        # 生成失败返回原图
        tmp_file.unlink(missing_ok=True)
        return source_path
    return cache_file


def _build_poster_item(folder: str, item: dict) -> dict:
    thumb_name = item.get("thumb")
    video_name = item.get("video")
    folder_q = quote(folder)
    return {
        **item,
        "folder": folder,
        "thumbnail_url": (
            f"/api/poster-thumb?folder={folder_q}&name={quote(thumb_name)}&v={item['thumb_version']}"
            if thumb_name
            else None
        ),
        "video_url": f"/api/poster-video?folder={folder_q}&name={quote(video_name)}",
    }


def _collect_poster_items(download_root: Path, folder: Optional[str] = None) -> List[dict]:
    cache_key = _scan_key(download_root, folder)
    cached = _scan_cache_get(cache_key)
    if cached is not None:
        return list(cached.get("items", []))

    if folder is None:
        folder_names = [f["folder"] for f in _media_folders(download_root)]
    elif folder == ROOT_FOLDER_TOKEN:
        folder_names = [""]
    else:
        folder_names = [folder]
    items: List[dict] = []
    for name in folder_names:
        directory = resolve_media_folder(download_root, name)
        if directory is None:
            continue
        for item in _list_folder_items(directory):
            items.append(_build_poster_item(name, item))

    items.sort(key=lambda x: (x["folder"], x["video"]))
    _scan_cache_set(cache_key, {"items": items})
    return items


SORT_OPTIONS = {"time_desc", "time_asc", "name_desc", "name_asc", "size_desc", "size_asc"}


def sort_poster_items(items: List[dict], sort: str) -> List[dict]:
    """按修改时间 / 文件名 / 大小排序。"""
    if sort == "time_asc":
        return sorted(items, key=lambda x: (x.get("mtime", 0), x["stem"]))
    if sort == "time_desc":
        return sorted(items, key=lambda x: (x.get("mtime", 0), x["stem"]), reverse=True)
    if sort == "name_asc":
        return sorted(items, key=lambda x: x["stem"])
    if sort == "name_desc":
        return sorted(items, key=lambda x: x["stem"], reverse=True)
    if sort == "size_asc":
        return sorted(items, key=lambda x: x["size"])
    if sort == "size_desc":
        return sorted(items, key=lambda x: x["size"], reverse=True)
    return items
