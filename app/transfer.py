"""文件传输核心：流式下载到临时文件、校验内容，再原子发布到目标位置。"""
import errno
import json
import os
import shutil
import threading
from pathlib import Path
from typing import Callable, Dict, Optional

import requests

from app.config import IMAGE_EXTS
from app.images import image_suffix
from app.library import META_SUFFIX
from app.logging_utils import append_log
from app.media_rules import check_cover_url, check_video_url
from app.net import CHUNK_SIZE, UrlPolicy, open_url
from app.sources import gate_for_url

MAX_VIDEO_BYTES = 8 * 1024**3
MAX_COVER_BYTES = 20 * 1024**2
MIN_FREE_BYTES = 200 * 1024**2
_MP4_BOXES = {b"ftyp", b"moov", b"mdat", b"free", b"skip", b"wide", b"styp"}
_RETRYABLE_STATUS = {408, 425, 429, 500, 502, 503, 504}


class Canceled(Exception):
    """任务被取消或服务正在停止。"""


class TransferError(ValueError):
    """带用户可读说明的失败；retryable 表示稍后重试可能成功。"""

    def __init__(self, message: str, retryable: bool = False):
        super().__init__(message)
        self.retryable = retryable


def looks_like_mp4(head: bytes) -> bool:
    return len(head) >= 12 and head[4:8] in _MP4_BOXES


class _SpaceBudget:
    """同时进行的下载共用一份磁盘预算：各自已预留但还没写入的部分，别人不能再用。"""

    STEP = 4 * 1024**2

    def __init__(self):
        self._lock = threading.Lock()
        self._outstanding: Dict[object, int] = {}

    def reserve(self, owner: object, directory: Path, amount: int) -> None:
        """为 owner 追加预留 amount 字节，空间不够时抛 TransferError。"""
        with self._lock:
            try:
                free = shutil.disk_usage(directory).free
            except OSError:
                return
            # 不同磁盘也合并计算，只会更保守
            if free < sum(self._outstanding.values()) + amount + MIN_FREE_BYTES:
                raise TransferError("NAS 磁盘空间不足")
            self._outstanding[owner] = self._outstanding.get(owner, 0) + amount

    def written(self, owner: object, amount: int) -> int:
        """记下已写入的字节，返回剩余预留。"""
        with self._lock:
            left = max(0, self._outstanding.get(owner, 0) - amount)
            self._outstanding[owner] = left
            return left

    def release(self, owner: object) -> None:
        with self._lock:
            self._outstanding.pop(owner, None)


_budget = _SpaceBudget()


def stream_to_file(
    url: str,
    part: Path,
    *,
    policy: UrlPolicy,
    proxies: Optional[Dict[str, str]] = None,
    max_bytes: int = MAX_VIDEO_BYTES,
    sniff: Optional[Callable[[bytes], bool]] = None,
    public_only: bool = False,
    on_progress: Callable[[int, Optional[int]], None] = lambda received, total: None,
    should_stop: Callable[[], bool] = lambda: False,
) -> int:
    """下载到 part（必须不存在），返回字节数。任何失败都会删掉 part。"""
    created = False
    owner = object()
    try:
        with open_url(url, policy=policy, proxies=proxies, public_only=public_only) as response:
            status = response.status_code
            if status != 200:
                gate = gate_for_url(response.url)
                if status == 429 and gate is not None:
                    gate.block()
                raise TransferError(f"视频源返回 HTTP {status}", retryable=status in _RETRYABLE_STATUS)
            encoded = response.headers.get("Content-Encoding", "identity").lower() not in {"", "identity"}
            length = response.headers.get("Content-Length", "")
            total = int(length) if length.isdecimal() and not encoded else None
            if total is not None and total > max_bytes:
                raise TransferError(f"文件超过 {max_bytes // 1024**3 or 1} GB 限制")
            # 大小未知时先留一小段，写入过程中逐段追加
            _budget.reserve(owner, part.parent, total if total is not None else _SpaceBudget.STEP)
            on_progress(0, total)

            received = 0
            head = b""
            checked = sniff is None
            with part.open("xb") as output:
                created = True
                for chunk in response.iter_content(CHUNK_SIZE):
                    if should_stop():
                        raise Canceled()
                    if not checked:
                        head += chunk
                        if len(head) >= 12:
                            if not sniff(head):
                                raise TransferError("返回的内容不是可播放的视频")
                            checked = True
                    received += len(chunk)
                    if received > max_bytes:
                        raise TransferError(f"文件超过 {max_bytes // 1024**3 or 1} GB 限制")
                    output.write(chunk)
                    if _budget.written(owner, len(chunk)) < CHUNK_SIZE and total is None:
                        output.flush()
                        _budget.reserve(owner, part.parent, _SpaceBudget.STEP)
                    on_progress(received, total)
            if should_stop():
                raise Canceled()
            if not checked or received == 0:
                raise TransferError("返回的内容为空或不完整", retryable=True)
            if total is not None and received != total:
                raise TransferError("传输不完整，请重试", retryable=True)
            return received
    except BaseException:
        if created:
            part.unlink(missing_ok=True)
        raise
    finally:
        _budget.release(owner)


def publish(part: Path, target: Path) -> None:
    """把临时文件变成正式文件，绝不覆盖已有文件（已存在时抛 FileExistsError）。"""
    try:
        os.link(part, target)
    except FileExistsError:
        raise
    except OSError as exc:
        # exFAT、SMB 等挂载不支持硬链接：先独占创建占位文件，再用它的名字做原子替换
        if exc.errno in {errno.ENOSPC, errno.EROFS}:
            raise
        os.close(os.open(target, os.O_CREAT | os.O_EXCL | os.O_WRONLY))
        try:
            os.replace(part, target)
        except OSError:
            target.unlink(missing_ok=True)
            raise
    part.unlink(missing_ok=True)


def video_policy(source: str) -> UrlPolicy:
    """逐跳校验地址；访问限流站点自身时按站点间隔排队。"""
    def policy(url: str, hop: int) -> str:
        check_video_url(source, url, hop)
        gate = gate_for_url(url)
        if gate is not None:
            gate.pace()
        return url
    return policy


def _cover_policy(url: str, hop: int) -> str:
    check_cover_url(url, hop)
    gate = gate_for_url(url)
    if gate is not None:
        gate.pace()
    return url


def save_cover(url: str, video_path: Path, proxies: Optional[Dict[str, str]]) -> bool:
    """下载封面并存为视频同名图片。已有封面时保留原图；失败只记日志。"""
    if any(video_path.with_suffix(ext).is_file() for ext in IMAGE_EXTS):
        return True
    try:
        with open_url(url, policy=_cover_policy, proxies=proxies, timeout=(10, 15)) as response:
            if response.status_code != 200:
                raise ValueError(f"HTTP {response.status_code}")
            body = bytearray()
            for chunk in response.iter_content(CHUNK_SIZE):
                body += chunk
                if len(body) > MAX_COVER_BYTES:
                    raise ValueError("封面过大")
        write_atomic(video_path.with_suffix(image_suffix(bytes(body))), bytes(body))
        return True
    except (requests.RequestException, ValueError, OSError) as exc:
        append_log(f"警告：封面下载失败，视频已保留：{video_path.name}（{exc}）")
        return False


def write_atomic(path: Path, data: bytes) -> None:
    """先写同目录临时文件再替换，避免留下半截文件。"""
    tmp = path.with_name(f".{path.name}.tmp")
    try:
        tmp.write_bytes(data)
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def write_sidecar(video_path: Path, video: dict) -> None:
    """把来源信息写入同名 .meta.json，失败仅记警告。字段名沿用旧版，便于兼容已有文件。

    已有元数据时保留原样：里面可能有用户改过的标题。
    """
    path = video_path.with_name(video_path.stem + META_SUFFIX)
    if path.exists():
        return
    meta = {
        "id": video["video_id"],
        "title": video["title"],
        "source": video["source"],
        "url": video["url"],
        "clip_id": video["clip_id"],
        "thumbnail": video["thumbnail"],
        "tweet_url": video["source_url"],
        "tweet_account": video["author"],
        "author_url": video["author_url"],
        "url_cd": video["url_cd"],
        "duration": video["duration"],
        "posted_at": video["posted_at"],
        "comment_count": video.get("comment_count"),
        "pv": video.get("play_count"),
        "favorite": video.get("favorite_count"),
    }
    try:
        write_atomic(path, json.dumps(meta, ensure_ascii=False, indent=2).encode("utf-8"))
    except OSError as exc:
        append_log(f"警告：写入元数据失败（{video_path.stem}）：{exc}")
