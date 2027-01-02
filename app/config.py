"""应用配置：全局常量、默认配置、加载/校验/保存。

配置采用白名单制：只保留 DEFAULT_CONFIG 中登记的键，历史遗留键在
读取时即被丢弃，保证不再出现的功能（及其残留敏感信息）不会回写磁盘，
也不会通过接口对外泄露。
"""
import copy
import errno
import json
import os
import shutil
import sys
import threading
import time
from pathlib import Path
from typing import Callable, Dict, List, Optional, Tuple
from urllib.parse import urlsplit

from apscheduler.triggers.cron import CronTrigger

from app.logging_utils import append_log
from app.net import MASK, has_plain_host, mask_url_account
from app.paths import APP_DIR, CONFIG_PATH, STATE_DIR
from app.source_specs import (
    ALLOWED_SOURCES,
    DEFAULT_SOURCE,
    SOURCE_IDS,
    find_range,
    resolve_range,
)

ARCHIVE_MODES = {"flat", "date", "author"}
ALLOWED_WATERFALL_PAGE_SIZES = {10, 20, 30, 50, 100}
MAX_EXTRA_RULES = 10

VIDEO_EXTS = {".mp4", ".mkv", ".avi", ".mov", ".flv", ".wmv", ".webm", ".m4v"}
# 本地视频额外收录的“引用型”条目：.strm 是文本文件，内容为媒体 URL 或本地路径
POSTER_VIDEO_EXTS = VIDEO_EXTS | {".strm"}
# 只约束新设置的 key；已有的短 key 继续可用，网页上提示更换
MIN_OPEN_KEY_LENGTH = 16

IMAGE_EXTS = {".jpg", ".jpeg", ".png", ".webp", ".gif"}

# 引入 known_sources 之前的版本只有这三个数据源
_LEGACY_SOURCES = ("pektino", "twiidol", "twiclip")

DEFAULT_CONFIG: Dict[str, object] = {
    "download_root": "/data/downloads",
    # 本地视频媒体根目录：留空时回退到 download_root
    "poster_root": "",
    "proxy": "",
    "auto_download_enabled": True,
    "schedule_cron": "0 3 * * *",
    "max_daily_downloads": 10,
    "ranking_range": "daily",
    "waterfall_per_page": 30,
    # 下载归档方式：flat 平铺 / date 按日期子目录 / author 按作者子目录
    "archive_mode": "flat",
    # 自动下载过滤最短时长（秒，0 表示不限制）
    "min_duration_seconds": 0,
    # 多数据源设置：默认源与启用源列表（关闭后不影响其他数据源）
    "default_source": DEFAULT_SOURCE,
    "enabled_sources": list(SOURCE_IDS),
    # 保存配置时已存在的数据源，用于识别升级后新增的数据源
    "known_sources": list(SOURCE_IDS),
    # 附加定时下载规则列表：[{ "source": "pektino", "range": "trending", "max_downloads": 5, "enabled": true }]
    "extra_rules": [],
    # 对外开放下载接口的 key，留空表示该接口未启用（默认关闭更安全）
    "open_api_key": "",
    # 开放下载接口除下载目录和本地视频目录外，还允许写入的目录（绝对路径）
    "open_download_dirs": [],
    # 开放下载接口是否允许访问内网地址
    "open_download_allow_lan": False,
}
CONFIG_KEYS = tuple(DEFAULT_CONFIG.keys())

# 可重入锁：load/save 内部与路由层嵌套使用（with config_lock: load_config()）
config_lock = threading.RLock()
_config_cache: Optional[Tuple[Tuple[int, int], Dict[str, object]]] = None
_config_error = ""
# 配置整体不可信（读不出来，或下载目录无效）：此时不能下载，也不能局部保存
_config_broken = False
# 损坏的配置优先备份到持久目录；Docker 单文件挂载时，配置文件旁边并不持久
BACKUP_DIR = STATE_DIR


class ConfigBroken(ValueError):
    """配置文件损坏，操作需要等用户修好或重新保存完整设置。"""


def parse_bool(value: object) -> bool:
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in {"1", "true", "yes", "on"}


# ── 校验 ──

def _required_text(value: object) -> str:
    text = str(value or "").strip()
    if not text:
        raise ValueError("下载根目录不能为空")
    return text


def _cron(value: object) -> str:
    text = str(value or "").strip()
    try:
        CronTrigger.from_crontab(text)
    except (ValueError, TypeError) as exc:
        raise ValueError(f"定时执行 cron 表达式无效：{text}") from exc
    return text


def _positive_int(value: object) -> int:
    try:
        number = int(value)  # type: ignore[call-overload]
    except (ValueError, TypeError, OverflowError) as exc:
        raise ValueError("每次下载数必须是整数") from exc
    if number <= 0:
        raise ValueError("每次下载数必须大于0")
    return number


def _bounded_int(value: object, low: int, high: int, fallback: int) -> int:
    try:
        return max(low, min(high, int(value or 0)))  # type: ignore[call-overload]
    except (ValueError, TypeError, OverflowError):
        return fallback


def normalize_proxy(value: object) -> str:
    """校验代理地址；没写协议时按 HTTP 代理处理。"""
    text = str(value or "").strip()
    if not text:
        return ""
    if "://" not in text:
        text = f"http://{text}"
    try:
        parsed = urlsplit(text)
        valid = parsed.scheme in {"http", "https"} and has_plain_host(text) and (parsed.port or 1) > 0
    except ValueError:
        valid = False
    if not valid:
        raise ValueError("代理地址格式应为 http://IP:端口（不支持 SOCKS）")
    return text


def _enabled_sources(source: Dict[str, object]) -> List[str]:
    raw = source.get("enabled_sources", list(SOURCE_IDS))
    enabled: List[str] = []
    for sid in raw if isinstance(raw, list) else []:
        clean = str(sid or "").strip().lower()
        if clean in ALLOWED_SOURCES and clean not in enabled:
            enabled.append(clean)
    known = source.get("known_sources")
    known = [sid for sid in known if isinstance(sid, str)] if isinstance(known, list) else list(_LEGACY_SOURCES)
    # 升级新增的数据源默认启用；用户关闭过某个源时，说明在主动挑选，不替他打开
    if set(known) <= set(enabled):
        enabled += [sid for sid in SOURCE_IDS if sid not in known and sid not in enabled]
    return enabled or [DEFAULT_SOURCE]


def _extra_rules(value: object, default_source: str) -> List[dict]:
    rules: List[dict] = []
    for raw in (value if isinstance(value, list) else [])[:MAX_EXTRA_RULES]:
        if not isinstance(raw, dict):
            continue
        source = str(raw.get("source") or default_source).strip().lower()
        if source not in ALLOWED_SOURCES:
            source = default_source
        board = find_range(source, raw.get("range"))
        if board is None or not board["schedulable"]:
            continue
        rules.append({
            "source": source,
            "range": board["id"],
            "max_downloads": _bounded_int(raw.get("max_downloads", 5), 1, 100, 5),
            "enabled": parse_bool(raw.get("enabled", True)),
        })
    return rules


def validate_config(raw: Dict[str, object], problems: Optional[List[str]] = None) -> Dict[str, object]:
    """白名单合并 + 逐项校验，返回只含合法键的配置。

    非法值抛 ValueError；传入 problems 时改为只把该项恢复默认，并把原因记进列表。
    """
    source = raw or {}
    cfg: Dict[str, object] = {key: source.get(key, default) for key, default in DEFAULT_CONFIG.items()}

    def check(key: str, rule: Callable[[object], object]) -> None:
        try:
            cfg[key] = rule(cfg[key])
        except ValueError as exc:
            if problems is None:
                raise
            problems.append(str(exc))
            cfg[key] = copy.deepcopy(DEFAULT_CONFIG[key])

    check("download_root", _required_text)
    check("schedule_cron", _cron)
    check("max_daily_downloads", _positive_int)
    check("proxy", normalize_proxy)
    cfg["poster_root"] = str(cfg["poster_root"] or "").strip()
    cfg["auto_download_enabled"] = parse_bool(cfg["auto_download_enabled"])
    per_page = _bounded_int(cfg["waterfall_per_page"], 0, 100, 30)
    cfg["waterfall_per_page"] = per_page if per_page in ALLOWED_WATERFALL_PAGE_SIZES else 30
    archive_mode = str(cfg["archive_mode"] or "flat").strip().lower()
    cfg["archive_mode"] = archive_mode if archive_mode in ARCHIVE_MODES else "flat"
    cfg["min_duration_seconds"] = _bounded_int(cfg["min_duration_seconds"], 0, 3600, 0)

    enabled = _enabled_sources(source)
    cfg["enabled_sources"] = enabled
    cfg["known_sources"] = list(SOURCE_IDS)
    default_source = str(cfg["default_source"] or DEFAULT_SOURCE).strip().lower()
    cfg["default_source"] = default_source = default_source if default_source in enabled else enabled[0]
    cfg["ranking_range"] = resolve_range(default_source, cfg["ranking_range"], schedulable=True)
    cfg["extra_rules"] = _extra_rules(cfg["extra_rules"], default_source)

    cfg["open_api_key"] = str(cfg["open_api_key"] or "").strip()
    dirs = cfg["open_download_dirs"]
    cfg["open_download_dirs"] = [
        text for text in (str(d or "").strip() for d in (dirs if isinstance(dirs, list) else [])[:20])
        if text and Path(text).is_absolute()
    ]
    cfg["open_download_allow_lan"] = parse_bool(cfg["open_download_allow_lan"])
    return cfg


def public_config(cfg: Dict[str, object]) -> Dict[str, object]:
    """对外输出的配置视图：只含白名单键，不带密钥明文和代理账号。"""
    view = {key: cfg.get(key, DEFAULT_CONFIG[key]) for key in CONFIG_KEYS if key != "known_sources"}
    view["open_api_key_set"] = bool(view["open_api_key"])
    view["open_api_key_weak"] = 0 < len(str(view["open_api_key"])) < MIN_OPEN_KEY_LENGTH
    view["open_api_key"] = ""
    view["proxy"] = mask_url_account(str(view["proxy"]))
    return view


def restore_proxy_account(submitted: str, current: object) -> str:
    """页面拿到的代理地址隐藏了账号和密码；原样提交回来时换回真实地址。"""
    saved = str(current or "")
    if saved and submitted.strip() == mask_url_account(saved):
        return saved
    if f"{MASK}@" in submitted:
        raise ValueError("代理的账号和密码已隐藏，修改代理地址时请重新填写")
    return submitted


# ── 读写 ──

def _config_file() -> Path:
    """实际生效的配置文件路径。

    Docker 文件级挂载（./config.json:/app/config.json）在宿主机文件不存在时，
    Docker 会创建一个同名目录挂进容器；该目录是挂载点，容器内既删不掉也无法
    替换成文件。此时把配置落到该目录内的 config.json，实现零干预自愈。
    """
    path = CONFIG_PATH
    while path.is_dir():
        path = path / "config.json"
    return path


def config_error() -> str:
    """配置文件有问题时的说明，正常为空串。非空时定时下载一律暂停。"""
    load_config()
    return _config_error


def ensure_usable() -> Dict[str, object]:
    """取配置；配置损坏时抛 ConfigBroken，避免按默认目录下载。"""
    with config_lock:
        cfg = load_config()
        if _config_broken:
            raise ConfigBroken(f"{_config_error}。请修复配置文件，或在设置页重新保存全部设置")
        return cfg


def ensure_savable() -> None:
    """局部保存前检查。局部保存会连同其余设置一起写回，配置有任何问题时都会把用户写的内容冲掉。"""
    if config_error():
        raise ConfigBroken(f"{_config_error}。请先在设置页检查并保存全部设置")


def _backup_broken(path: Path, stamp: Tuple[int, int]) -> str:
    """保留有问题的配置原文，返回备份路径，失败返回空串。备份名取自修改时间，同一份内容只备份一次。"""
    suffix = time.strftime("%Y%m%d-%H%M%S", time.localtime(stamp[0] / 1e9))
    for folder in (BACKUP_DIR, path.parent):
        backup = folder / f"config.json.broken-{suffix}"
        try:
            if backup.exists() and backup.read_bytes() == path.read_bytes():
                return str(backup)
            if backup.exists():
                backup = backup.with_name(f"{backup.name}-{stamp[0] % 1_000_000_000}")
            folder.mkdir(parents=True, exist_ok=True)
            # 里面有密钥和代理密码，只给运行服务的用户读
            backup.touch(mode=0o600)
            try:
                shutil.copyfile(path, backup)
            except OSError:
                backup.unlink(missing_ok=True)
                raise
            return str(backup)
        except OSError:
            continue
    return ""


def _stamp(path: Path) -> Tuple[int, int]:
    info = path.stat()
    return info.st_mtime_ns, info.st_size


def load_config() -> Dict[str, object]:
    """读取配置。带缓存：文件未变化时直接返回缓存副本。

    文件损坏时不覆盖原文件：先备份，再用内存里的默认配置维持网页可用，
    同时暂停下载和定时任务，避免按错误的目录和代理执行。
    """
    global _config_cache, _config_error, _config_broken
    with config_lock:
        path = _config_file()
        try:
            stamp = _stamp(path)
        except FileNotFoundError:
            try:
                save_config(DEFAULT_CONFIG)
            except OSError as exc:
                append_log(f"无法创建配置文件，本次使用默认配置：{exc}")
            return copy.deepcopy(DEFAULT_CONFIG)
        except OSError as exc:
            stamp = (-1, -1)
            append_log(f"无法访问配置文件：{exc}")

        if _config_cache is not None and _config_cache[0] == stamp and stamp[0] >= 0:
            return copy.deepcopy(_config_cache[1])

        problems: List[str] = []
        try:
            raw = json.loads(path.read_text(encoding="utf-8-sig"))
            if not isinstance(raw, dict):
                raise ValueError("内容不是 JSON 对象")
            validated = validate_config(raw, problems)
            _config_error, _config_broken = "", False
            if problems:
                _config_broken = not str(raw.get("download_root", "/") or "").strip()
                _config_error = f"配置中有无效项，已暂停定时下载：{'；'.join(problems)}"
                append_log(_config_error)
        except Exception as exc:
            backup = _backup_broken(path, stamp) if stamp[0] >= 0 else ""
            _config_error = "配置文件无法读取，已暂停下载" + (f"，原文件已备份到 {backup}" if backup else "")
            _config_broken = True
            append_log(f"{_config_error}：{exc}")
            validated = {**copy.deepcopy(DEFAULT_CONFIG), "auto_download_enabled": False}
        _config_cache = (stamp, validated)
        return copy.deepcopy(validated)


def _write_file(path: Path, data: bytes) -> None:
    """优先原子替换；目标不能被替换时（见下）改为原地写入。"""
    tmp_path = path.with_suffix(".json.tmp")
    try:
        try:
            # 里面有密钥和代理密码：新文件只给运行服务的用户读，已有文件沿用用户设的权限
            tmp_path.unlink(missing_ok=True)
            tmp_path.touch(mode=0o600)
            if path.exists():
                shutil.copymode(path, tmp_path)
            tmp_path.write_bytes(data)
            os.replace(tmp_path, path)
            return
        finally:
            tmp_path.unlink(missing_ok=True)
    except OSError as exc:
        # Docker 单文件挂载时目标是挂载点，rename 会报 EBUSY；
        # 非 root 运行时程序目录不可写，也建不了临时文件
        if exc.errno not in {errno.EBUSY, errno.EXDEV, errno.EPERM, errno.EACCES, errno.EROFS} or not path.is_file():
            raise
    with path.open("r+b") as target:
        target.write(data)
        target.truncate()
        target.flush()
        os.fsync(target.fileno())


def save_config(cfg: Dict[str, object]) -> None:
    """校验并写入配置（原子写），同时刷新进程内缓存。

    现有文件有问题时必须先备份成功才覆盖，否则用户手写的内容会丢失。
    """
    global _config_cache, _config_error, _config_broken
    validated = validate_config(cfg)
    with config_lock:
        path = _config_file()
        if path.exists() and (_config_error or _config_cache is None):
            load_config()
            if _config_error and not _backup_broken(path, _stamp(path)):
                raise ConfigBroken("无法备份有问题的配置文件，没有覆盖它，请检查磁盘空间和目录权限")
        path.parent.mkdir(parents=True, exist_ok=True)
        _write_file(path, json.dumps(validated, ensure_ascii=False, indent=2).encode("utf-8"))
        _config_error, _config_broken = "", False
        try:
            _config_cache = (_stamp(path), validated)
        except OSError:
            _config_cache = None


def get_current_config() -> Dict[str, object]:
    return load_config()


def resolve_download_root(download_root: object) -> Path:
    """把配置中的下载根目录解析为绝对路径；相对路径基于程序目录。"""
    root = Path(str(download_root)).expanduser()
    if not root.is_absolute():
        root = APP_DIR / root
    return root.resolve()


def resolve_poster_root(cfg: Dict[str, object]) -> Path:
    """本地视频媒体根目录：优先用 poster_root，未配置时回退 download_root。"""
    poster_root = str(cfg.get("poster_root", "") or "").strip()
    if poster_root:
        return resolve_download_root(poster_root)
    return resolve_download_root(cfg["download_root"])


_POSIX_SYSTEM_DIRS = ("/bin", "/boot", "/dev", "/etc", "/lib", "/lib64", "/proc", "/run", "/sbin", "/sys", "/usr")


def check_open_dirs(values: List[str]) -> None:
    """设置页提交的开放下载目录，与下载目录用同一套限制。"""
    for text in (str(value or "").strip() for value in values):
        if text and not Path(text).is_absolute():
            raise ValueError(f"允许的目录必须是绝对路径：{text[:100]}")
        if text:
            check_media_root(text)


def check_media_root(value: object) -> Path:
    """解析用户填写的媒体目录，拒绝系统目录。"""
    text = str(value or "").strip()
    if not text or "\x00" in text:
        raise ValueError("路径不能为空")
    root = resolve_download_root(text)
    if sys.platform == "win32":
        names = ("SystemRoot", "ProgramFiles", "ProgramFiles(x86)", "ProgramData")
        system = [Path(os.environ[name]) for name in names if os.environ.get(name)]
    else:
        system = [Path(item) for item in _POSIX_SYSTEM_DIRS]
        if root == Path(root.anchor):
            raise ValueError("不能使用系统目录")
    if any(root.is_relative_to(item) for item in system):
        raise ValueError("不能使用系统目录")
    return root
