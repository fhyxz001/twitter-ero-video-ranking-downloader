"""系统路由：健康检查、状态、配置读写、手动触发、目录校验。"""
from typing import List, Optional

from fastapi import APIRouter, Depends
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from app.config import (
    ALLOWED_SOURCES,
    DEFAULT_SOURCE,
    MAX_EXTRA_RULES,
    MIN_OPEN_KEY_LENGTH,
    check_media_root,
    check_open_dirs,
    config_error,
    config_lock,
    ensure_savable,
    get_current_config,
    load_config,
    normalize_proxy,
    public_config,
    restore_proxy_account,
    save_config,
)
from app.downloader import next_run_time, runtime_state, start_download_job, update_schedule
from app.library import library
from app.logging_utils import append_log, get_logs
from app.net import build_proxies
from app.offload import site_bound
from app.poster import invalidate_scan_cache
from app.security import require_admin
from app.sources import probe_media_source, reset_gates

public_router = APIRouter()
router = APIRouter(dependencies=[Depends(require_admin)])


class ExtraRuleIn(BaseModel):
    source: str = ""
    range: str
    max_downloads: int = 5
    enabled: bool = True


class SaveConfigRequest(BaseModel):
    download_root: str
    poster_root: str = ""
    proxy: str = ""
    auto_download_enabled: bool = True
    schedule_cron: str = "0 3 * * *"
    max_daily_downloads: int = 10
    ranking_range: str = "daily"
    archive_mode: str = "flat"
    min_duration_seconds: int = 0
    default_source: Optional[str] = None
    enabled_sources: Optional[List[str]] = Field(default=None, max_length=20)
    extra_rules: List[ExtraRuleIn] = Field(default=[], max_length=MAX_EXTRA_RULES)
    # 以下字段缺省表示不修改
    open_api_key: Optional[str] = Field(default=None, max_length=512)
    open_download_dirs: Optional[List[str]] = Field(default=None, max_length=20)
    open_download_allow_lan: Optional[bool] = None


class QuickSaveRequest(BaseModel):
    download_root: str


class CheckProxyRequest(BaseModel):
    proxy: str = ""
    source: str = ""


@public_router.get("/health")
def health():
    return {"status": "ok"}


@router.get("/status")
def status():
    next_run = next_run_time()
    return JSONResponse(
        {
            "ok": True,
            "state": runtime_state,
            "next_run_time": next_run.strftime("%Y-%m-%d %H:%M:%S") if next_run else None,
            "logs": get_logs(),
            "config": public_config(get_current_config()),
            "config_error": config_error() or None,
        }
    )


def _check_changed_roots(cfg: dict, body: SaveConfigRequest) -> bool:
    """只校验改动过的目录，老配置里已有的写法不会因此存不进去。"""
    changed = False
    for key, value in (("download_root", body.download_root.strip()), ("poster_root", body.poster_root.strip())):
        if str(cfg.get(key) or "") != value:
            changed = True
            if value:
                check_media_root(value)
    return changed


def _enabled_sources(requested: Optional[List[str]], current: List[str]) -> List[str]:
    if requested is None:
        return list(current)
    valid = [sid for sid in (str(s or "").strip().lower() for s in requested) if sid in ALLOWED_SOURCES]
    if not valid:
        raise ValueError("至少需要启用一个数据源")
    return valid


def _check_open_settings(cfg: dict, body: SaveConfigRequest) -> None:
    key = (body.open_api_key or "").strip()
    if key and key != cfg["open_api_key"] and len(key) < MIN_OPEN_KEY_LENGTH:
        raise ValueError(f"新的开放下载 key 至少 {MIN_OPEN_KEY_LENGTH} 位")
    check_open_dirs(body.open_download_dirs or [])


@router.post("/save")
def save(body: SaveConfigRequest):
    try:
        with config_lock:
            cfg = load_config()
            roots_changed = _check_changed_roots(cfg, body)
            _check_open_settings(cfg, body)
            proxy = normalize_proxy(restore_proxy_account(body.proxy, cfg["proxy"]))
            proxy_changed = proxy != cfg["proxy"]
            enabled = _enabled_sources(body.enabled_sources, cfg["enabled_sources"])
            default_source = str(body.default_source or cfg["default_source"]).strip().lower()
            cfg.update(
                {
                    "download_root": body.download_root.strip(),
                    "poster_root": body.poster_root.strip(),
                    "proxy": proxy,
                    "auto_download_enabled": body.auto_download_enabled,
                    "schedule_cron": body.schedule_cron.strip(),
                    "max_daily_downloads": body.max_daily_downloads,
                    "ranking_range": body.ranking_range.strip(),
                    "archive_mode": body.archive_mode.strip(),
                    "min_duration_seconds": body.min_duration_seconds,
                    "default_source": default_source if default_source in enabled else enabled[0],
                    "enabled_sources": enabled,
                    "extra_rules": [r.model_dump() for r in body.extra_rules],
                }
            )
            for key in ("open_api_key", "open_download_dirs", "open_download_allow_lan"):
                value = getattr(body, key)
                if value is not None:
                    cfg[key] = value
            save_config(cfg)
        update_schedule(get_current_config())
        if proxy_changed:
            reset_gates()
        if roots_changed:
            # 目录变化后立刻失效扫描缓存，本地视频页面无需等 TTL 过期
            invalidate_scan_cache()
            library.invalidate()
        append_log("配置已保存")
        return JSONResponse({"ok": True})
    except (ValueError, OSError) as exc:
        append_log(f"配置保存失败：{exc}")
        return JSONResponse({"ok": False, "error": str(exc)}, status_code=400)


@router.post("/save-quick")
def save_quick(body: QuickSaveRequest):
    ensure_savable()
    try:
        with config_lock:
            cfg = load_config()
            check_media_root(body.download_root)
            cfg["download_root"] = body.download_root.strip()
            save_config(cfg)
            updated = load_config()
        invalidate_scan_cache()
        library.invalidate()
        append_log("下载根目录已自动保存")
        return JSONResponse({"ok": True, "config": public_config(updated)})
    except (ValueError, OSError) as exc:
        append_log(f"自动保存下载根目录失败：{exc}")
        return JSONResponse({"ok": False, "error": str(exc)}, status_code=400)


@router.post("/run-now")
def run_now():
    if not start_download_job():
        return JSONResponse({"ok": True, "started": False, "message": "下载任务正在运行中"})
    append_log("已触发手动执行下载任务")
    return JSONResponse({"ok": True, "started": True, "message": "下载任务已启动"})


@router.get("/api/check-dir")
def api_check_dir(path: str = ""):
    """校验下载目录是否存在。只接受能用作媒体目录的路径，系统目录一律拒绝。"""
    try:
        root = check_media_root(path)
        exists = root.is_dir()
    except (ValueError, OSError) as exc:
        return JSONResponse({"ok": False, "error": str(exc) if isinstance(exc, ValueError) else "目录不存在"})
    return JSONResponse({"ok": True} if exists else {"ok": False, "error": "目录不存在"})


@router.post("/api/check-proxy")
@site_bound
def api_check_proxy(body: CheckProxyRequest):
    """探测指定数据源连通性；代理留空时直接测试直连。"""
    cfg = get_current_config()
    try:
        proxy = normalize_proxy(restore_proxy_account(body.proxy, cfg["proxy"]))
    except ValueError as exc:
        return JSONResponse({"ok": False, "error": str(exc)}, status_code=400)
    target_source = str(body.source or cfg["default_source"]).strip().lower()
    if target_source not in ALLOWED_SOURCES:
        target_source = DEFAULT_SOURCE
    proxy_result = probe_media_source(build_proxies(proxy), source=target_source)
    label = "代理" if proxy else "直连"
    append_log(f"{target_source} {label}连通性检测：{'正常' if proxy_result['ok'] else '失败'}")
    return JSONResponse({"ok": True, "mode": "proxy" if proxy else "direct",
                         "source": target_source, "proxy": proxy_result})
