"""系统路由：健康检查、状态、配置读写、手动触发、目录校验。"""
import sqlite3
import threading
from pathlib import Path

from typing import List, Optional

from fastapi import APIRouter
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from app.config import (
    ALLOWED_SOURCES,
    DEFAULT_SOURCE,
    SOURCE_IDS,
    config_lock,
    get_current_config,
    load_config,
    public_config,
    save_config,
)
from app.downloader import (
    build_proxies,
    run_download_job,
    runtime_state,
    scheduler,
    update_schedule,
)
from app.logging_utils import append_log, get_logs
from app.poster import invalidate_scan_cache
from app.routes import xtok
from app.sources import probe_media_source

router = APIRouter()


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
    enabled_sources: Optional[List[str]] = None
    extra_rules: List[ExtraRuleIn] = []
    open_api_key: str = ""


class QuickSaveRequest(BaseModel):
    download_root: str


class CheckProxyRequest(BaseModel):
    proxy: str = ""
    source: str = ""


@router.get("/health")
def health():
    return {"status": "ok"}


@router.get("/status")
def status():
    job = scheduler.get_job("daily_download_job") if scheduler.running else None
    next_run = (
        job.next_run_time.strftime("%Y-%m-%d %H:%M:%S")
        if job is not None and job.next_run_time is not None
        else None
    )
    return JSONResponse(
        {
            "ok": True,
            "state": runtime_state,
            "next_run_time": next_run,
            "logs": get_logs(),
            "config": public_config(get_current_config()),
        }
    )


@router.post("/save")
def save(body: SaveConfigRequest):
    try:
        with config_lock:
            cfg = load_config()
            roots_changed = (
                cfg.get("download_root") != body.download_root.strip()
                or cfg.get("poster_root", "") != body.poster_root.strip()
            )
            if body.enabled_sources is not None:
                valid_enabled = [
                    str(s or "").strip().lower()
                    for s in body.enabled_sources
                    if str(s or "").strip().lower() in ALLOWED_SOURCES
                ]
                if not valid_enabled:
                    raise ValueError("至少需要启用一个数据源")
                next_enabled = valid_enabled
            else:
                next_enabled = list(cfg.get("enabled_sources") or SOURCE_IDS)

            next_default_source = (
                str(body.default_source).strip().lower()
                if body.default_source is not None
                else str(cfg.get("default_source", DEFAULT_SOURCE) or DEFAULT_SOURCE).strip().lower()
            )
            if next_default_source not in next_enabled:
                next_default_source = next_enabled[0]

            cfg.update(
                {
                    "download_root": body.download_root.strip(),
                    "poster_root": body.poster_root.strip(),
                    "proxy": body.proxy.strip(),
                    "auto_download_enabled": body.auto_download_enabled,
                    "schedule_cron": body.schedule_cron.strip(),
                    "max_daily_downloads": body.max_daily_downloads,
                    "ranking_range": body.ranking_range.strip(),
                    "archive_mode": body.archive_mode.strip(),
                    "min_duration_seconds": body.min_duration_seconds,
                    "default_source": next_default_source,
                    "enabled_sources": next_enabled,
                    "extra_rules": [r.model_dump() for r in body.extra_rules],
                    "open_api_key": body.open_api_key.strip(),
                }
            )
            save_config(cfg)
        update_schedule(get_current_config())
        if roots_changed:
            # 目录变化后立刻失效扫描缓存，本地视频页面无需等 TTL 过期
            invalidate_scan_cache()
        append_log("配置已保存")
        return JSONResponse({"ok": True})
    except Exception as exc:
        append_log(f"配置保存失败：{exc}")
        return JSONResponse({"ok": False, "error": str(exc)}, status_code=400)


@router.post("/save-quick")
def save_quick(body: QuickSaveRequest):
    try:
        with config_lock:
            cfg = load_config()
            cfg["download_root"] = body.download_root.strip()
            save_config(cfg)
            updated = load_config()
        append_log("下载根目录已自动保存")
        return JSONResponse({"ok": True, "config": public_config(updated)})
    except Exception as exc:
        append_log(f"自动保存下载根目录失败：{exc}")
        return JSONResponse({"ok": False, "error": str(exc)}, status_code=400)


@router.post("/run-now")
def run_now():
    messages = []
    if runtime_state["is_running"]:
        messages.append("下载任务正在运行中")
    else:
        threading.Thread(target=run_download_job, daemon=True).start()
        append_log("已触发手动执行下载任务")
        messages.append("下载任务已启动")

    return JSONResponse({"ok": True, "message": "；".join(messages)})


@router.get("/api/check-dir")
def api_check_dir(path: str = ""):
    """校验下载目录是否存在"""
    p = Path(path.strip()) if path else None
    if not p:
        return JSONResponse({"ok": False, "error": "路径不能为空"})
    if p.exists() and p.is_dir():
        return JSONResponse({"ok": True})
    return JSONResponse({"ok": False, "error": "目录不存在"})


@router.post("/api/check-proxy")
def api_check_proxy(body: CheckProxyRequest):
    """探测指定数据源连通性；代理留空时直接测试直连。"""
    proxy = body.proxy.strip()
    mode = "proxy" if proxy else "direct"
    cfg = get_current_config()
    target_source = str(body.source or cfg.get("default_source", DEFAULT_SOURCE) or DEFAULT_SOURCE).strip().lower()
    if target_source not in ALLOWED_SOURCES:
        target_source = DEFAULT_SOURCE
    proxy_result = probe_media_source(build_proxies(proxy), source=target_source)
    label = "代理" if proxy else "直连"
    append_log(f"{target_source} {label}连通性检测：{'正常' if proxy_result['ok'] else '失败'}")
    return JSONResponse({"ok": True, "mode": mode, "source": target_source, "proxy": proxy_result})


@router.get("/api/xtok-tasks")
def api_xtok_tasks():
    """后台网页只读查看 Xtok 队列任务（不返回密钥、源链接或本地路径）。"""
    enabled = bool(xtok.configured_token())
    if not enabled:
        return JSONResponse({"ok": True, "enabled": False, "running": False, "tasks": []})
    worker = xtok.queue
    if worker is None:
        return JSONResponse({"ok": True, "enabled": True, "running": False, "tasks": []})
    try:
        tasks = worker.list()
    except (OSError, sqlite3.Error):
        return JSONResponse(
            {"ok": True, "enabled": True, "running": False, "error": "无法读取 Xtok 任务队列", "tasks": []}
        )
    return JSONResponse({"ok": True, "enabled": True, "running": True, "tasks": tasks})
