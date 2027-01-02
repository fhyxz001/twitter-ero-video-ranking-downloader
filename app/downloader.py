"""定时下载：按规则抓榜单、筛选后交给持久队列，并跟踪本次进度。"""
import threading
import time
from datetime import datetime
from typing import Dict, List, Optional, Set, Tuple

from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger

from app.config import config_error, ensure_usable, get_current_config
from app.history import get_item_statuses, normalize_handle
from app.library import library
from app.logging_utils import append_log
from app.net import build_proxies
from app.sources import fetch_media_items
from app.source_specs import SOURCE_SPECS
from app.state import state
from app.sync import get_author_sets
from app.videos import from_feed_item
from app.xtok_download import ACTIVE, DownloadQueue, queue

MAX_PAGES = 3

scheduler = BackgroundScheduler(timezone="Asia/Shanghai")

runtime_lock = threading.Lock()
runtime_state = {
    "is_running": False,
    "last_run_time": None,
    "last_result": "尚未执行",
    "progress": {
        "total": 0,
        "done": 0,
        "success": 0,
        "skipped": 0,
        "failed": 0,
        "current": "",
    },
}


def _set_progress(**changes) -> None:
    # 整体替换而不是原地修改，读取方总能拿到一致的快照
    runtime_state["progress"] = {**runtime_state["progress"], **changes}


def restore_last_run() -> None:
    """重启后仍显示上次执行结果。"""
    saved = state.get("last_run")
    if isinstance(saved, dict):
        runtime_state["last_run_time"] = datetime.fromtimestamp(saved["time"]).strftime("%Y-%m-%d %H:%M:%S")
        runtime_state["last_result"] = saved["result"]


def last_run_timestamp() -> Optional[int]:
    saved = state.get("last_run")
    return int(saved["time"]) if isinstance(saved, dict) else None


def next_run_time() -> Optional[datetime]:
    job = scheduler.get_job("daily_download_job") if scheduler.running else None
    return job.next_run_time if job is not None else None


def _skip_reason(item: dict, statuses: Dict[str, str], blocked: Set[str], min_duration: int) -> str:
    status = statuses.get(item["id"])
    if status:
        return f"已在历史记录中（{status}）"
    author = normalize_handle(item.get("tweet_account"))
    if author and author in blocked:
        return f"作者 @{author} 已屏蔽"
    duration = item.get("duration")
    if min_duration > 0 and duration is not None and duration < min_duration:
        return f"时长 {duration}s < {min_duration}s"
    if library.find(item["id"], source=item["source"], url_cd=item.get("url_cd") or "", url=item["url"]):
        return "NAS 已有文件"
    return ""


def pick_candidates(rule: dict, proxies, min_duration: int, taken: Set[str]) -> Tuple[List[dict], int]:
    """按规则逐页挑选还没下载过的视频，凑够数量或翻完 3 页为止。返回 (条目, 跳过数)。"""
    limit = rule["max_downloads"]
    per_page = next((size for size in (30, 50, 100) if size >= limit), 100)
    blocked = get_author_sets()[1]
    picked: List[dict] = []
    skipped = 0
    for page in range(1, MAX_PAGES + 1):
        items, has_next = fetch_media_items(
            proxies, source=rule["source"], ranking_range=rule["range"], page=page, per_page=per_page)
        statuses = get_item_statuses(items)
        queued = queue.statuses([item["id"] for item in items])
        for item in items:
            if len(picked) >= limit:
                return picked, skipped
            if item["id"] in taken:
                continue
            taken.add(item["id"])
            reason = _skip_reason(item, statuses, blocked, min_duration)
            if not reason and queued.get(item["id"]) in {*ACTIVE, "canceled"}:
                reason = "已在下载队列中" if queued[item["id"]] != "canceled" else "下载任务曾被取消"
            if reason:
                skipped += 1
                append_log(f"id {item['id']} {reason}，跳过")
                continue
            picked.append(item)
        if not has_next:
            break
    return picked, skipped


def _wait_for(ids: List[str], skipped: int, rejected: int, worker: DownloadQueue) -> Tuple[int, int]:
    """等本次提交的任务全部结束，期间持续更新进度。返回 (成功数, 失败数)。"""
    while True:
        statuses = worker.statuses(ids)
        # 记录被用户清除的任务不再等待
        success = sum(1 for vid in ids if statuses.get(vid, "success") == "success")
        active = [vid for vid in ids if statuses.get(vid) in ACTIVE]
        failed = len(ids) - success - len(active) + rejected
        current = next((vid for vid in active if statuses[vid] == "running"), "")
        _set_progress(total=len(ids) + rejected, done=success + failed, success=success,
                      failed=failed, skipped=skipped, current=current)
        if not active or not worker.alive:
            return success, failed
        worker.wait_change(1.0)


def _rules(cfg: dict) -> List[dict]:
    rules = [{"source": cfg["default_source"], "range": cfg["ranking_range"],
              "max_downloads": cfg["max_daily_downloads"]}]
    rules += [dict(rule) for rule in cfg["extra_rules"] if rule["enabled"]]
    return rules


def _run(cfg: dict) -> str:
    proxies = build_proxies(str(cfg["proxy"]))
    enabled = set(cfg["enabled_sources"])
    rules = _rules(cfg)
    plan = sum(rule["max_downloads"] for rule in rules)
    append_log(f"本次共 {len(rules)} 条规则，计划最多下载 {plan} 个视频（归档={cfg['archive_mode']}）")

    submitted: List[str] = []
    taken: Set[str] = set()
    skipped = rejected = 0
    for rule in rules:
        name = f"{SOURCE_SPECS[rule['source']]['label']}/{rule['range']}"
        if rule["source"] not in enabled:
            append_log(f"规则 {name} 跳过：数据源已关闭")
            continue
        append_log(f"执行规则：{name}（上限 {rule['max_downloads']}）")
        try:
            items, passed = pick_candidates(rule, proxies, cfg["min_duration_seconds"], taken)
        except Exception as exc:
            rejected += 1
            append_log(f"规则 {name} 执行失败：{exc}")
            continue
        skipped += passed
        for result in queue.submit_many((from_feed_item(item) for item in items), origin="schedule"):
            if result["ok"]:
                submitted.append(result["video_id"])
            else:
                rejected += 1
                append_log(f"id {result['video_id']} 无法加入队列：{result['error']}")
        _set_progress(total=len(submitted) + rejected, skipped=skipped, failed=rejected)
    success, failed = _wait_for(submitted, skipped, rejected, queue)
    if not queue.alive:
        return "下载队列已停止，剩余任务将在服务重启后继续"
    return f"任务完成：计划最多 {plan}，成功 {success}，跳过 {skipped}，失败 {failed}"


def run_download_job() -> bool:
    """定时触发的入口。注册之后配置可能已经变化，执行前重新核对。"""
    if not get_current_config()["auto_download_enabled"] or config_error():
        append_log("定时下载已关闭或配置有问题，跳过本次触发")
        return False
    with runtime_lock:
        if runtime_state["is_running"]:
            append_log("任务已在运行中，跳过本次触发")
            return False
        runtime_state["is_running"] = True
    return _run_claimed()


def start_download_job() -> bool:
    """用户手动执行一次；已在执行时返回 False，配置损坏时抛 ConfigBroken。"""
    ensure_usable()
    with runtime_lock:
        if runtime_state["is_running"]:
            return False
        runtime_state["is_running"] = True
    threading.Thread(target=_run_claimed, name="download-job", daemon=True).start()
    return True


def _run_claimed() -> bool:
    started = time.time()
    runtime_state["last_run_time"] = datetime.fromtimestamp(started).strftime("%Y-%m-%d %H:%M:%S")
    _set_progress(total=0, done=0, success=0, skipped=0, failed=0, current="拉取榜单中")
    append_log("开始执行下载任务")
    try:
        result = _run(ensure_usable())
    except Exception as exc:
        result = f"任务异常：{exc}"
    append_log(result)
    try:
        state.set("last_run", {"time": int(started), "result": result})
    except Exception as exc:
        append_log(f"无法保存执行结果：{exc}")
    _set_progress(current="")
    runtime_state["last_result"] = result
    runtime_state["is_running"] = False
    return True


_JOB_ID = "daily_download_job"
_WATCH_ID = "config_watch"
_scheduled = None  # 当前已注册的 cron，None 表示没有注册


def update_schedule(cfg: Dict[str, object]) -> None:
    """按配置注册或撤销定时下载。配置有问题时一律撤销。"""
    global _scheduled
    cron_expr = str(cfg.get("schedule_cron", "0 3 * * *"))
    wanted = cron_expr if cfg.get("auto_download_enabled", True) and not config_error() else None
    if scheduler.get_job(_JOB_ID) is not None:
        scheduler.remove_job(_JOB_ID)
    _scheduled = wanted
    if wanted is None:
        append_log("定时下载已暂停：配置有问题" if config_error() else "定时下载已关闭")
        return
    scheduler.add_job(
        run_download_job,
        trigger=CronTrigger.from_crontab(wanted),
        id=_JOB_ID,
        replace_existing=True,
        coalesce=True,
        # 默认只容忍 1 秒延迟，NAS 休眠唤醒或负载高时会整次漏掉
        misfire_grace_time=3600,
    )
    append_log(f"定时任务已更新：cron={wanted}")


def refresh_schedule() -> None:
    """配置文件可能被直接编辑、损坏或修好，发现变化就重新注册。"""
    cfg = get_current_config()
    wanted = cfg["schedule_cron"] if cfg["auto_download_enabled"] and not config_error() else None
    if wanted != _scheduled:
        update_schedule(cfg)


def watch_config() -> None:
    scheduler.add_job(refresh_schedule, "interval", seconds=60, id=_WATCH_ID, replace_existing=True, coalesce=True)
