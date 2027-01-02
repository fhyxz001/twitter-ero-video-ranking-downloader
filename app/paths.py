"""路径解析。

可用环境变量改变存放位置（容器部署、本地调试和测试都靠它们隔离数据）：
  APP_CONFIG     config.json 的位置，默认在程序目录
  XTOK_TASK_DB   任务与设备数据库，默认 <状态目录>/xtok_tasks.db
  APP_STATE_DIR  状态目录（数据库、下载历史），默认取 XTOK_TASK_DB 所在目录，否则为程序目录
  APP_CACHE_DIR  日志与缩略图缓存目录，默认在程序目录
"""
import os
from pathlib import Path

APP_DIR = Path(__file__).resolve().parent.parent


def _env_path(name: str):
    value = os.getenv(name, "").strip()
    return Path(value).expanduser() if value else None


CONFIG_PATH = _env_path("APP_CONFIG") or APP_DIR / "config.json"
STATIC_PATH = APP_DIR / "static"
VUE_DIST = STATIC_PATH / "dist"

_task_db = _env_path("XTOK_TASK_DB")
STATE_DIR = _env_path("APP_STATE_DIR") or (_task_db.parent if _task_db else APP_DIR)
TASK_DB_PATH = _task_db or STATE_DIR / "xtok_tasks.db"
HISTORY_DB_PATH = STATE_DIR / "history.db"
# 旧版本固定把下载历史放在程序目录，容器重建时会丢失
LEGACY_HISTORY_DB_PATH = APP_DIR / "history.db"

CACHE_DIR = _env_path("APP_CACHE_DIR") or APP_DIR
