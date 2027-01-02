"""把旧版存在容器内部的下载历史搬进持久目录。

  python -m app.migrate_history /legacy/history.db

由 update.sh 在重建容器前调用。先在临时文件里完成复制和校验，最后一步才替换正式文件；
任何一步失败都返回非零退出码，正式位置不留下半成品，可以反复重试。
"""
import os
import shutil
import sqlite3
import sys
import tempfile
from contextlib import closing
from pathlib import Path
from typing import Dict

_TABLES = ("videos", "authors")


class MigrationError(sqlite3.Error):
    pass


def _counts(db: sqlite3.Connection) -> Dict[str, int]:
    """各表的记录数；没有的表不出现。"""
    present = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    return {name: db.execute(f"SELECT count(*) FROM {name}").fetchone()[0] for name in _TABLES if name in present}


def target_counts(target: Path) -> Dict[str, int]:
    if not target.exists() or target.stat().st_size == 0:
        return {}
    with closing(sqlite3.connect(target)) as db:
        return _counts(db)


def migrate(source: Path, target: Path) -> int:
    """迁移并返回视频记录数；目标已有记录时不覆盖，返回 0。"""
    source, target = Path(source), Path(target)
    partial = target.with_name(target.name + ".migrating")
    try:
        if not source.is_file():
            raise MigrationError("找不到旧的下载历史")
        if any(target_counts(target).values()):
            return 0
        target.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=target.parent, prefix=".history-") as folder:
            # 来源可能是只读挂载，而 WAL 模式的库必须能写才能打开，所以先整份复制出来
            copy = Path(folder) / "history.db"
            for suffix in ("", "-wal"):
                part = source.with_name(source.name + suffix)
                if part.is_file():
                    shutil.copyfile(part, copy.with_name(copy.name + suffix))
            partial.unlink(missing_ok=True)
            with closing(sqlite3.connect(copy)) as old, closing(sqlite3.connect(partial)) as new:
                if old.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
                    raise MigrationError("旧的下载历史已损坏")
                expected = _counts(old)
                if "videos" not in expected:
                    raise MigrationError("这不是下载历史数据库")
                old.backup(new)
                new.execute("PRAGMA journal_mode=DELETE")
                if new.execute("PRAGMA integrity_check").fetchone()[0] != "ok" or _counts(new) != expected:
                    raise MigrationError("迁移后的数据与原来不一致")
        for suffix in ("-wal", "-shm"):
            target.with_name(target.name + suffix).unlink(missing_ok=True)
        os.replace(partial, target)
        return expected["videos"]
    except MigrationError:
        partial.unlink(missing_ok=True)
        raise
    except (sqlite3.Error, OSError) as exc:
        partial.unlink(missing_ok=True)
        raise MigrationError(f"下载历史迁移失败：{exc}") from exc


def main() -> int:
    from app.paths import APP_DIR, HISTORY_DB_PATH

    if len(sys.argv) != 2:
        print(__doc__, file=sys.stderr)
        return 2
    if HISTORY_DB_PATH.parent == APP_DIR:
        print("没有设置 XTOK_TASK_DB，下载历史会存在容器内部，重建后仍会丢失。请先更新 docker-compose.yml。", file=sys.stderr)
        return 1
    try:
        count = migrate(Path(sys.argv[1]), HISTORY_DB_PATH)
    except MigrationError as exc:
        print(exc, file=sys.stderr)
        return 1
    print(f"已迁移 {count} 条下载历史" if count else "持久目录里已有下载历史，无需迁移")
    return 0


if __name__ == "__main__":
    sys.exit(main())
