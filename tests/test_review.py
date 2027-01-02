"""独立复查发现的问题，逐条对应一个能复现原缺陷的用例。编号与复查报告一致。"""
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import patch

from support import ROOT, WORKDIR, AppTestCase, Client, ServerTestCase, wait_until

from app import config, downloader, history, sources, sync, transfer
from app.library import library
from app.state import StateDB, state
from app.xtok_download import DownloadQueue, QueueFull, TaskConflict
from fake_sources import make_mp4
from test_xtok_download import NUMBER, SOURCES, VIDEO_URL, QueueTestCase, video


def now() -> int:
    return int(time.time())


def change(kind, key, when, deleted=False, **data):
    return {"kind": kind, "key": key, "updated_at": when, "deleted": deleted, "data": data}


class R01SameStemTests(ServerTestCase):
    """1. 删除一个视频时，不能连带删掉同名的另一个视频。"""

    def setUp(self):
        super().setUp()
        for name, data in {"two.mp4": make_mp4(), "two.mkv": b"another movie", "two.jpg": b"cover",
                           "two.meta.json": json.dumps({"id": "two", "title": "共用"}).encode(),
                           "two.png": b"user picture"}.items():
            (self.downloads / name).write_bytes(data)
        os.utime(self.downloads / "two.png", (1, 1))
        library.invalidate()

    def _names(self):
        return sorted(p.name for p in self.downloads.iterdir())

    def test_web_lists_and_deletes_exactly_one(self):
        items = self.http.get("/api/poster").json()["items"]
        self.assertEqual(sorted(i["video"] for i in items), ["two.mkv", "two.mp4"])
        before = self._names()
        # 旧参数按主文件名删除，分不清是哪一个，已经去掉；旧网页发来时什么都不删
        self.assertEqual(self.http.post("/api/poster/delete", {"stems": ["two"]}).status_code, 422)
        self.assertEqual(self._names(), before)

        reply = self.http.post("/api/poster/delete", {"videos": ["two.mp4"]}).json()
        self.assertEqual((reply["deleted"], sorted(reply["kept"])), (["two.mp4"], ["two.jpg", "two.meta.json"]))
        self.assertEqual(self._names(), ["two.jpg", "two.meta.json", "two.mkv", "two.png"])
        self.assertEqual(history.get_status_map(["two"]), {})  # 还有一份在，不能记成已删除

        reply = self.http.post("/api/poster/delete", {"videos": ["two.mkv"]}).json()
        self.assertEqual(sorted(reply["deleted"]), ["two.jpg", "two.meta.json", "two.mkv"])
        self.assertEqual(self._names(), ["two.png"])  # 没有展示过的图片不动
        self.assertEqual(history.get_status_map(["two"]), {"two": "deleted"})

    def test_phone_delete_follows_the_same_rule(self):
        phone = self.pair()
        items = phone.get("/api/xtok/library?sort=size_desc").json()["items"]
        self.assertEqual(len(items), 2)
        phone.delete(f"/api/xtok/library/{items[0]['key']}")
        self.assertEqual(self._names(), ["two.jpg", "two.meta.json", "two.mkv", "two.png"])

    def test_delete_rejects_names_that_are_not_listed_videos(self):
        for name in ("two.jpg", "../two.mp4", "two", "nothing.mp4", ""):
            with self.subTest(name=name):
                before = self._names()
                self.assertIn(self.http.post("/api/poster/delete", {"videos": [name]}).status_code, (400, 404))
                self.assertEqual(self._names(), before)


class R02CancelTests(QueueTestCase):
    """2. 取消与发布互斥：返回了已取消，就绝不会再变成成功。"""

    def test_cancel_after_transfer_before_publish(self):
        fetch = self.queue.fetch

        def fetch_then_cancel(*args, **kwargs):
            size = fetch(*args, **kwargs)
            self.assertEqual(self.queue.cancel(NUMBER)["status"], "canceled")
            return size

        self.queue.fetch = fetch_then_cancel
        self.queue.submit(video())
        self.queue.run_one()
        self.assertEqual(self.queue.get(NUMBER)["status"], "canceled")
        self.assertEqual(list(self.downloads.iterdir()), [])
        self.assertEqual(history.get_status_map([NUMBER]), {})
        self.queue.fetch = fetch
        self.queue.retry(NUMBER)
        self.drain()
        self.assertEqual(self.queue.get(NUMBER)["status"], "success")

    def test_cancel_while_saving_is_refused(self):
        outcome = []

        def slow_cover(handler, path, query):
            try:
                outcome.append(self.queue.cancel(NUMBER)["status"])
            except TaskConflict as exc:
                outcome.append(str(exc))
            handler.reply(404, "gone")

        self.fake.overrides = {"https://pbs.twimg.com/": slow_cover}
        self.queue.submit(video())
        self.queue.run_one()
        self.assertEqual(outcome, ["视频已下载完成，正在保存，无法取消"])
        self.assertEqual(self.queue.get(NUMBER)["status"], "success")

    def test_random_cancel_timing_never_lies(self):
        self.queue.start()
        self.addCleanup(self.queue.stop)
        for index in range(40):
            video_id = f"race-{index}"
            self.queue.submit(video(video_id=video_id, thumbnail=""))
            time.sleep(index % 8 * 0.004)
            try:
                promised = self.queue.cancel(video_id)["status"]
            except TaskConflict:
                promised = "success"
            final = wait_until(lambda: (t := self.queue.get(video_id))["status"] in {"success", "canceled"} and t)
            time.sleep(0.02)
            final = self.queue.get(video_id)
            self.assertEqual(final["status"], promised)
            self.assertEqual((self.downloads / f"{video_id}.mp4").exists(), promised == "success")


class R03ConflictTests(QueueTestCase):
    """3. 目标位置是别的视频时报冲突，原文件和附属文件一个字节都不动。"""

    def _snapshot(self):
        return {p.name: p.read_bytes() for p in self.downloads.iterdir()}

    def test_foreign_video_with_same_name(self):
        (self.downloads / "existing.mp4").write_bytes(b"user archive bytes")
        (self.downloads / "existing.meta.json").write_text(
            json.dumps({"id": "oldrecord", "title": "user archive"}), encoding="utf-8")
        library.invalidate()
        before = self._snapshot()
        self.queue.submit(video(video_id="existing", title="feed title"))
        self.drain()
        task = self.queue.get("existing")
        self.assertEqual(task["status"], "failed")
        self.assertIn("同名文件", task["error"])
        self.assertEqual(self._snapshot(), before)
        self.assertEqual(history.get_status_map(["existing"]), {})
        self.assertEqual(self.fake.count("https://video.twimg.com/"), 0)  # 能提前发现就不必白下载

    def test_foreign_sidecar_without_video(self):
        (self.downloads / "existing.meta.json").write_text(json.dumps({"id": "oldrecord"}), encoding="utf-8")
        before = self._snapshot()
        self.queue.submit(video(video_id="existing"))
        self.drain()
        self.assertEqual(self.queue.get("existing")["status"], "failed")
        self.assertEqual(self._snapshot(), before)

    def test_own_edited_metadata_is_kept_on_redownload(self):
        mine = json.dumps({"id": NUMBER, "title": "我改过的标题"}, ensure_ascii=False)
        (self.downloads / f"{NUMBER}.meta.json").write_text(mine, encoding="utf-8")
        self.queue.submit(video())
        self.drain()
        self.assertEqual(self.queue.get(NUMBER)["status"], "success")
        self.assertEqual((self.downloads / f"{NUMBER}.meta.json").read_text(encoding="utf-8"), mine)

    def test_file_appearing_during_download(self):
        """下载途中有人放进同名文件：能确认是同一条就复用，原文件不动。"""
        target = self.downloads / f"{NUMBER}.mp4"
        fetch = self.queue.fetch

        def fetch_while_user_copies(*args, **kwargs):
            size = fetch(*args, **kwargs)
            target.write_bytes(b"copied by user")
            return size

        self.queue.fetch = fetch_while_user_copies
        self.queue.submit(video())
        self.drain()
        self.assertEqual(self.queue.get(NUMBER)["status"], "success")
        self.assertEqual(self._snapshot(), {target.name: b"copied by user"})

    def test_empty_user_file_is_not_removed(self):
        target = self.downloads / f"{NUMBER}.mp4"
        target.write_bytes(b"")
        self.queue.submit(video())
        self.drain()
        self.assertEqual(self.queue.get(NUMBER)["status"], "failed")
        self.assertEqual(target.read_bytes(), b"")


class R04BrokenConfigTests(ServerTestCase):
    """4. 配置损坏时不按默认值执行任务，也不让局部保存冲掉原文件。"""

    def setUp(self):
        super().setUp()
        self.path = Path(config.CONFIG_PATH)
        self.addCleanup(lambda: downloader.update_schedule({"auto_download_enabled": False}))

    def _job(self):
        return downloader.scheduler.get_job("daily_download_job")

    def _break(self):
        self.path.write_text('{"download_root": "/data/mine",', encoding="utf-8")

    def test_registered_job_rechecks_before_running(self):
        self.save_config(auto_download_enabled=True)
        downloader.update_schedule(config.load_config())
        callback = self._job().func
        for prepare in (self._break, lambda: self.save_config(auto_download_enabled=False)):
            prepare()
            with patch("app.downloader._run") as run:
                callback()
            run.assert_not_called()

    def test_schedule_follows_the_file(self):
        self._break()
        downloader.update_schedule(config.load_config())
        self.assertIsNone(self._job())
        self.save_config(auto_download_enabled=True, schedule_cron="5 4 * * *")
        downloader.refresh_schedule()
        self.assertIsNotNone(self._job())
        self._break()
        downloader.refresh_schedule()
        self.assertIsNone(self._job())

    def test_partial_saves_and_downloads_are_refused(self):
        phone = self.pair()
        self._break()
        broken = self.path.read_bytes()
        self.assertEqual(self.http.post("/api/waterfall/settings", {"per_page": 50}).status_code, 409)
        self.assertEqual(self.http.post("/save-quick", {"download_root": str(self.downloads)}).status_code, 409)
        self.assertEqual(self.http.post("/run-now").status_code, 409)
        self.assertEqual(phone.post("/api/xtok/run-now").status_code, 409)
        self.assertEqual(phone.post("/api/xtok/downloads", {**video(), "request_id": "r"}).status_code, 503)
        batch = self.http.post("/api/admin/queue", {"items": [video()]})
        self.assertEqual(batch.status_code, 503)
        self.assertEqual(self.path.read_bytes(), broken)
        # 在设置页提交完整设置属于明确恢复：先备份原文件，再写入
        self.assertEqual(self.http.post("/save", {"download_root": str(self.downloads)}).status_code, 200)
        self.assertIsNone(self.http.get("/status").json()["config_error"])
        backups = [p for folder in (self.path.parent, config.BACKUP_DIR) for p in folder.glob("config.json.broken-*")]
        self.assertIn(broken, [p.read_bytes() for p in backups])

    def test_full_save_needs_a_backup(self):
        self._break()
        broken = self.path.read_bytes()
        with patch("app.config.shutil.copyfile", side_effect=OSError(28, "No space left")):
            reply = self.http.post("/save", {"download_root": str(self.downloads)})
        self.assertEqual(reply.status_code, 400)
        self.assertIn("备份", reply.json()["error"])
        self.assertEqual(self.path.read_bytes(), broken)

    def test_queue_waits_for_a_usable_config(self):
        queue = DownloadQueue()
        queue.recover()
        queue.submit(video())
        self._break()
        self.assertFalse(queue.run_one())
        self.assertEqual(queue.counts()["pending"], 1)

    def test_odd_json_types_do_not_crash(self):
        for raw in ({"known_sources": [["x"], {"a": 1}, 3]}, {"enabled_sources": [{"a": 1}, None, "twiidol"]},
                    {"extra_rules": [{"range": ["x"], "max_downloads": {"a": 1}}, 5]}, {"waterfall_per_page": [1]},
                    {"min_duration_seconds": float("inf")}, {"default_source": ["a"]}):
            with self.subTest(raw=raw):
                self.path.write_text(json.dumps({"download_root": str(self.downloads), **raw}), encoding="utf-8")
                self._swap(config, "_config_cache", None)
                self.assertEqual(config.load_config()["download_root"], str(self.downloads))

    def test_invalid_cron_pauses_instead_of_using_default_time(self):
        self.path.write_text(json.dumps({"download_root": str(self.downloads), "schedule_cron": "每天三点"}),
                             encoding="utf-8")
        downloader.refresh_schedule()
        self.assertIsNone(self._job())
        written = self.path.read_bytes()
        self.assertEqual(self.http.post("/api/waterfall/settings", {"per_page": 50}).status_code, 409)
        self.assertEqual(self.path.read_bytes(), written)
        self.assertEqual(self.http.post("/save", {"download_root": str(self.downloads)}).status_code, 200)
        backups = [p.read_bytes() for folder in (self.path.parent, config.BACKUP_DIR)
                   for p in folder.glob("config.json.broken-*")]
        self.assertIn(written, backups)


class R05AuthorTests(AppTestCase):
    """5. 手机同步和定时下载看到的是同一份关注与屏蔽名单。"""

    def test_scheduler_always_sees_latest_relation(self):
        moment = now() - 100
        sync.exchange(0, [change("author", "someone", moment, handle="Someone", relation="follow")], "a")
        sync.exchange(0, [change("author", "someone", moment + 10, handle="Someone", relation="block")], "b")
        sync.exchange(0, [change("author", "someone", moment, handle="Someone", relation="follow")], "a")
        self.assertEqual(downloader.get_author_sets(), (set(), {"someone"}))

    def test_history_database_failure_cannot_split_the_lists(self):
        with patch("app.history._connect", side_effect=sqlite3.OperationalError("disk I/O error")):
            try:
                sync.exchange(0, [change("author", "someone", now(), handle="Someone", relation="block")], "b")
            except sqlite3.Error:
                pass
        sync.exchange(0, [change("author", "someone", now() - 5, handle="Someone", relation="block")], "b")
        self.assertEqual(downloader.get_author_sets()[1], {"someone"})


class R06SettlementTests(QueueTestCase):
    """6. 写结果时数据库出错，任务不能停在没人处理的 running。"""

    def test_transient_database_error_while_finishing(self):
        failures = [2]
        connect, record = StateDB.connect, self.queue._record
        armed = threading.Event()

        def arm(*args):
            record(*args)
            armed.set()

        @contextmanager
        def flaky(db, write=False):
            if write and armed.is_set() and failures[0]:
                failures[0] -= 1
                raise sqlite3.OperationalError("database is locked")
            with connect(db, write) as handle:
                yield handle

        self.queue.submit(video())
        with patch.object(self.queue, "_record", arm), patch.object(StateDB, "connect", flaky):
            try:
                self.queue.run_one()
            except sqlite3.Error:
                pass
        self.assertEqual(failures, [0])
        self.assertEqual(self.queue.get(NUMBER)["status"], "success")

    def test_orphaned_running_task_is_picked_up_again(self):
        self.queue.submit(video())
        self.queue._claim()
        self.queue._running.clear()
        self.queue.requeue_orphans()
        self.drain()
        self.assertEqual(self.queue.get(NUMBER)["status"], "success")

    def test_restart_after_publishing_still_records_history(self):
        self.queue.submit(video())
        with patch.object(self.queue, "_record", side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                self.queue.run_one()
        self.assertTrue((self.downloads / f"{NUMBER}.meta.json").exists())
        restarted = DownloadQueue()
        restarted.recover()
        library.invalidate()
        restarted.run_one()
        self.assertEqual(restarted.get(NUMBER)["status"], "success")
        self.assertEqual(history.get_status_map([NUMBER]), {NUMBER: "downloaded"})


def _bash():
    """Windows 上避开 System32 里的 WSL 启动器，只用 Git 自带的 bash。"""
    if os.name != "nt":
        return shutil.which("bash")
    git = shutil.which("git")
    for base in Path(git).resolve().parents if git else ():
        if (base / "bin" / "bash.exe").is_file():
            return str(base / "bin" / "bash.exe")
    return None


@unittest.skipUnless(_bash(), "没有可用的 bash")
class R07UpdateScriptTests(unittest.TestCase):
    """7. 迁移失败必须停下，不能重建容器。用假的 docker / git 跑真实脚本。"""

    DOCKER = r"""#!/bin/bash
echo "docker $*" >> "$CALLS"
case "$*" in
  "ps -aq"*|"ps -a -q"*) [ -n "$HAS_CONTAINER" ] && echo abc123 ;;
  "inspect"*) echo "${RUNNING:-true}" ;;
  "diff"*) [ "$FAIL" = diff ] && exit 1; echo "C /app"; [ -n "$HAS_HISTORY" ] && echo "A /app/history.db" ;;
  "cp"*) [ "$FAIL" = cp ] && exit 1; echo data > "${@: -1}/history.db" ;;
  "stop"*) [ "$FAIL" = stop ] && exit 1 ;;
  "compose pull"*) [ "$FAIL" = pull ] && exit 1 ;;
  "compose run"*) [ "$FAIL" = migrate ] && exit 1 ;;
esac
exit 0
"""

    def _run(self, **env):
        base = Path(subprocess.list2cmdline([str(WORKDIR)])) / f"update-{time.monotonic_ns()}"
        (base / "bin").mkdir(parents=True)
        (base / "repo").mkdir()
        (base / "repo" / "update.sh").write_bytes((ROOT / "update.sh").read_bytes().replace(b"\r\n", b"\n"))
        (base / "repo" / "config.json").write_text("{}", encoding="utf-8")
        (base / "bin" / "docker").write_bytes(self.DOCKER.encode())
        (base / "bin" / "git").write_bytes(b"#!/bin/bash\necho \"git $*\" >> \"$CALLS\"\n[ \"$1\" = rev-parse ] && echo master\nexit 0\n")
        for name in ("docker", "git"):
            (base / "bin" / name).chmod(0o755)
        calls = base / "calls.txt"
        calls.touch()
        script = 'export PATH="$(cd ../bin && pwd):$PATH"; bash ./update.sh'
        done = subprocess.run([_bash(), "-c", script], cwd=base / "repo", capture_output=True, timeout=60,
                              env={**os.environ, "CALLS": calls.as_posix(), **env})
        return done, calls.read_text(encoding="utf-8").splitlines()

    def test_any_migration_failure_keeps_old_container(self):
        for step in ("diff", "stop", "cp", "migrate", "pull"):
            with self.subTest(step=step):
                done, calls = self._run(HAS_CONTAINER="1", HAS_HISTORY="1", FAIL=step)
                self.assertNotEqual(done.returncode, 0)
                self.assertFalse([c for c in calls if c.startswith("docker compose up")], calls)
                if step in ("cp", "migrate"):
                    self.assertIn("docker start", " ".join(calls))  # 旧服务恢复运行

    def test_stopped_container_is_migrated_too(self):
        done, calls = self._run(HAS_CONTAINER="1", HAS_HISTORY="1", RUNNING="false")
        self.assertEqual(done.returncode, 0, done.stderr)
        order = [next(i for i, c in enumerate(calls) if c.startswith(p))
                 for p in ("docker cp", "docker compose run", "docker compose up")]
        self.assertEqual(order, sorted(order))

    def test_daily_update_skips_migration(self):
        for env in ({}, {"HAS_CONTAINER": "1"}):
            with self.subTest(env=env):
                done, calls = self._run(**env)
                self.assertEqual(done.returncode, 0, done.stderr)
                self.assertFalse([c for c in calls if "compose run" in c or c.startswith("docker stop")])
                self.assertTrue([c for c in calls if c.startswith("docker compose up")])


class R07HistoryMigrationTests(AppTestCase):
    def _legacy(self, rows=3):
        path = self.base / "old" / "history.db"
        path.parent.mkdir()
        target = history.DB_PATH
        history.DB_PATH = path
        history._initialized_path = None
        for index in range(rows):
            history.record_video_status(f"v{index}", "deleted")
        with history._connect() as db:
            db.execute("INSERT INTO authors VALUES ('friend','Friend','follow','','2026-01-01 00:00:00')")
        history.DB_PATH = target
        history._initialized_path = None
        return path

    def test_migration_is_verified_and_repeatable(self):
        from app import migrate_history

        source = self._legacy()
        self.assertEqual(migrate_history.migrate(source, history.DB_PATH), 3)
        self.assertEqual(len(history.get_status_map(["v0", "v1", "v2"])), 3)
        history.record_video_status("newer", "ignored")
        self.assertEqual(migrate_history.migrate(source, history.DB_PATH), 0)  # 已有记录，不再覆盖
        self.assertEqual(history.get_status_map(["newer"]), {"newer": "ignored"})
        self.assertEqual(downloader.get_author_sets()[0], {"friend"})

    def test_failure_leaves_no_half_finished_database(self):
        from app import migrate_history

        broken = self.base / "broken.db"
        broken.write_bytes(b"SQLite format 3\0" + b"garbage" * 500)
        with self.assertRaises(migrate_history.MigrationError):
            migrate_history.migrate(broken, history.DB_PATH)
        self.assertFalse(Path(history.DB_PATH).exists())
        self.assertEqual(migrate_history.migrate(self._legacy(), history.DB_PATH), 3)

    def test_empty_target_left_by_earlier_failure_is_replaced(self):
        from app import migrate_history

        sqlite3.connect(history.DB_PATH).close()
        Path(history.DB_PATH).touch()
        self.assertEqual(migrate_history.migrate(self._legacy(), history.DB_PATH), 3)


class R08AliasTests(ServerTestCase):
    """8. 用旧 ID 存下的文件，播放、删除、历史都认同一条视频。"""

    CASES = (
        ("1900000000000000009", {"id": "1900000000000000009", "url_cd": "T3L2dYtECj", "source": "pektino"},
         video(video_id="T3L2dYtECj", url_cd="T3L2dYtECj")),
        ("summer%20clip", {"id": "summer%20clip", "source": "pektino"},
         video(video_id="cd686c40ef4199e5", url="https://pektino.com/files/summer%20clip.mp4")),
    )

    def test_old_player_endpoint_and_delete(self):
        phone = self.pair()
        for delete_from in ("phone", "web"):
            for name, meta, item in self.CASES:
                with self.subTest(name=name, delete_from=delete_from):
                    (self.downloads / f"{name}.mp4").write_bytes(make_mp4())
                    (self.downloads / f"{name}.meta.json").write_text(json.dumps(meta), encoding="utf-8")
                    library.invalidate()
                    history.remove_video_record(item["video_id"])
                    history.record_video_status(name, "downloaded", url_cd=meta.get("url_cd", ""))
                    task = phone.post("/api/xtok/downloads",
                                      {**item, "request_id": f"{delete_from}-{name}"}).json()
                    self.assertTrue(task["playable"])
                    self.assertEqual(phone.get(f"/api/xtok/downloads/{task['id']}/file").status_code, 200)
                    if delete_from == "phone":
                        phone.delete(f"/api/xtok/library/{task['media_key']}")
                    else:
                        self.http.post("/api/poster/delete", {"videos": [f"{name}.mp4"]})
                    row = {"id": item["video_id"], "source": "pektino", "url": item["url"],
                           "url_cd": item.get("url_cd", "")}
                    self.assertEqual(history.get_item_statuses([row]), {item["video_id"]: "deleted"})
                    self.assertEqual(phone.get("/api/xtok/downloads").json()["tasks"], [])


class R09MissingFileTests(QueueTestCase):
    """9. 文件被移走后，列表、统计和清理用同一个状态。"""

    def test_counts_and_clear_agree_with_list(self):
        self.queue.submit(video())
        self.drain()
        path = self.downloads / f"{NUMBER}.mp4"
        content = path.read_bytes()
        path.unlink()
        tasks, counts = self.queue.list()
        self.assertEqual((tasks[0]["status"], counts["failed"], counts["success"]), ("failed", 1, 0))
        self.assertEqual(self.queue.clear("success"), 0)
        # 文件放回来（例如重新挂载）后自动恢复
        path.write_bytes(content)
        library.invalidate()
        tasks, counts = self.queue.list()
        self.assertEqual((tasks[0]["status"], counts["success"]), ("success", 1))
        path.unlink()
        self.assertEqual(self.queue.clear("failed"), 1)

    def test_unavailable_mount_does_not_fail_everything(self):
        self.queue.submit(video())
        self.drain()
        moved = self.base / "offline"
        self.downloads.rename(moved)
        library.invalidate()
        self.queue.list()
        moved.rename(self.downloads)
        library.invalidate()
        with state.connect() as db:
            self.assertEqual(db.execute("SELECT status FROM jobs").fetchone()[0], "success")


class R10RetryCapacityTests(QueueTestCase):
    """10. 重试与提交共用容量上限。"""

    def test_retry_respects_limit(self):
        module = sys.modules["app.xtok_download"]
        self._swap(module, "MAX_ACTIVE", 2)
        self.queue.submit(video())
        self.queue.cancel(NUMBER)
        self.queue.submit(SOURCES["twiidol"])
        self.queue.submit(SOURCES["twiclip"])
        with self.assertRaises(QueueFull):
            self.queue.retry(NUMBER)
        self.assertEqual(self.queue.counts()["pending"], 2)


class R11IsolationTests(ServerTestCase):
    """11. 一条数据有问题，不影响同一批里的其他条。"""

    def test_batch_download(self):
        phone = self.pair()
        good = {**video(), "request_id": "ok"}
        items = [good, None, "text", {**SOURCES["twiidol"]}, {**SOURCES["twiclip"], "request_id": "c", "clip_id": "abc"},
                 {"request_id": "d"}]
        results = phone.post("/api/xtok/downloads/batch", {"items": items}).json()["results"]
        self.assertEqual([r["ok"] for r in results], [True, False, False, False, False, False])
        self.assertTrue(all(r["code"] == "invalid" and r["error"] for r in results[1:]))
        self.assertIn("request_id", results[3]["error"])
        self.assertIn("clip_id", results[4]["error"])
        web = self.http.post("/api/admin/queue", {"items": [None, SOURCES["twiidol"]]}).json()["results"]
        self.assertEqual([r["ok"] for r in web], [False, True])  # 网页可以省略 request_id
        self.assertEqual(phone.post("/api/xtok/downloads",
                                    {**SOURCES["twiclip"], "request_id": "e", "clip_id": "abc"}).status_code, 400)
        self.assertEqual(phone.post("/api/xtok/downloads/batch", {"items": "x"}).status_code, 400)
        self.assertEqual(phone.post("/api/xtok/downloads/batch", {"items": [good] * 101}).status_code, 400)

    def test_sync_changes(self):
        phone, other = self.pair("A"), self.pair("B")
        changes = [
            change("like", "good", now(), title="t"), {"kind": "like", "key": "no-time"}, None, 7,
            change("author", "x", now(), handle=["x"], relation={"a": 1}), change("like", "nan", "soon"),
            change("like", "odd", now(), title="\ud800坏字符"), change("author", "ok", now(), handle="Ok", relation="block"),
        ]
        body = json.dumps({"cursor": 0, "changes": changes})
        reply = phone("POST", "/api/xtok/sync", data=body, headers={"Content-Type": "application/json"})
        self.assertEqual(reply.status_code, 200, reply.text)
        self.assertEqual([r["key"] for r in reply.json()["rejected"]], ["no-time", "", "", "x", "nan"])
        pulled = other.post("/api/xtok/sync", {"cursor": 0, "changes": []})
        self.assertEqual({c["key"] for c in pulled.json()["changes"]}, {"good", "odd", "ok"})


class R12SyncPageTests(AppTestCase):
    """12. 纠正记录也算在 500 条以内，而且不漏数据。"""

    def test_page_never_exceeds_limit(self):
        moment = now() - 1000
        sync.exchange(0, [change("like", f"old{n}", moment) for n in range(3)], "b")
        cursor = sync.exchange(0, [], "a")["cursor"]
        for start in (0, 300):
            sync.exchange(0, [change("like", f"v{n}", moment) for n in range(start, start + 300)], "b")
        seen, pages = set(), 0
        stale = [change("like", f"old{n}", moment - 5) for n in range(3)]
        while True:
            reply = sync.exchange(cursor, stale, "a")
            stale, pages = [], pages + 1
            self.assertLessEqual(len(reply["changes"]), sync.MAX_CHANGES)
            seen |= {c["key"] for c in reply["changes"]}
            cursor = reply["cursor"]
            if not reply["has_more"]:
                break
        self.assertEqual((len(seen), pages), (603, 2))


class R13PagingTests(AppTestCase):
    """13. 刷新首页后，后续页不能再用旧缓存；TwiClip 按实际行数翻页。"""

    def _ids(self, page, **kwargs):
        return [i["id"] for i in sources.fetch_twiidol_media(None, "weekly", page, 30, **kwargs)[0]]

    def test_refresh_drops_later_pages(self):
        first, second = self._ids(1), self._ids(2)
        original = self.fake._item
        self.fake._item = lambda index: original(index - 30 if index >= 230 else index + 60)
        refreshed = self._ids(1, refresh=True)
        self.assertNotEqual(refreshed, first)
        self.assertEqual(set(refreshed) & set(self._ids(2)), set())

    def test_twiclip_offset_counts_returned_rows(self):
        rows = [{"id": f"clip-{n:04d}"} for n in range(120)]

        def reply(handler, path, query):
            start = int(query["offset"])
            handler.reply(200, json.dumps({"items": rows[start:start + 41], "total": 120}), "application/json")

        self.fake.overrides = {"https://twiclip.app/api/clips": reply}
        seen = []
        for page in (1, 2, 3):
            items, more = sources.fetch_twiclip_media(None, "daily", page)
            seen += [i["id"] for i in items]
        self.assertEqual((len(seen), len(set(seen)), more), (120, 120, False))


class R14PektinoPauseTests(AppTestCase):
    """14. Pektino 触发限制后同样暂停，不改走网页绕过。"""

    def test_restriction_pauses_without_fallback(self):
        for status in (403, 429, 451):
            with self.subTest(status=status):
                sources.clear_source_caches()
                self.fake.requests.clear()
                self.fake.overrides = {"https://pektino.com/api/media": lambda h, p, q, s=status: h.reply(s, "slow down")}
                for _ in range(2):
                    with self.assertRaisesRegex(ValueError, "暂停"):
                        sources.fetch_media_items(None, "pektino", "daily")
                with self.assertRaisesRegex(ValueError, "暂停"):
                    sources.fetch_media_items(None, "pektino", "treasure")
                self.assertEqual(len(self.fake.requests), 1)
        self.fake.overrides = {}
        self.assertTrue(sources.probe_media_source(None, "pektino")["ok"])
        self.assertTrue(sources.fetch_media_items(None, "pektino", "daily")[0])


class R15DiskSpaceTests(QueueTestCase):
    """15. 大小未知或多个任务同时下载时，也要守住保留空间。"""

    def _usage(self, free):
        return shutil._ntuple_diskusage(free * 2, free, free)

    def test_unknown_length_stops_before_filling_disk(self):
        data = make_mp4(size=12 * 1024 * 1024)

        def unknown_length(handler, path, query):
            handler.send_response(200)
            handler.send_header("Content-Type", "video/mp4")
            handler.send_header("Connection", "close")
            handler.end_headers()
            handler.wfile.write(data)
            handler.close_connection = True

        self.fake.overrides = {"https://video.twimg.com/": unknown_length}
        part = self.downloads / ".a.part"
        free = [9 * 1024 * 1024]
        written = lambda: part.stat().st_size if part.exists() else 0
        with patch("app.transfer.shutil.disk_usage", lambda path: self._usage(free[0] - written())):
            with self.assertRaisesRegex(transfer.TransferError, "空间不足"):
                transfer.stream_to_file(VIDEO_URL, part, policy=lambda u, h: u)
        self.assertFalse(part.exists())
        free[0] = 200 * 1024 * 1024
        with patch("app.transfer.shutil.disk_usage", lambda path: self._usage(free[0] - written())):
            self.assertEqual(transfer.stream_to_file(VIDEO_URL, part, policy=lambda u, h: u), len(data))

    def test_parallel_downloads_share_the_budget(self):
        size = 200_000
        self.fake.speed = 100_000
        outcomes = []

        def run(index):
            try:
                transfer.stream_to_file(VIDEO_URL, self.downloads / f".p{index}.part", policy=lambda u, h: u)
                outcomes.append("ok")
            except transfer.TransferError as exc:
                outcomes.append(str(exc))

        with patch("app.transfer.shutil.disk_usage", lambda path: self._usage(int(size * 1.9))):
            threads = [threading.Thread(target=run, args=(n,)) for n in range(2)]
            for thread in threads:
                thread.start()
                time.sleep(0.2)
            for thread in threads:
                thread.join(20)
        self.assertEqual(sorted(outcomes), ["NAS 磁盘空间不足", "ok"])


class R16ResponsivenessTests(ServerTestCase):
    """16. 大量慢速中转和站点排队时，普通接口仍然很快。"""

    def test_slow_upstreams_do_not_block_other_requests(self):
        release = threading.Event()
        self.addCleanup(release.set)

        def stuck(handler, path, query):
            release.wait(20)
            handler.reply(404, "late")

        def dripping(handler, path, query):
            handler.send_response(200)
            handler.send_header("Content-Type", "video/mp4")
            handler.send_header("Content-Length", "1000000")
            handler.end_headers()
            handler.wfile.write(b"x" * 10)
            handler.wfile.flush()
            release.wait(20)
            handler.close_connection = True

        self.fake.overrides = {"https://www.twiidol.com/": stuck, "https://video.twimg.com/stuck": stuck,
                               "https://video.twimg.com/drip": dripping}
        paths = ["/api/waterfall?source=twiidol&page=%d", "/api/waterfall/proxy-video?url=https://video.twimg.com/stuck%d.mp4",
                 "/api/waterfall/proxy-video?url=https://video.twimg.com/drip%d.mp4"]

        def hold(path):
            try:
                Client(self.http.base_url).get(path, timeout=25)
            except Exception:
                pass

        with ThreadPoolExecutor(180) as pool:
            for index in range(60):
                for path in paths:
                    pool.submit(hold, path % (index + 1))
            time.sleep(1.5)
            slowest = 0.0
            for path in ("/status", "/api/xtok-tasks", "/api/poster", "/api/admin/xtok") * 5:
                started = time.monotonic()
                self.assertEqual(self.http.get(path, timeout=10).status_code, 200)
                slowest = max(slowest, time.monotonic() - started)
            release.set()
        self.assertLess(slowest, 1.0)


class R17DurationSortTests(QueueTestCase):
    """17. 没有元数据的视频，首次按时长排序就要正确。"""

    def test_first_query_is_sorted(self):
        for seconds in (5, 90, 1):
            (self.downloads / f"len{seconds}.mp4").write_bytes(make_mp4(seconds=seconds))
        library.invalidate()
        entries, _ = library.search(sort="duration_desc")
        self.assertEqual([library.duration(e) for e in entries], [90, 5, 1])
        # 文件被换成别的内容后要重新读取
        (self.downloads / "len1.mp4").write_bytes(make_mp4(seconds=300, size=210_000))
        library.invalidate()
        entries, _ = library.search(sort="duration_desc")
        self.assertEqual([library.duration(e) for e in entries], [300, 90, 5])


if __name__ == "__main__":
    unittest.main()
