"""持久下载队列：真实传输、判重、取消、重试、重启恢复与失败保护。"""
import json
import os
import sqlite3
import threading
import unittest
from contextlib import closing
from unittest.mock import patch
from uuid import uuid4

from support import AppTestCase, wait_until

from app import history, sync, transfer
from app.library import Library, library, mp4_duration
from app.media_rules import pektino_video_id
from app.state import StateDB, state
from app.xtok_download import DownloadQueue, QueueFull, SkippedByHistory, TaskConflict
from fake_sources import make_mp4

NUMBER = "1900000000000000001"
VIDEO_URL = f"https://video.twimg.com/amplify_video/{NUMBER}/vid/avc1/720x1280/clip.mp4?tag=12"


def video(**changes):
    return {"source": "pektino", "video_id": NUMBER, "title": "标题", "url": VIDEO_URL,
            "thumbnail": f"https://pbs.twimg.com/media/{NUMBER}.jpg", "author": "someone",
            "source_url": f"https://x.com/someone/status/{NUMBER}", **changes}


SOURCES = {
    "pektino": video(),
    "twiidol": video(source="twiidol", video_id="1900000000000000002", url=VIDEO_URL.replace(NUMBER, "1900000000000000002")),
    "twiclip": video(source="twiclip", video_id="1900000000000000003_2", clip_id="x-1900000000000000003-2",
                     url="https://twiclip.app/media/video/x-1900000000000000003-2",
                     thumbnail="https://twiclip.app/media/cover/x-1900000000000000003-2"),
    "sfmcompile": video(source="sfmcompile", video_id="sfmcompile_sample-post-1", author="",
                     url="https://sfmcompile.club/wp-content/uploads/2026/12/post-1.mp4",
                     thumbnail="https://sfmcompile.club/wp-content/uploads/2026/12/cover-1.jpg"),
}


class QueueTestCase(AppTestCase):
    def setUp(self):
        super().setUp()
        self._swap(transfer, "MIN_FREE_BYTES", 0)
        patcher = patch("app.xtok_download.RETRY_DELAYS", (0.0, 0.0))
        patcher.start()
        self.addCleanup(patcher.stop)
        self.queue = DownloadQueue()
        self.queue.recover()

    def drain(self):
        while self.queue.run_one():
            pass

    def leftovers(self):
        return [p.name for p in self.downloads.rglob("*") if p.name.startswith(".") or p.suffix in {".part", ".tmp"}]


class DownloadTests(QueueTestCase):
    def test_all_four_sources_save_video_cover_and_metadata(self):
        for item in SOURCES.values():
            self.assertEqual(self.queue.submit(item)["status"], "pending")
        self.drain()
        for source, item in SOURCES.items():
            with self.subTest(source=source):
                task = self.queue.get(item["video_id"])
                self.assertEqual((task["status"], task["error"], task["playable"]), ("success", "", True))
                stem = self.downloads / item["video_id"]
                self.assertEqual(task["size"], stem.with_suffix(".mp4").stat().st_size)
                self.assertTrue(stem.with_suffix(".jpg").is_file())
                meta = json.loads((self.downloads / f"{item['video_id']}.meta.json").read_text(encoding="utf-8"))
                self.assertEqual((meta["source"], meta["title"], meta["url"]), (source, "标题", item["url"]))
                self.assertEqual(meta["duration"], mp4_duration(stem.with_suffix(".mp4")))
                self.assertEqual(history.get_status_map([item["video_id"]]), {item["video_id"]: "downloaded"})
        self.assertEqual(self.fake.unexpected, [])
        self.assertEqual(self.leftovers(), [])

    def test_archive_modes_and_dedup_inside_subfolders(self):
        for mode, folder in (("author", "someone"), ("date", None)):
            with self.subTest(mode=mode):
                self.save_config(archive_mode=mode)
                item = video(video_id=f"{mode}-1")
                self.queue.submit(item)
                self.drain()
                path = next(self.downloads.rglob(f"{mode}-1.mp4"))
                self.assertEqual(path.parent.parent, self.downloads)
                if folder:
                    self.assertEqual(path.parent.name, folder)
                # 换成平铺归档、清掉任务记录后，仍能认出子目录里的文件
                self.save_config(archive_mode="flat")
                library.invalidate()
                self.queue.delete(f"{mode}-1")
                before = len(self.fake.requests)
                self.assertEqual(self.queue.submit(item)["status"], "success")
                self.assertEqual(len(self.fake.requests), before)

    def test_manually_added_file_counts_as_existing(self):
        folder = self.downloads / "我的收藏" / "2026"
        folder.mkdir(parents=True)
        (folder / f"{NUMBER}.mkv").write_bytes(b"x" * 100)
        library.invalidate()
        task = self.queue.submit(video())
        self.assertEqual((task["status"], task["playable"]), ("success", True))
        self.assertEqual(self.fake.requests, [])

    def test_files_saved_under_old_ids_are_recognized(self):
        (self.downloads / "twiclip_clip-1.mp4").write_bytes(make_mp4())
        (self.downloads / "1900000000000000009.mp4").write_bytes(make_mp4())
        (self.downloads / "1900000000000000009.meta.json").write_text(
            json.dumps({"id": "1900000000000000009", "url_cd": "T3L2dYtECj", "source": "pektino"}), encoding="utf-8")
        library.invalidate()
        clip = self.queue.submit(video(source="twiclip", video_id="twiclip_clip-1_",
                                       url="https://twiclip.app/media/video/clip-1_"))
        self.assertEqual(clip["status"], "success")
        named = self.queue.submit(video(video_id="T3L2dYtECj", url_cd="T3L2dYtECj"))
        self.assertEqual(named["status"], "success")
        self.assertEqual(self.fake.requests, [])

    def test_pektino_names_with_spaces(self):
        """缺 id 的 summer%20clip.mp4 改用地址的 MD5 作 ID，旧版留下的文件和历史都要认得。"""
        address = "https://pektino.com/files/summer%20clip.mp4"
        video_id = pektino_video_id(None, "", address)
        item = video(video_id=video_id, url=address)
        row = {"id": video_id, "source": "pektino", "url": address, "url_cd": ""}
        for name, sidecar in (("summer clip", False), ("summer%20clip", False), ("summer clip", True),
                              ("summer%20clip", True)):
            with self.subTest(name=name, sidecar=sidecar):
                saved = self.downloads / f"{name}.mp4"
                meta = self.downloads / f"{name}.meta.json"
                saved.write_bytes(make_mp4())
                if sidecar:
                    meta.write_text(json.dumps({"id": name, "source": "pektino"}), encoding="utf-8")
                library.invalidate()
                self.assertRegex(library.entries()[0].id, r"^[A-Za-z0-9_-]{1,100}$")
                self.assertEqual(self.queue.submit(item)["status"], "success")
                self.assertEqual(self.fake.requests, [])
                saved.unlink()
                meta.unlink(missing_ok=True)
                library.invalidate()

                history.record_video_status(name, "deleted")
                self.assertEqual(history.get_item_statuses([row]), {video_id: "deleted"})
                history.remove_video_record(name)
        self.assertEqual(history.get_item_statuses([row]), {})
        # 没有旧文件时按新 ID 正常下载
        self.queue.retry(video_id)
        self.drain()
        task = self.queue.get(video_id)
        self.assertEqual((task["status"], task["error"]), ("success", ""))
        self.assertTrue((self.downloads / f"{video_id}.mp4").exists())

    def test_existing_file_is_never_replaced(self):
        original = self.downloads / f"{NUMBER}.mp4"

        def concurrent(url, part, **kwargs):
            part.write_bytes(make_mp4(size=5000))
            original.write_bytes(b"original")
            return 5000

        self.queue.fetch = concurrent
        self.queue.submit(video())
        self.drain()
        self.assertEqual(original.read_bytes(), b"original")
        self.assertEqual(self.queue.get(NUMBER)["status"], "success")
        self.assertEqual(self.leftovers(), [])

    def test_publish_without_hardlink_support(self):
        part, target = self.downloads / ".a.part", self.downloads / "a.mp4"
        with patch("app.transfer.os.link", side_effect=OSError(1, "Operation not permitted")):
            part.write_bytes(b"new")
            transfer.publish(part, target)
            self.assertEqual(target.read_bytes(), b"new")
            self.assertFalse(part.exists())
            part.write_bytes(b"second")
            with self.assertRaises(FileExistsError):
                transfer.publish(part, target)
            self.assertEqual(target.read_bytes(), b"new")

    def test_cover_failure_keeps_video(self):
        for name, override in {
            "404": lambda h, p, q: h.reply(404, "gone"),
            "html": lambda h, p, q: h.reply(200, "<html></html>", "image/jpeg"),
            "redirect": lambda h, p, q: h.reply(302, headers={"Location": "https://evil.example.com/a.jpg"}),
        }.items():
            with self.subTest(case=name):
                self.fake.overrides = {"https://pbs.twimg.com/": override}
                self.queue.submit(video(video_id=f"cover-{name}"))
                self.drain()
                self.assertEqual(self.queue.get(f"cover-{name}")["status"], "success")
                self.assertFalse((self.downloads / f"cover-{name}.jpg").exists())
        self.assertEqual(self.fake.unexpected, [])


class RejectionTests(QueueTestCase):
    def test_invalid_submissions(self):
        cases = [
            video(video_id="../../etc/passwd"), video(video_id="a/b"), video(video_id=""), video(video_id="a" * 101),
            video(source="twihub"), video(url="http://video.twimg.com/a.mp4"), video(url="https://example.com/a.mp4"),
            video(url="https://video.twimg.com/a.m3u8"), video(url="https://video.twimg.com:8443/a.mp4"),
            video(url="https://a@video.twimg.com/a.mp4"), video(url="https://video.twimg.com/a.mp4#x"),
            video(url="https://127.0.0.1/a.mp4"), video(url="file:///etc/passwd"), video(url=""),
            video(url="https://video.twimg.com\\@evil.example.com/a.mp4"),
            video(source="twiidol", url="https://pektino.com/a.mp4"),
            video(source="sfmcompile", url="https://sfmcompile.club/other/a.mp4"),
            # TwiClip 首跳必须是站点自己的地址，且编号要与 clip_id 一致
            video(source="twiclip"),
            {**SOURCES["twiclip"], "video_id": "1900000000000000003"},
            {**SOURCES["twiclip"], "clip_id": "x-1900000000000000004"},
        ]
        for item in cases:
            with self.subTest(item={k: item[k] for k in ("source", "video_id", "url")}):
                with self.assertRaises(ValueError):
                    self.queue.submit(item)
        self.assertEqual(self.queue.list()[0], [])

    def test_every_redirect_is_revalidated(self):
        for location in ("https://evil.example.com/a.mp4", "http://video.twimg.com/a.mp4", "https://127.0.0.1/a.mp4",
                         "https://video.twimg.com/a.html", "https://sfmcompile.club/wp-content/uploads/a.mp4"):
            with self.subTest(location=location):
                self.fake.overrides = {"https://twiclip.app/media/video/":
                                       lambda h, p, q, to=location: h.reply(302, headers={"Location": to})}
                self.queue.submit(SOURCES["twiclip"])
                self.queue.retry(SOURCES["twiclip"]["video_id"])
                self.drain()
                task = self.queue.get(SOURCES["twiclip"]["video_id"])
                self.assertEqual((task["status"], task["error"]), ("failed", "视频源跳转到了不允许的地址"))
        self.assertEqual(self.fake.unexpected, [])

    def test_redirect_loop_stops(self):
        self.fake.overrides = {"https://video.twimg.com/": lambda h, p, q: h.reply(302, headers={"Location": VIDEO_URL})}
        self.queue.submit(video())
        self.drain()
        self.assertEqual(self.queue.get(NUMBER)["status"], "failed")
        self.assertLess(len(self.fake.requests), 10)

    def test_bad_content_is_not_saved(self):
        good = make_mp4(size=50_000)
        cases = {
            "网页": (lambda h, p, q: h.reply(200, "<html>" + "x" * 500, "video/mp4"), 1),
            "空文件": (lambda h, p, q: h.reply(200, b"", "video/mp4"), 3),
            "传输中断": (lambda h, p, q: h.reply(200, good[:20_000], "video/mp4", length=len(good)), 3),
            "已删除": (lambda h, p, q: h.reply(404, "gone"), 1),
            "服务器错误": (lambda h, p, q: h.reply(503, "busy"), 3),
        }
        for index, (name, (override, attempts)) in enumerate(cases.items()):
            with self.subTest(case=name):
                self.fake.requests.clear()
                self.fake.overrides = {"https://video.twimg.com/": override}
                self.queue.submit(video(video_id=f"bad-{index}"))
                self.drain()
                task = self.queue.get(f"bad-{index}")
                self.assertEqual(task["status"], "failed")
                self.assertTrue(task["error"])
                # 只有可能恢复的错误才重试
                self.assertEqual(len(self.fake.requests), attempts)
                self.assertFalse((self.downloads / f"bad-{index}.mp4").exists())
        self.assertEqual(self.leftovers(), [])

    def test_failed_download_keeps_previous_files(self):
        """旧版失败时会删掉目标文件，连同以前下好的一起丢失。"""
        kept = self.downloads / "other.mp4"
        kept.write_bytes(b"keep me")
        part = self.downloads / ".x.part"
        self.fake.overrides = {"https://video.twimg.com/": lambda h, p, q: h.reply(500, "x")}
        with self.assertRaises(transfer.TransferError):
            transfer.stream_to_file(VIDEO_URL, part, policy=lambda url, hop: url)
        part.write_bytes(b"belongs to someone else")
        self.fake.overrides = {}
        with self.assertRaises(FileExistsError):
            transfer.stream_to_file(VIDEO_URL, part, policy=lambda url, hop: url)
        self.assertEqual(part.read_bytes(), b"belongs to someone else")
        self.assertEqual(kept.read_bytes(), b"keep me")

    def test_size_and_disk_limits(self):
        with self.assertRaisesRegex(transfer.TransferError, "限制"):
            transfer.stream_to_file(VIDEO_URL, self.downloads / ".a.part", policy=lambda u, h: u, max_bytes=1000)
        self._swap(transfer, "MIN_FREE_BYTES", 10**18)
        with self.assertRaisesRegex(transfer.TransferError, "空间不足"):
            transfer.stream_to_file(VIDEO_URL, self.downloads / ".a.part", policy=lambda u, h: u)
        self.assertEqual(self.leftovers(), [])


class QueueStateTests(QueueTestCase):
    def test_idempotent_submission_and_retry(self):
        self.fake.overrides = {"https://video.twimg.com/": lambda h, p, q: h.reply(404, "gone")}
        request = str(uuid4())
        self.queue.submit(video(), request_id=request)
        self.drain()
        # 同一 request_id 的重放只返回结果；新请求或 retry 才重新排队
        self.assertEqual(self.queue.submit(video(), request_id=request)["status"], "failed")
        self.assertFalse(self.queue.run_one())
        with self.assertRaisesRegex(ValueError, "不一致"):
            self.queue.submit(video(video_id="another"), request_id=request)
        self.fake.overrides = {}
        self.assertEqual(self.queue.retry(NUMBER)["status"], "pending")
        self.drain()
        self.assertEqual(self.queue.get(NUMBER)["status"], "success")
        self.assertEqual(self.queue.submit(video())["status"], "success")
        # 文件被移走后如实显示，并允许重下
        (self.downloads / f"{NUMBER}.mp4").unlink()
        task = self.queue.get(NUMBER)
        self.assertEqual((task["status"], task["playable"]), ("failed", False))
        self.assertEqual(self.queue.retry(NUMBER)["status"], "pending")

    def test_restart_resumes_and_removes_partial_file(self):
        self.queue.submit(video())
        row = self.queue._claim()
        part = self.downloads / f".xtok-{NUMBER}-{row['run']}.part"
        part.write_bytes(b"half")
        outside = self.base / "important.part"
        outside.write_bytes(b"do not touch")
        with state.connect(write=True) as db:
            db.execute("UPDATE jobs SET part=?", (str(part),))
            db.execute("INSERT INTO jobs (video_id,title,url,status,updated,part) VALUES ('odd','t',?,'failed',1,?)",
                       (VIDEO_URL, str(outside)))
        restarted = DownloadQueue()
        restarted.recover()
        self.assertFalse(part.exists())
        self.assertTrue(outside.exists())
        self.assertEqual(restarted.get(NUMBER)["status"], "pending")
        self.assertTrue(restarted.run_one())
        self.assertEqual(restarted.get(NUMBER)["status"], "success")

    def test_restart_completes_cover_and_metadata(self):
        """视频已落盘、封面和元数据还没写完时断电。"""
        self.queue.submit(video())
        with patch("app.xtok_download.save_cover", side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                self.queue.run_one()
        self.assertEqual([p.name for p in self.downloads.iterdir()], [f"{NUMBER}.mp4"])
        library.invalidate()
        restarted = DownloadQueue()
        restarted.recover()
        restarted.run_one()
        self.assertEqual(restarted.get(NUMBER)["status"], "success")
        self.assertTrue((self.downloads / f"{NUMBER}.jpg").exists())
        self.assertTrue((self.downloads / f"{NUMBER}.meta.json").exists())
        self.assertEqual(self.fake.count("https://video.twimg.com/"), 1)  # 视频不重新下载

    def test_cancel_between_claim_and_start(self):
        self.queue.submit(video())
        claim = self.queue._claim

        def claim_then_cancel():
            row = claim()
            self.queue.cancel(NUMBER)
            return row

        with patch.object(self.queue, "_claim", claim_then_cancel):
            self.queue.run_one()
        self.assertEqual(self.queue.get(NUMBER)["status"], "canceled")
        self.assertEqual(self.fake.requests, [])

    def test_stop_keeps_running_task_for_next_start(self):
        self.fake.speed = 100_000
        self.queue.submit(video())
        self.queue.start()
        wait_until(lambda: self.queue.get(NUMBER)["received"] > 0)
        self.queue.stop()
        self.assertEqual(self.queue.counts()["running"], 1)
        self.assertEqual(self.leftovers(), [])
        self.fake.speed = 0
        restarted = DownloadQueue()
        restarted.start()
        self.addCleanup(restarted.stop)
        wait_until(lambda: restarted.get(NUMBER)["status"] == "success")

    def test_cancel_running_task_cleans_up_then_retry(self):
        self.fake.speed = 100_000
        self.queue.submit(video())
        self.queue.start()
        self.addCleanup(self.queue.stop)
        self.assertTrue(self.queue.alive)
        running = wait_until(lambda: (t := self.queue.get(NUMBER))["received"] > 0 and t)
        self.assertEqual(running["status"], "running")
        self.assertGreater(running["total"], running["received"])
        self.assertTrue(0 < running["progress"] < 1)
        with self.assertRaises(TaskConflict):
            self.queue.delete(NUMBER)
        self.assertEqual(self.queue.cancel(NUMBER)["status"], "canceled")
        self.assertEqual(self.queue.cancel(NUMBER)["status"], "canceled")
        wait_until(lambda: not self.leftovers(), message="临时文件没有清理")
        self.assertFalse((self.downloads / f"{NUMBER}.mp4").exists())
        self.assertEqual(self.queue.get(NUMBER)["status"], "canceled")
        self.fake.speed = 0
        self.queue.retry(NUMBER)
        wait_until(lambda: self.queue.get(NUMBER)["status"] == "success")
        with self.assertRaises(TaskConflict):
            self.queue.cancel(NUMBER)

    def test_history_is_respected_unless_forced(self):
        for status in ("deleted", "ignored", "downloaded"):
            history.record_video_status(f"old-{status}", status)
            with self.subTest(status=status):
                with self.assertRaises(SkippedByHistory) as caught:
                    self.queue.submit(video(video_id=f"old-{status}"), force=False)
                self.assertEqual(caught.exception.code, status)
                self.assertEqual(self.queue.submit(video(video_id=f"old-{status}"), force=True)["status"], "pending")
        sync.set_author("@SomeOne", "block")
        result = self.queue.submit_many([video(video_id="by-blocked")], force=False)[0]
        self.assertEqual((result["ok"], result["code"]), (False, "blocked"))

    def test_batch_isolates_errors_and_queue_limit(self):
        results = self.queue.submit_many([video(), video(video_id="../x"), SOURCES["sfmcompile"]])
        self.assertEqual([r["ok"] for r in results], [True, False, True])
        self._swap(__import__("app.xtok_download", fromlist=["x"]), "MAX_ACTIVE", 2)
        with self.assertRaises(QueueFull):
            self.queue.submit(SOURCES["twiidol"])
        # 定时任务不占手机和网页的名额，且排在它们后面
        self.queue.submit(SOURCES["twiidol"], origin="schedule")
        self.queue.submit(video(video_id="later"), origin="schedule")
        self.assertEqual([t["id"] for t in self.queue.list()[0]][-2:], [SOURCES["twiidol"]["video_id"], "later"])
        self._swap(__import__("app.xtok_download", fromlist=["x"]), "MAX_ACTIVE", 300)
        self.queue.submit(video(video_id="later"), origin="web")  # 用户亲自点过的提到前面
        self.assertEqual(self.queue.list()[0][-1]["id"], SOURCES["twiidol"]["video_id"])

    def test_clear_and_delete_only_touch_records(self):
        self.queue.submit(video())
        self.drain()
        self.queue.submit(SOURCES["twiidol"])
        self.assertEqual(self.queue.clear("failed"), 0)
        self.assertEqual(self.queue.clear(), 1)
        self.assertEqual(self.queue.counts()["pending"], 1)
        self.assertTrue((self.downloads / f"{NUMBER}.mp4").exists())
        self.assertFalse(self.queue.delete("missing"))

    def test_parallel_workers_never_take_the_same_task(self):
        for index in range(20):
            self.queue.submit(video(video_id=f"v{index}"))
        threads = [threading.Thread(target=self.drain) for _ in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(30)
        self.assertEqual(self.queue.counts()["success"], 20)
        self.assertEqual(self.fake.count("https://video.twimg.com/"), 20)


class MigrationTests(QueueTestCase):
    def test_upgrades_first_release_database(self):
        path = self.base / "old" / "tasks.db"
        path.parent.mkdir()
        target = self.downloads / "done.mp4"
        target.write_bytes(make_mp4())
        with closing(sqlite3.connect(path)) as db, db:
            db.executescript("""
                CREATE TABLE jobs (video_id TEXT PRIMARY KEY, title TEXT NOT NULL, url TEXT NOT NULL,
                    status TEXT NOT NULL, error TEXT NOT NULL DEFAULT '', path TEXT NOT NULL DEFAULT '',
                    updated REAL NOT NULL);
                CREATE TABLE submissions (request_id TEXT PRIMARY KEY, video_id TEXT NOT NULL);
            """)
            db.execute("INSERT INTO jobs VALUES ('done','旧任务',?,'success','',?,1700000000)", (VIDEO_URL, str(target)))
            db.execute("INSERT INTO jobs VALUES (?,'没下完',?,'running','','',1700000001)", (NUMBER, VIDEO_URL))
            db.execute("INSERT INTO submissions VALUES ('r1','done')")
        (self.downloads / f".xtok-{NUMBER}.part").write_bytes(b"old partial")

        state.use(path)
        library.invalidate()
        queue = DownloadQueue()
        queue.recover()
        done = queue.get("done")
        self.assertEqual((done["title"], done["source"], done["status"]), ("旧任务", "pektino", "success"))
        self.assertEqual(done["created_at"], 1700000000)
        self.assertEqual(self.leftovers(), [])
        self.assertTrue(queue.run_one())
        self.assertEqual(queue.get(NUMBER)["status"], "success")
        # 再次打开不重复升级；旧版程序的写法仍然可用（便于回滚镜像）
        StateDB(path).initialize()
        with closing(sqlite3.connect(path)) as db, db:
            db.execute("INSERT INTO jobs (video_id,title,url,status,updated) VALUES ('x','t','u','pending',1)")
            db.execute("INSERT OR IGNORE INTO submissions VALUES ('r2','x')")

    def test_history_moves_into_state_dir_and_gains_source(self):
        legacy = self.base / "legacy-history.db"
        with closing(sqlite3.connect(legacy)) as db, db:
            db.execute("""CREATE TABLE videos (id TEXT PRIMARY KEY, status TEXT NOT NULL, title TEXT DEFAULT '',
                tweet_url TEXT DEFAULT '', tweet_account TEXT DEFAULT '', author_url TEXT DEFAULT '',
                url_cd TEXT DEFAULT '', file_path TEXT DEFAULT '', duration INTEGER, pv INTEGER, favorite INTEGER,
                posted_at TEXT DEFAULT '', created_at TEXT NOT NULL, updated_at TEXT NOT NULL)""")
            db.execute("INSERT INTO videos (id,status,url_cd,created_at,updated_at) "
                       "VALUES ('1900000000000000009','deleted','T3L2dYtECj','2026','2026')")
        self.assertEqual(history.get_status_map(["1900000000000000009"]), {"1900000000000000009": "deleted"})
        self.assertTrue(legacy.exists())
        # 旧版按地址生成的 ID，能通过 url_cd 对上新规则的 ID
        item = {"id": "T3L2dYtECj", "url_cd": "T3L2dYtECj", "source": "pektino", "url": "https://video.twimg.com/a.mp4"}
        self.assertEqual(history.get_item_statuses([item]), {"T3L2dYtECj": "deleted"})
        history.record_video_status("n1", "downloaded", source="sfmcompile")
        self.assertEqual(history.list_history(status="downloaded")[0][0]["source"], "sfmcompile")


class LibraryTests(QueueTestCase):
    def test_scan_skips_system_and_hidden_entries(self):
        for name in ("@eaDir", "#recycle", ".hidden", "normal"):
            folder = self.downloads / name
            folder.mkdir()
            (folder / f"v-{name.strip('@#.')}.mp4").write_bytes(b"x")
        (self.downloads / "empty.mp4").write_bytes(b"")
        (self.downloads / ".xtok-a.part").write_bytes(b"x")
        self.assertEqual([e.id for e in Library().entries()], ["v-normal"])

    def test_nested_roots_are_not_counted_twice(self):
        inner = self.downloads / "media"
        inner.mkdir()
        (inner / "a.mp4").write_bytes(b"x")
        self.save_config(poster_root=str(inner))
        self.assertEqual(Library().totals(), {"count": 1, "size": 1})

    def test_keys_are_opaque_and_unusable_as_paths(self):
        (self.downloads / "视频 1.mp4").write_bytes(make_mp4(seconds=33))
        entry = Library().entries()[0]
        self.assertRegex(entry.key, r"^[0-9a-f]{24}$")
        self.assertEqual(entry.id, f"file_{entry.key}")
        self.assertEqual(Library().duration(entry), 33)
        for bad in ("../config.json", str(entry.path), ""):
            self.assertIsNone(Library().get(bad))

    @unittest.skipIf(os.name == "nt", "Windows 创建符号链接需要额外权限")
    def test_symlinks_are_ignored(self):
        outside = self.base / "secret.mp4"
        outside.write_bytes(b"x")
        (self.downloads / "link.mp4").symlink_to(outside)
        (self.downloads / "dir").symlink_to(self.base, target_is_directory=True)
        self.assertEqual(Library().entries(), [])


if __name__ == "__main__":
    unittest.main()
