import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

from app.xtok_download import XtokQueue, media_url

URL = "https://video.twimg.com/example/clip.mp4?tag=12"


class XtokQueueTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name) / "downloads"
        self.root.mkdir()
        self.writes = []
        self.queue = XtokQueue(Path(tmp.name) / "state" / "jobs.db",
                               lambda: {"download_root": str(self.root)}, self.download)
        self.queue.initialize()
        for name in ("_write_sidecar_meta", "record_video_status"):
            mocker = patch(f"app.xtok_download.{name}")
            mocker.start()
            self.addCleanup(mocker.stop)

    def download(self, url, part, proxies):
        self.writes.append(url)
        part.write_bytes(b"synthetic video fixture")

    def submit(self, request=None):
        return self.queue.submit(request or str(uuid4()), "videoA", "Title", URL)

    def test_restart_and_dedup(self):
        request = str(uuid4())
        self.assertEqual(self.submit(request)["status"], "pending")
        self.assertIsNotNone(self.queue._claim())
        self.queue.initialize()
        self.assertTrue(self.queue.run_one())
        self.assertEqual(self.submit(request)["status"], "success")
        self.assertEqual(self.submit()["status"], "success")
        self.assertEqual(self.writes, [URL])
        self.assertTrue(self.queue.list()[0]["playable"])
        self.assertFalse(self.queue.run_one())

    def test_never_replaces_file_published_concurrently(self):
        original = self.root / "videoA.mp4"
        def concurrent(url, part, proxies):
            part.write_bytes(b"not the original")
            original.write_bytes(b"original")
        self.queue.downloader = concurrent
        self.submit()
        self.queue.run_one()
        self.assertEqual(original.read_bytes(), b"original")
        self.assertEqual(list(self.root.glob("*.part")), [])

    def test_retry_failure_with_new_request(self):
        def fail(*_):
            raise ValueError("not an MP4")
        self.queue.downloader = fail
        request = str(uuid4())
        self.submit(request)
        self.queue.run_one()
        self.assertEqual(self.submit(request)["status"], "failed")
        self.assertFalse(self.queue.run_one())
        self.queue.downloader = self.download
        self.assertEqual(self.submit()["status"], "pending")
        self.queue.run_one()
        self.queue.file("videoA").unlink()
        self.assertFalse(self.queue.list()[0]["playable"])

    def test_only_supported_media(self):
        self.assertEqual(media_url(URL), URL)
        for url in ("https://example.com/a.mp4", "http://video.twimg.com/a.mp4",
                    "https://video.twimg.com/a.m3u8", "https://video.twimg.com:8443/a.mp4"):
            with self.subTest(url=url), self.assertRaises(ValueError):
                media_url(url)

    def test_readonly_xtok_tasks_endpoint(self):
        import json
        from app.routes import system, xtok

        self.submit()
        with patch.object(xtok, "configured_token", return_value=b""), patch.object(xtok, "queue", None):
            data = json.loads(system.api_xtok_tasks().body)
            self.assertEqual(data, {"ok": True, "enabled": False, "running": False, "tasks": []})

        with patch.object(xtok, "configured_token", return_value=b"a" * 24), patch.object(xtok, "queue", None):
            data = json.loads(system.api_xtok_tasks().body)
            self.assertEqual(data, {"ok": True, "enabled": True, "running": False, "tasks": []})

        with patch.object(xtok, "configured_token", return_value=b"a" * 24), patch.object(xtok, "queue", self.queue):
            data = json.loads(system.api_xtok_tasks().body)
            self.assertTrue(data["ok"])
            self.assertTrue(data["enabled"])
            self.assertTrue(data["running"])
            self.assertEqual(len(data["tasks"]), 1)
            self.assertEqual(set(data["tasks"][0].keys()), {"id", "title", "status", "error", "playable"})
            self.assertNotIn("a" * 24, json.dumps(data))
