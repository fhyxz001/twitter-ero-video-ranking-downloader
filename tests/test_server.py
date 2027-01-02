"""真正启动服务，用 HTTP 请求走通主流程，并验证鉴权与安全边界。"""
import json
import os
import re
import socket
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

from support import AppTestCase, Client, ServerTestCase, wait_until

from app import config, devices, history, media_rules, relay, security, sync, transfer
from app.library import library
from app.server import app
from app.source_specs import SOURCE_IDS
from fake_sources import make_cover, make_mp4

NUMBER = "1900000000000000001"
VIDEO = {"source": "pektino", "video_id": NUMBER, "title": "测试视频", "author": "someone",
         "url": f"https://video.twimg.com/amplify_video/{NUMBER}/clip.mp4",
         "thumbnail": f"https://pbs.twimg.com/media/{NUMBER}.jpg",
         "source_url": f"https://x.com/someone/status/{NUMBER}"}


class MainFlowTests(ServerTestCase):
    def test_pair_browse_download_and_play(self):
        """扫码配对 → 看能力 → 刷发现页 → 批量派单 → 看进度 → 播放 NAS 文件 → 删除。"""
        hello = self.http.get("/api/xtok/hello").json()
        self.assertEqual(hello, {"service": "xtok-nas", "version": 1, "api_level": 2, "name": "我的 NAS",
                                 "enabled": True, "pairing": False})
        self.http.post("/api/admin/xtok", {"name": "家里的 NAS", "concurrency": 3, "services": {
            "webdav": {"port": 5005, "tls": False, "base_path": "video/"},
            "smb": {"port": 445, "share": "video", "base_path": "/tw/"}, "openlist": None}})
        phone = self.pair()
        caps = phone.get("/api/xtok/capabilities").json()
        self.assertEqual((caps["version"], caps["api_level"], caps["name"]), (1, 2, "家里的 NAS"))
        self.assertEqual(caps["sources"], list(SOURCE_IDS))
        self.assertEqual(caps["services"], {
            "webdav": {"port": 5005, "tls": False, "base_path": "/video"},
            "smb": {"port": 445, "share": "video", "base_path": "tw"}, "openlist": None})

        listed = phone.get("/api/xtok/sources").json()
        self.assertEqual([s["id"] for s in listed["sources"]], list(SOURCE_IDS))
        picked = []
        for source in SOURCE_IDS:
            feed = phone.get(f"/api/xtok/feed?source={source}").json()
            self.assertTrue(feed["items"], source)
            self.assertTrue(all(i["media_key"] is None for i in feed["items"]))
            picked.append(feed["items"][0])
        batch = phone.post("/api/xtok/downloads/batch", {"items": [
            {"request_id": f"r{n}", "video_id": item["id"],
             **{k: item[k] for k in ("source", "title", "url", "clip_id", "thumbnail", "author", "source_url", "url_cd")}}
            for n, item in enumerate(picked)]}).json()
        self.assertTrue(all(r["ok"] for r in batch["results"]), batch)

        def finished():
            data = phone.get("/api/xtok/downloads").json()
            return data if data["counts"]["success"] == 4 else None

        data = wait_until(finished)
        for task in data["tasks"]:
            self.assertEqual((task["status"], task["progress"], task["origin"]), ("success", 1.0, "app"))
            # 签名链接不需要 Authorization 头
            whole = self.http.get(task["stream_url"])
            self.assertEqual((whole.status_code, whole.headers["content-type"]), (200, "video/mp4"))
            self.assertEqual(len(whole.content), task["size"])
            self.assertEqual(self.http.get(task["cover_url"]).headers["content-type"], "image/jpeg")
            self.assertEqual(self.http.get(task["cover_url"] + "&size=thumb").headers["content-type"], "image/webp")

        ids = [item["id"] for item in picked]
        existing = phone.post("/api/xtok/exists", {"ids": [*ids, "nothing"]}).json()["existing"]
        self.assertEqual(set(existing), set(ids))
        feed = phone.get("/api/xtok/feed?source=twiidol").json()
        self.assertEqual(feed["items"][0]["media_key"], existing[feed["items"][0]["id"]])

        page = phone.get("/api/xtok/library?sort=size_desc&page_size=3").json()
        self.assertEqual((len(page["items"]), page["total"], page["has_next"]), (3, 4, True))
        key = existing[ids[0]]
        item = phone.get(f"/api/xtok/library/{key}").json()
        self.assertEqual((item["id"], item["source"]), (ids[0], "pektino"))
        self.assertGreater(item["duration"], 0)
        self.assertEqual(phone.delete(f"/api/xtok/library/{key}").json(), {"ok": True})
        self.assertEqual(phone.get(f"/api/xtok/library/{key}").status_code, 404)
        self.assertEqual(list(self.downloads.glob(f"{ids[0]}.*")), [])
        self.assertEqual(history.get_status_map([ids[0]]), {ids[0]: "deleted"})
        status = phone.get("/api/xtok/status").json()
        self.assertEqual(status["library"]["count"], 3)
        self.assertGreater(status["disk"]["total"], 0)

    def test_legacy_client_with_env_token(self):
        """旧版 Xtok：固定令牌、旧请求体、带鉴权的文件地址。"""
        token = "legacy-token-0123456789abcdef"
        with patch.dict(os.environ, {"XTOK_API_TOKEN": token}):
            old = Client(self.http.base_url)
            old.session.headers["Authorization"] = f"Bearer {token}"
            caps = old.get("/api/xtok/capabilities").json()
            self.assertEqual(caps["version"], 1)
            self.assertIn("pektino", caps["sources"])
            body = {"request_id": "6f1c9a52-5d1b-4a53-9d5e-0a8c5a3f1b11", "video_id": NUMBER, "title": "旧客户端",
                    "url": VIDEO["url"]}
            reply = old.post("/api/xtok/downloads", body)
            self.assertEqual(reply.status_code, 202)
            self.assertLessEqual({"id", "title", "status", "error", "playable"}, set(reply.json()))
            wait_until(lambda: old.get("/api/xtok/downloads").json()["tasks"][0]["playable"])
            part = old.get(f"/api/xtok/downloads/{NUMBER}/file", headers={"Range": "bytes=10-19"})
            self.assertEqual((part.status_code, len(part.content)), (206, 10))
            self.assertEqual(self.http.get(f"/api/xtok/downloads/{NUMBER}/file").status_code, 401)
        self.assertEqual(old.get("/api/xtok/capabilities").status_code, 401)
        with patch.dict(os.environ, {"XTOK_API_TOKEN": "too-short"}):
            old.session.headers["Authorization"] = "Bearer too-short"
            self.assertEqual(old.get("/api/xtok/capabilities").status_code, 401)

    def test_web_queue_returns_immediately_and_reports_progress(self):
        self.fake.speed = 150_000
        item = self.http.get("/api/waterfall?source=twiclip").json()["items"][0]
        started = time.monotonic()
        reply = self.http.post("/api/admin/queue", {"items": [item, {"id": "../x", "url": "https://a"}, {"bad": 1}]}).json()
        self.assertLess(time.monotonic() - started, 1.0)
        self.assertEqual([r["ok"] for r in reply["results"]], [True, False, False])
        self.assertEqual(reply["results"][0]["task"]["origin"], "web")

        def running():
            task = self.http.get("/api/xtok-tasks").json()["tasks"][0]
            return task if task["received"] else None

        task = wait_until(running)
        self.assertEqual(task["status"], "running")
        # 还没下完就能看到封面，走封面代理
        self.assertTrue(task["cover_url"].startswith("/api/waterfall/proxy-image?url="))
        self.assertEqual(self.http.get(task["cover_url"]).headers["content-type"], "image/jpeg")
        self.assertFalse({"has_cover", "thumbnail"} & set(task))
        canceled = self.http.post(f"/api/admin/xtok/tasks/{task['id']}/cancel").json()
        self.assertEqual((canceled["ok"], canceled["task"]["status"]), (True, "canceled"))
        self.fake.speed = 0
        self.http.post(f"/api/admin/xtok/tasks/{task['id']}/retry")
        done = wait_until(lambda: (t := self.http.get("/api/xtok-tasks").json()["tasks"][0])["playable"] and t)
        self.assertEqual(self.http.get(done["stream_url"]).status_code, 200)
        self.assertEqual(done["cover_url"], f"/api/admin/media/cover/{done['media_key']}")
        self.assertEqual(self.http.get(done["cover_url"]).status_code, 200)
        listed = self.http.get("/api/waterfall?source=twiclip").json()["items"][0]
        self.assertEqual((listed["downloaded"], listed["media_key"]), (True, done["media_key"]))
        self.assertEqual(self.http.post("/api/admin/xtok/tasks/clear", {"status": "failed"}).json()["removed"], 0)
        self.assertEqual(self.http.post("/api/admin/xtok/tasks/clear").json(), {"ok": True, "removed": 1})
        self.assertEqual(self.http.delete(f"/api/admin/xtok/tasks/{done['id']}").status_code, 404)

    def test_service_restart_recovers_queue_and_login(self):
        self.fake.speed = 60_000
        phone = self.pair()
        phone.post("/api/xtok/downloads", {**VIDEO, "request_id": "r1"})
        task = wait_until(lambda: (t := phone.get("/api/xtok/downloads").json()["tasks"][0])["received"] > 0 and t)
        # 手机端未下完的封面是签名中转地址，不需要鉴权头
        self.assertTrue(task["cover_url"].startswith("/api/xtok/relay?"))
        self.assertEqual(self.http.get(task["cover_url"] + "&size=thumb").headers["content-type"], "image/jpeg")
        self.assertEqual(self.http.get(task["cover_url"].replace("t=image", "t=video")).status_code, 403)
        self.stop_server()
        self.fake.speed = 0
        authorization = phone.session.headers["Authorization"]
        self.start_server()
        phone = Client(self.http.base_url)
        phone.session.headers["Authorization"] = authorization
        wait_until(lambda: phone.get("/api/xtok/downloads").json()["tasks"][0]["playable"])
        self.assertEqual([p.name for p in self.downloads.iterdir() if p.name.startswith(".")], [])

    def test_scheduled_job_fills_queue_across_sources(self):
        self.save_config(max_daily_downloads=3, ranking_range="weekly", extra_rules=[
            {"source": "twiidol", "range": "yearly_likes", "max_downloads": 2},
            {"source": "sfmcompile", "range": "newest", "max_downloads": 2},
            {"source": "pektino", "range": "random", "max_downloads": 2}])
        history.record_video_status("1900000000000000000", "deleted")
        sync.set_author("sample_user_c", "block")
        phone = self.pair()
        self.assertEqual(phone.post("/api/xtok/run-now").status_code, 200)
        self.assertEqual(phone.post("/api/xtok/run-now").status_code, 409)
        status = wait_until(lambda: (s := phone.get("/api/xtok/status").json()["scheduler"])
                            and not s["running"] and s["last_run_time"] and s)
        self.assertIn("成功 7", status["last_result"])
        names = {p.stem for p in self.downloads.glob("*.mp4")}
        self.assertEqual(len(names), 7)
        self.assertNotIn("1900000000000000000", names)
        self.assertNotIn("1900000000000000002", names)  # 被屏蔽作者
        self.assertEqual({t["origin"] for t in phone.get("/api/xtok/downloads").json()["tasks"]}, {"schedule"})
        self.assertFalse(self.http.get("/status").json()["state"]["is_running"])


class PairingTests(ServerTestCase):
    def _pair(self, code, **extra):
        return self.http.post("/api/xtok/pair", {"code": code, "device": "Mate", "platform": "harmony", **extra})

    def _code(self):
        return self.http.post("/api/admin/xtok/pairing").json()["pairing"]["code"]

    def test_code_is_single_use_and_expires(self):
        self.assertEqual(self._pair("123456").status_code, 410)
        code = self._code()
        self.assertRegex(code, r"^\d{6}$")
        self.assertTrue(self.http.get("/api/xtok/hello").json()["pairing"])
        reply = self._pair(code)
        self.assertEqual(reply.status_code, 200)
        self.assertTrue(reply.json()["token"].startswith("xt_"))
        self.assertEqual(self._pair(code).status_code, 410)

        code = self._code()
        self._swap(devices.pairing, "clock", lambda: time.time() + 301)
        self.assertFalse(self.http.get("/api/xtok/hello").json()["pairing"])
        self.assertEqual(self._pair(code).status_code, 410)

        self._swap(devices.pairing, "clock", time.time)
        code = self._code()
        self.http.delete("/api/admin/xtok/pairing")
        self.assertEqual(self._pair(code).status_code, 410)
        self.assertEqual(self._pair("1", platform="ios").status_code, 400)

    def test_five_wrong_attempts_void_the_code(self):
        code = self._code()
        wrong = f"{(int(code) + 1) % 1_000_000:06d}"
        self.assertEqual([self._pair(wrong).status_code for _ in range(5)], [403, 403, 403, 403, 429])
        self.assertEqual(self._pair(code).status_code, 429)
        self.assertEqual(devices.list_devices(), [])

    def test_token_hash_only_and_revocation(self):
        phone = self.pair("客厅\n平板")
        listed = self.http.get("/api/admin/xtok").json()["devices"]
        self.assertEqual((listed[0]["name"], listed[0]["platform"]), ("客厅 平板", "android"))
        token = phone.session.headers["Authorization"].split()[1]
        raw = b"".join(p.read_bytes() for p in self.base.glob("state.db*"))
        self.assertNotIn(token.encode(), raw)

        (self.downloads / "a1.mp4").write_bytes(make_mp4())
        library.invalidate()
        url = phone.get("/api/xtok/library").json()["items"][0]["stream_url"]
        self.assertNotIn(token, url)
        self.assertEqual(self.http.get(url).status_code, 200)
        self.assertEqual(self.http.delete(f"/api/admin/xtok/devices/{phone.device_id}").json(), {"ok": True})
        self.assertEqual(phone.get("/api/xtok/library").status_code, 401)
        self.assertEqual(self.http.get(url).status_code, 403)

    def test_signed_links_cannot_be_altered(self):
        phone = self.pair()
        for name in ("a1", "b2"):
            (self.downloads / f"{name}.mp4").write_bytes(make_mp4())
        library.invalidate()
        first, second = [i["stream_url"] for i in phone.get("/api/xtok/library").json()["items"]]
        # 同一小时内重复请求得到相同链接，图片和播放器缓存才能命中
        self.assertEqual(first, phone.get("/api/xtok/library").json()["items"][0]["stream_url"])
        query = urlsplit(first).query
        remaining = int(parse_qs(query)["exp"][0]) - time.time()
        self.assertTrue(6 * 3600 <= remaining <= 7 * 3600)
        self.assertEqual(self.http.get(f"{urlsplit(second).path}?{query}").status_code, 403)
        later = str(int(parse_qs(query)["exp"][0]) + 3600)
        self.assertEqual(self.http.get(re.sub(r"exp=\d+", f"exp={later}", first)).status_code, 403)
        self.assertEqual(self.http.get(first.replace("/file/", "/cover/")).status_code, 403)
        self.assertEqual(self.http.get(urlsplit(first).path).status_code, 403)
        with patch("app.devices.time.time", return_value=time.time() + 8 * 3600):
            self.assertEqual(self.http.get(first).status_code, 403)


class StreamingTests(ServerTestCase):
    def setUp(self):
        super().setUp()
        self.content = make_mp4(size=400_000)
        (self.downloads / "v1.mp4").write_bytes(self.content)
        (self.downloads / "v1.jpg").write_bytes(make_cover("v1"))

    def test_range_and_gzip(self):
        url = "/api/poster-video?name=v1.mp4"
        gzip = {"Accept-Encoding": "gzip"}
        whole = self.http.get(url, headers=gzip)
        self.assertEqual(whole.content, self.content)
        self.assertNotIn("content-encoding", whole.headers)
        self.assertEqual(int(whole.headers["content-length"]), len(self.content))
        part = self.http.get(url, headers={**gzip, "Range": "bytes=1000-200999"})
        self.assertEqual(part.status_code, 206)
        self.assertEqual(part.headers["content-range"], f"bytes 1000-200999/{len(self.content)}")
        self.assertEqual(part.content, self.content[1000:201000])
        self.assertNotIn("content-encoding", part.headers)
        self.assertEqual(self.http.get(url, headers={"Range": f"bytes={10**9}-"}).status_code, 416)
        # 大量重叠区间曾能拖垮旧版 Starlette
        many = "bytes=" + ",".join(f"0-{n}" for n in range(1, 2000))
        started = time.monotonic()
        self.http.get(url, headers={"Range": many})
        self.assertLess(time.monotonic() - started, 3)
        self.assertEqual(self.http.get("/api/sources", headers=gzip).headers["content-encoding"], "gzip")
        head = self.http("HEAD", url)
        self.assertEqual((head.status_code, head.headers["accept-ranges"]), (200, "bytes"))

    def test_relay_passes_range_and_rechecks_redirects(self):
        phone = self.pair()
        item = phone.get("/api/xtok/feed?source=twiclip").json()["items"][0]
        whole = self.http.get(item["relay_url"])
        self.assertEqual((whole.status_code, whole.headers["content-type"]), (200, "video/mp4"))
        part = self.http.get(item["relay_url"], headers={"Range": "bytes=100-299", "Accept-Encoding": "gzip"})
        self.assertEqual((part.status_code, part.content), (206, whole.content[100:300]))
        self.assertEqual(part.headers["content-range"], f"bytes 100-299/{len(whole.content)}")
        self.assertEqual(self.http.get(item["relay_thumbnail"]).headers["content-type"], "image/jpeg")

        self.fake.overrides = {"https://twiclip.app/media/video/": lambda h, p, q: h.reply(
            302, headers={"Location": "https://192.168.1.1/admin.mp4"})}
        blocked = self.http.get(item["relay_url"])
        self.assertEqual(blocked.status_code, 400)
        self.assertIn("detail", blocked.json())
        self.assertEqual(self.fake.unexpected, [])

    def test_relay_sign_only_covers_allowed_urls(self):
        phone = self.pair()
        allowed = [
            "https://video.twimg.com/a.mp4", "https://twiclip.app/media/video/clip-1",
            "https://twiclip.app/media/cover/clip-1", "https://pbs.twimg.com/media/a.jpg",
            "https://www.twiidol.com/thumb.jpg", "https://sfmcompile.club/wp-content/uploads/a.mp4",
        ]
        denied = ["https://example.com/a.mp4", "http://video.twimg.com/a.mp4", "https://127.0.0.1/a.mp4", "file:///etc/passwd"]
        signed = phone.post("/api/xtok/relay/sign", {"urls": allowed + denied}).json()["urls"]
        self.assertEqual(list(signed), allowed)
        self.assertEqual(self.http.get(signed[allowed[1]]).headers["content-type"], "video/mp4")
        self.assertEqual(self.http.get(signed[allowed[2]]).headers["content-type"], "image/jpeg")
        self.assertEqual(self.http.get("/api/xtok/relay?u=https://video.twimg.com/a.mp4&t=video").status_code, 403)
        self.assertEqual(phone.post("/api/xtok/relay/sign", {"urls": allowed * 11}).status_code, 400)

    def test_relay_never_serves_html(self):
        """转发网页会让第三方脚本在后台同源下执行。"""
        self.fake.overrides = {"https://video.twimg.com/": lambda h, p, q: h.reply(200, "<script>1</script>", "text/html")}
        reply = self.http.get("/api/waterfall/proxy-video?url=https://video.twimg.com/a.mp4")
        self.assertEqual(reply.status_code, 502)
        self.assertNotIn("script", reply.text)
        self.assertEqual(self.http.get("/api/waterfall/proxy-image?url=https://pektino.com/zh-CN").status_code, 502)
        self.assertEqual(self.http.get("/api/waterfall/proxy-video?url=https://pektino.com/zh-CN").status_code, 400)
        self.assertEqual(self.http.get("/api/waterfall/proxy-image?url=http://192.168.1.1/").status_code, 400)

    def test_client_disconnect_releases_upstream(self):
        self.fake.speed = 50_000
        released = threading.Event()
        close = relay._Upstream.close

        def spy(upstream):
            close(upstream)
            released.set()

        with patch("app.relay._Upstream.close", spy):
            with socket.create_connection(("127.0.0.1", self.port)) as raw:
                raw.sendall(b"GET /api/waterfall/proxy-video?url=https://video.twimg.com/slow.mp4 HTTP/1.1\r\n"
                            b"Host: x\r\n\r\n")
                self.assertIn(b"200", raw.recv(2000))
            self.assertTrue(released.wait(3), "客户端断开后没有释放上游连接")


class AdminAuthTests(ServerTestCase):
    def _login(self, client, password):
        return client.post("/api/admin/login", {"password": password})

    def test_open_by_default_then_everything_requires_login(self):
        self.assertEqual(self.http.get("/api/admin/session").json(),
                         {"ok": True, "password_set": False, "authenticated": True})
        self.assertEqual(self.http.get("/status").status_code, 200)
        self.assertEqual(self.http.post("/api/admin/password", {"new": "12345"}).status_code, 400)
        reply = self.http.post("/api/admin/password", {"new": "correct horse"})
        self.assertEqual(reply.status_code, 200)
        cookie = reply.headers["set-cookie"].lower()
        self.assertIn("httponly", cookie)
        self.assertIn("samesite=strict", cookie)
        # 设置密码的页面保持登录
        self.assertEqual(self.http.get("/status").status_code, 200)

        stranger = Client(self.http.base_url)
        public = {("GET", "/health"), ("GET", "/api/admin/session"), ("POST", "/api/admin/login"),
                  ("POST", "/api/admin/logout")}
        checked = 0
        for method, path in self._routes():
            if (method, path) in public or path.startswith(("/api/xtok/", "/api/open/download", "/{")):
                continue
            concrete = re.sub(r"\{[^}]+\}", "x", path)
            with self.subTest(route=f"{method} {path}"):
                reply = stranger(method, concrete, json={} if method in {"POST", "PUT"} else None)
                self.assertEqual(reply.status_code, 401)
                if method != "HEAD":
                    self.assertEqual(reply.json(), {"ok": False, "error": "请先登录", "code": "auth_required"})
                checked += 1
        self.assertGreater(checked, 35)
        self.assertEqual(stranger.get("/health").json(), {"status": "ok"})
        # 手机接口与后台登录互不影响
        self.assertEqual(stranger.get("/api/xtok/hello").status_code, 200)
        self.assertEqual(stranger.get("/api/xtok/library").status_code, 401)

    @staticmethod
    def _routes():
        found = []
        for route in app.routes:
            nested = getattr(route, "original_router", None) or getattr(route, "router", None)
            for item in (nested.routes if nested is not None else [route]):
                for method in getattr(item, "methods", None) or ():
                    found.append((method, item.path))
        return found

    def test_login_logout_and_password_change(self):
        self.http.post("/api/admin/password", {"new": "first password"})
        other = Client(self.http.base_url)
        reply = self._login(other, "nope")
        self.assertEqual((reply.status_code, reply.json()["code"]), (401, "wrong_password"))
        self.assertEqual(self._login(other, "first password").status_code, 200)
        self.assertEqual(other.get("/status").status_code, 200)
        self.assertEqual(self.http.post("/api/admin/password", {"current": "bad", "new": "x" * 8}).status_code, 403)
        self.assertEqual(
            self.http.post("/api/admin/password", {"current": "first password", "new": "second one"}).status_code, 200)
        self.assertEqual(other.get("/status").status_code, 401)  # 其他会话全部失效
        self.assertEqual(self.http.get("/status").status_code, 200)
        self.http.post("/api/admin/logout")
        self.assertEqual(self.http.get("/status").status_code, 401)
        self._login(self.http, "second one")
        self.http.post("/api/admin/password", {"current": "second one", "new": ""})
        self.assertEqual(Client(self.http.base_url).get("/status").status_code, 200)

    def test_login_rate_limit(self):
        self.http.post("/api/admin/password", {"new": "correct horse"})
        stranger = Client(self.http.base_url)
        self.assertEqual([self._login(stranger, "x").status_code for _ in range(6)], [401] * 5 + [429])
        reply = self._login(stranger, "correct horse")
        self.assertEqual((reply.status_code, reply.json()["code"]), (429, "rate_limited"))
        self.assertTrue(0 < reply.json()["retry_after"] <= 301)

    def test_cross_site_writes_are_rejected(self):
        own = self.http.base_url
        cases = [
            ({"Origin": "http://evil.example.com"}, 403),
            ({"Origin": "null"}, 403),
            ({"Origin": own.replace("127.0.0.1", "127.0.0.2")}, 403),
            ({"Sec-Fetch-Site": "cross-site"}, 403),
            ({"Sec-Fetch-Site": "same-site", "Origin": own}, 403),
            ({"Origin": own}, 200),
            ({"Sec-Fetch-Site": "same-origin", "Origin": "http://localhost:5173"}, 200),
            ({"Origin": "https://nas.example.com", "X-Requested-With": "XMLHttpRequest"}, 200),
            ({}, 200),
        ]
        for headers, expected in cases:
            with self.subTest(headers=headers):
                self.assertEqual(self.http.post("/api/admin/xtok/pairing", headers=headers).status_code, expected)
        upload = self.http("POST", "/api/poster/replace-cover", headers={"Origin": "http://evil.example.com"},
                           files={"file": ("a.jpg", b"x")}, data={"stem": "a"})
        self.assertEqual(upload.status_code, 403)
        self.assertEqual(self.http.post("/run-now", headers={"Origin": "http://evil.example.com"}).status_code, 403)
        with patch.dict(os.environ, {"TRUSTED_ORIGINS": "https://nas.example.com"}):
            self.assertEqual(self.http.post("/api/admin/xtok/pairing",
                                            headers={"Origin": "https://nas.example.com"}).status_code, 200)

    def test_unreadable_state_fails_closed(self):
        self.http.post("/api/admin/password", {"new": "correct horse"})
        with patch.object(security.state, "get", side_effect=__import__("sqlite3").DatabaseError("broken")):
            self.assertEqual(Client(self.http.base_url).get("/status").status_code, 503)


class BoundaryTests(ServerTestCase):
    def test_status_hides_secrets_and_save_keeps_them(self):
        self.save_config(open_api_key="super-secret-key", proxy="http://user:pa55word@10.0.0.2:7890")
        text = self.http.get("/status").text
        self.assertNotIn("super-secret-key", text)
        self.assertNotIn("pa55word", text)
        view = json.loads(text)["config"]
        self.assertTrue(view["open_api_key_set"])
        form = {k: view[k] for k in ("download_root", "poster_root", "proxy", "schedule_cron")}
        self.assertEqual(self.http.post("/save", form).json(), {"ok": True})
        saved = config.load_config()
        self.assertEqual((saved["open_api_key"], saved["proxy"]),
                         ("super-secret-key", "http://user:pa55word@10.0.0.2:7890"))
        self.http.post("/save", {**form, "open_api_key": ""})
        self.assertEqual(config.load_config()["open_api_key"], "")
        self.assertEqual(self.http.post("/save", {**form, "schedule_cron": "nope"}).status_code, 400)
        self.assertEqual(self.http.post("/save", {**form, "proxy": "socks5://1.2.3.4:1"}).status_code, 400)

    def test_schedulable_boards_are_saved(self):
        form = {"download_root": str(self.downloads), "default_source": "twiidol", "ranking_range": "yearly_likes",
                "extra_rules": [{"source": "sfmcompile", "range": "newest", "max_downloads": 3},
                                {"source": "twiidol", "range": "random", "max_downloads": 3}]}
        self.assertTrue(self.http.post("/save", form).json()["ok"])
        saved = config.load_config()
        self.assertEqual((saved["default_source"], saved["ranking_range"]), ("twiidol", "yearly_likes"))
        self.assertEqual([r["source"] for r in saved["extra_rules"]], ["sfmcompile"])

    def test_check_dir_refuses_system_paths(self):
        self.assertEqual(self.http.get("/api/check-dir", params={"path": str(self.downloads)}).json(), {"ok": True})
        system = os.environ["SystemRoot"] if os.name == "nt" else "/etc"
        reply = self.http.get("/api/check-dir", params={"path": system}).json()
        self.assertEqual(reply, {"ok": False, "error": "不能使用系统目录"})
        self.assertEqual(self.http.post("/save", {"download_root": system}).status_code, 400)

    def test_poster_files_stay_inside_root(self):
        (self.base / "outside.mp4").write_bytes(b"secret")
        (self.downloads / "a.meta.json").write_text("{}", encoding="utf-8")
        for path in ("/api/poster-video?folder=..&name=outside.mp4", "/api/poster-video?name=../outside.mp4",
                     "/api/poster-video?name=..%5Coutside.mp4", "/api/poster-thumb?name=a.meta.json",
                     "/api/poster-video?name=a.meta.json", "/api/poster-thumb?name="):
            with self.subTest(path=path):
                self.assertEqual(self.http.get(path).status_code, 400)

    def test_strm_only_reaches_videos(self):
        secret = self.base / "secret.txt"
        secret.write_text("secret", encoding="utf-8")
        movie = self.base / "movie.mp4"
        movie.write_bytes(make_mp4())
        targets = {"txt": str(secret), "config": str(self.base / "config.json"), "chain": "local.strm",
                   "local": str(movie), "url": "https://cdn.example.com/a.mp4", "odd": "javascript:alert(1)"}
        for name, target in targets.items():
            (self.downloads / f"{name}.strm").write_text(target, encoding="utf-8")
        codes = {name: self.http.get(f"/api/poster-video?name={name}.strm").status_code for name in targets}
        self.assertEqual(codes, {"txt": 404, "config": 404, "chain": 404, "local": 200, "url": 302, "odd": 404})

    def test_cover_upload_is_validated(self):
        (self.downloads / "v1.mp4").write_bytes(make_mp4())
        (self.downloads / "v1.png").write_bytes(b"old cover")

        def upload(content, name="a.jpg", stem="v1"):
            return self.http("POST", "/api/poster/replace-cover", files={"file": (name, content)}, data={"stem": stem})

        self.assertEqual(upload(b"<svg onload=alert(1)>").status_code, 400)
        self.assertEqual((self.downloads / "v1.png").read_bytes(), b"old cover")
        self.assertEqual(upload(make_cover("x"), stem="../v1").status_code, 400)
        self.assertEqual(upload(make_cover("x"), stem="nothing").status_code, 404)
        self.assertEqual(upload(b"x" * (26 * 1024 * 1024)).status_code, 413)
        self.assertEqual(upload(make_cover("x"), name="a.html").json(), {"ok": True, "thumb": "v1.jpg"})
        self.assertFalse((self.downloads / "v1.png").exists())

    def test_poster_listing_and_delete(self):
        (self.downloads / "v1.mp4").write_bytes(make_mp4())
        (self.downloads / "v1.meta.json").write_text(json.dumps({"id": "v1", "source": "twiidol"}), encoding="utf-8")
        (self.downloads / "v10.mp4").write_bytes(make_mp4())
        item = next(i for i in self.http.get("/api/poster").json()["items"] if i["stem"] == "v1")
        self.assertEqual((item["video_id"], item["source"]), ("v1", "twiidol"))
        self.assertRegex(item["media_key"], r"^[0-9a-f]{24}$")
        # 索引还没过期时新放进来的文件，也要立即带上可用的 key
        folder = self.downloads / "新目录"
        folder.mkdir()
        (folder / "fresh.mp4").write_bytes(make_mp4())
        fresh = self.http.get("/api/poster", params={"folder": "新目录"}).json()["items"][0]
        self.assertEqual(self.http.get(f"/api/admin/media/file/{fresh['media_key']}").status_code, 200)
        reply = self.http.post("/api/poster/delete", {"videos": ["v1.mp4"]}).json()
        self.assertEqual(sorted(reply["deleted"]), ["v1.meta.json", "v1.mp4"])
        self.assertTrue((self.downloads / "v10.mp4").exists())
        self.assertEqual(history.get_status_map(["v1", "v10"]), {"v1": "deleted"})

    def test_headers_errors_and_body_limit(self):
        reply = self.http.get("/api/nothing")
        self.assertEqual((reply.status_code, reply.json()["error"]), (404, "接口不存在"))
        self.assertEqual(reply.headers["x-content-type-options"], "nosniff")
        self.assertEqual(self.http.get("/status").headers["cache-control"], "no-store")
        for path in ("/docs", "/openapi.json", "/redoc"):
            self.assertNotIn("swagger", self.http.get(path).text.lower())
            self.assertNotIn('"paths"', self.http.get(path).text)
        # 服务端会中途断开，单独用一条连接，免得影响后面的请求
        oversized = Client(self.http.base_url)
        self.assertEqual(oversized.post("/save", {"download_root": "x" * (7 * 1024 * 1024)}).status_code, 413)
        chunked = Client(self.http.base_url)("POST", "/save", data=(b"x" * 1024 * 1024 for _ in range(7)),
                            headers={"Content-Type": "application/json"})
        self.assertEqual(chunked.status_code, 413)
        with patch("app.routes.system.get_logs", side_effect=RuntimeError("C:/secret/path")):
            crashed = self.http.get("/status")
        self.assertEqual((crashed.status_code, crashed.json()["error"]), (500, "服务内部错误，请查看后台日志"))
        phone = self.pair()
        bad = phone.post("/api/xtok/downloads", {"title": "缺字段"})
        self.assertEqual(bad.status_code, 400)
        self.assertIsInstance(bad.json()["detail"], str)
        self.assertEqual(phone.get("/api/xtok/library?page=0").status_code, 400)
        self.assertEqual(phone.get("/api/xtok/feed?source=nope").status_code, 400)
        self.assertEqual(phone.get("/api/xtok/feed?source=twiclip&range=treasure").status_code, 400)
        self.fake.overrides = {"https://sfmcompile.club/": lambda h, p, q: h.reply(403, "no")}
        self.assertEqual(phone.get("/api/xtok/feed?source=sfmcompile").status_code, 502)

    def test_index_and_asset_caching(self):
        from app import server

        dist = self.base / "dist"
        dist.mkdir()
        (dist / "index.html").write_text("<html>app</html>", encoding="utf-8")
        self._swap(server, "VUE_DIST", dist)
        for path in ("/", "/poster", "/some/deep/link"):
            page = self.http.get(path)
            self.assertEqual((page.status_code, page.headers["cache-control"]), (200, "no-cache"))
            self.assertEqual(page.headers["x-frame-options"], "DENY")
            self.assertEqual(page.headers["referrer-policy"], "same-origin")
        self.assertEqual(self.http.get("/static/manifest.json").headers["cache-control"], "public, max-age=3600")
        self.assertEqual(self.http.get("/static/..%2f..%2fmain.py").status_code, 404)


class OpenDownloadTests(ServerTestCase):
    config_overrides = {"open_api_key": "open-key-123", "open_download_allow_lan": True}

    def setUp(self):
        super().setUp()
        self._swap(transfer, "MIN_FREE_BYTES", 0)
        self.direct = f"http://127.0.0.1:{self.fake.port}/video.twimg.com/file.mp4"

    def _submit(self, path, url=None, key="open-key-123", **extra):
        return self.http.post("/api/open/download", {"url": url or self.direct, "path": path, "key": key, **extra})

    def _finish(self, reply):
        self.assertEqual(reply.status_code, 200, reply.text)
        task_id = reply.json()["task"]["task_id"]

        def done():
            task = self.http.get(f"/api/open/download/{task_id}").json()["task"]
            return task if task["status"] in {"success", "failed"} else None
        return wait_until(done)

    def test_downloads_into_allowed_folders_without_overwriting(self):
        task = self._finish(self._submit("sub/a.mp4"))
        self.assertEqual((task["status"], task["error"]), ("success", None))
        saved = self.downloads / "sub" / "a.mp4"
        self.assertEqual(saved.stat().st_size, task["size"])
        saved.write_bytes(b"mine")
        self.assertEqual(self._submit(str(saved)).status_code, 409)
        self.assertEqual(saved.read_bytes(), b"mine")
        self._finish(self._submit(str(saved), overwrite=True))
        self.assertGreater(saved.stat().st_size, 1000)
        self._finish(self._submit(str(self.downloads)))  # 传目录时用链接里的文件名
        self.assertTrue((self.downloads / "file.mp4").exists())

    def test_paths_outside_allowed_folders(self):
        extra = self.base / "extra"
        extra.mkdir()
        outside = [str(self.base / "x.mp4"), "../x.mp4", "sub/../../x.mp4", str(self.base / "config.json"),
                   str(extra / "a.mp4"), "a.py", "a.strm", "a.meta.json", ".hidden.mp4", "", "a\x00.mp4"]
        for path in outside:
            with self.subTest(path=path):
                self.assertEqual(self._submit(path).status_code, 400)
        config.save_config({**config.load_config(), "open_download_dirs": [str(extra)]})
        self.assertEqual(self._finish(self._submit(str(extra / "a.mp4")))["status"], "success")

    def test_private_addresses_are_blocked_by_default(self):
        config.save_config({**config.load_config(), "open_download_allow_lan": False})
        before = len(self.fake.requests)
        for index, url in enumerate([self.direct, self.direct.replace("127.0.0.1", "localhost"),
                                     self.direct.replace("127.0.0.1", "[::ffff:127.0.0.1]"),
                                     self.direct.replace("127.0.0.1", "2130706433"), "http://169.254.169.254/latest"]):
            with self.subTest(url=url):
                task = self._finish(self._submit(f"ssrf-{index}.mp4", url=url))
                self.assertEqual(task["status"], "failed")
        # DNS 第一次返回公网、连接时变成内网（重绑定）也要拦住
        with patch("app.net.check_public_host"):
            task = self._finish(self._submit("rebind.mp4"))
            self.assertEqual((task["status"], task["error"]), ("failed", "不允许访问内网或本机地址"))
        self.assertEqual(len(self.fake.requests), before)
        self.assertEqual(list(self.downloads.iterdir()), [])

    def test_key_checks(self):
        self.assertEqual(self._submit("a.mp4", url="ftp://a/b.mp4").status_code, 400)
        self.assertEqual([self._submit("a.mp4", key="wrong").status_code for _ in range(11)], [401] * 10 + [429])
        config.save_config({**config.load_config(), "open_api_key": ""})
        self.assertFalse(__import__("app.open_download", fromlist=["x"]).verify_key(""))


class SyncTests(ServerTestCase):
    def _sync(self, phone, cursor=0, *changes):
        reply = phone.post("/api/xtok/sync", {"cursor": cursor, "changes": list(changes)})
        self.assertEqual(reply.status_code, 200, reply.text)
        return reply.json()

    @staticmethod
    def _change(kind, key, when, deleted=False, **data):
        return {"kind": kind, "key": key, "updated_at": when, "deleted": deleted, "data": data}

    def test_two_phones_converge(self):
        first, second = self.pair("A"), self.pair("B", "harmony")
        now = int(time.time())
        sent = self._sync(first, 0, self._change("like", NUMBER, now - 50, **VIDEO),
                          self._change("progress", NUMBER, now - 50, **VIDEO, position_ms=5000, duration_ms=9000,
                                       finished=False),
                          self._change("mystery", "x", now))
        self.assertEqual((sent["changes"], sent["has_more"]), ([], False))  # 不回显自己的变更
        got = self._sync(second)
        self.assertEqual({c["kind"] for c in got["changes"]}, {"like", "progress"})
        like = next(c for c in got["changes"] if c["kind"] == "like")
        self.assertEqual((like["data"]["title"], like["data"]["url"]), ("测试视频", VIDEO["url"]))
        progress = next(c for c in got["changes"] if c["kind"] == "progress")
        self.assertEqual((progress["data"]["position_ms"], progress["data"]["finished"]), (5000, False))
        self.assertEqual(self._sync(second, got["cursor"])["changes"], [])

        # 较旧的变更不生效，并拿回服务端版本以便纠正
        stale = self._sync(second, got["cursor"], self._change("like", NUMBER, now - 99, deleted=True))
        self.assertEqual([(c["key"], c["deleted"]) for c in stale["changes"]], [(NUMBER, False)])
        newer = self._sync(second, stale["cursor"], self._change("like", NUMBER, now - 10, deleted=True))
        pulled = self._sync(first, sent["cursor"])
        self.assertEqual([(c["kind"], c["deleted"]) for c in pulled["changes"]], [("like", True)])
        self.assertEqual(pulled["cursor"], newer["cursor"])

    def test_clock_skew_bad_rows_and_reset(self):
        phone, other = self.pair("A"), self.pair("B")
        now = int(time.time())
        reply = self._sync(phone, 0, self._change("like", "future", now + 86400, title="t"),
                           self._change("like", "../bad", now), self._change("like", "big", now, title="x" * 9000),
                           self._change("author", "Someone", now, handle="Someone", relation="friend"))
        self.assertEqual([r["key"] for r in reply["rejected"]], ["../bad", "big", "Someone"])
        row = self._sync(other)["changes"][0]
        self.assertLessEqual(row["updated_at"], now + 5)
        # 客户端游标比服务端还大，说明服务端数据被重置过，要从头给
        self.assertEqual(len(self._sync(other, 9999)["changes"]), 1)
        self.assertEqual(phone.post("/api/xtok/sync", {"changes": [self._change("like", "a", 1)] * 501}).status_code, 400)

    def test_large_history_is_paged(self):
        phone, other = self.pair("A"), self.pair("B")
        now = int(time.time())
        for start in range(0, 1200, 400):
            self._sync(phone, 0, *[self._change("like", f"v{n}", now, title="t") for n in range(start, start + 400)])
        cursor, seen, pages = 0, set(), 0
        while True:
            reply = self._sync(other, cursor)
            cursor, pages = reply["cursor"], pages + 1
            seen |= {c["key"] for c in reply["changes"]}
            if not reply["has_more"]:
                break
        self.assertEqual((len(seen), pages), (1200, 3))

    def test_authors_flow_both_ways(self):
        history.ensure_db()
        with history._connect() as db:  # 升级前就有的关注，存在历史库里
            db.execute("INSERT INTO authors VALUES ('oldfriend','OldFriend','follow','老朋友','2026-01-01 00:00:00')")
        phone = self.pair()
        seeded = self._sync(phone)
        self.assertEqual([(c["key"], c["data"]["relation"]) for c in seeded["changes"]], [("oldfriend", "follow")])
        now = int(time.time())
        self._sync(phone, seeded["cursor"], self._change("author", "spammer", now, handle="Spammer", relation="block"))
        self.assertIn("spammer", sync.get_author_sets()[1])  # 定时下载会跳过手机上屏蔽的作者
        self.http.post("/api/authors", {"handle": "@Fresh", "relation": "follow"})
        self.http.post("/api/authors", {"handle": "spammer", "relation": "none"})
        changes = {c["key"]: c for c in self._sync(phone, seeded["cursor"])["changes"]}
        self.assertEqual(changes["fresh"]["data"], {"handle": "Fresh", "relation": "follow"})
        self.assertTrue(changes["spammer"]["deleted"])
        # 手机改了关系，网页上写的备注要留着；备注不下发给手机
        self._sync(phone, seeded["cursor"], self._change("author", "oldfriend", now, handle="OldFriend", relation="block"))
        blocked = self.http.get("/api/authors").json()["blocks"]
        self.assertEqual([(a["display_handle"], a["note"]) for a in blocked], [("OldFriend", "老朋友")])
        self.assertNotIn("note", seeded["changes"][0]["data"])

    def test_send_to_phone_and_web_likes(self):
        phone = self.pair()
        (self.downloads / "本地 视频.mp4").write_bytes(make_mp4(seconds=21))
        library.invalidate()
        key = self.http.get("/api/poster").json()["items"][0]["media_key"]
        self.assertTrue(self.http.post("/api/admin/later", {"item": VIDEO}).json()["ok"])
        self.assertTrue(self.http.post("/api/admin/later", {"media_key": key}).json()["ok"])
        self.assertEqual(self.http.post("/api/admin/later", {"item": {**VIDEO, "url": "https://a.com/x.mp4"}}).status_code, 400)
        self.assertEqual(self.http.post("/api/admin/later", {}).status_code, 400)
        items = {i["video_id"]: i for i in self.http.get("/api/admin/later").json()["items"]}
        self.assertEqual(items[NUMBER]["title"], "测试视频")
        local = items[f"file_{key}"]
        self.assertEqual((local["media_key"], local["url"], local["duration"]), (key, "", 21))

        pulled = {c["key"]: c for c in self._sync(phone)["changes"]}
        self.assertEqual(pulled[f"file_{key}"]["data"]["media_key"], key)
        self.assertTrue(phone.get(f"/api/xtok/library/{key}").json()["stream_url"])
        self.http.delete(f"/api/admin/later/{NUMBER}")
        self.assertEqual(len(self.http.get("/api/admin/later").json()["items"]), 1)

        self.http.post("/api/admin/likes", {"item": VIDEO})
        self.assertEqual(self.http.get("/api/admin/likes").json(), {"ok": True, "ids": [NUMBER]})
        self.http.delete(f"/api/admin/likes/{NUMBER}")
        self.http.post("/api/admin/likes", {"item": VIDEO})  # 同一秒内反复点，以最后一次为准
        self.assertEqual(self.http.get("/api/admin/likes").json()["ids"], [NUMBER])

    def test_phones_sharing_env_token_still_exchange(self):
        now = int(time.time())
        sync.exchange(0, [{"kind": "like", "key": "a", "updated_at": now, "deleted": False, "data": {}}], "env", True)
        reply = sync.exchange(0, [{"kind": "like", "key": "b", "updated_at": now, "deleted": False, "data": {}}], "env", True)
        self.assertEqual([c["key"] for c in reply["changes"]], ["a"])


class ConfigTests(AppTestCase):
    def _write(self, text):
        Path(config.CONFIG_PATH).write_text(text, encoding="utf-8")
        self._swap(config, "_config_cache", None)

    def test_broken_file_is_backed_up_not_overwritten(self):
        broken = '{"download_root": "/data/mine", "proxy": "http://1.2.3.4:1",}'
        self._write(broken)
        loaded = config.load_config()
        self.assertFalse(loaded["auto_download_enabled"])  # 不能按错误的目录和代理去跑定时任务
        self.assertEqual(Path(config.CONFIG_PATH).read_text(encoding="utf-8"), broken)
        config.load_config()
        backups = list(self.base.glob("config.json.broken-*"))
        self.assertEqual([b.read_text(encoding="utf-8") for b in backups], [broken])
        self.assertIn("无法读取", config.config_error())

    def test_single_bad_value_keeps_the_rest(self):
        self._write(json.dumps({"download_root": "/data/mine", "schedule_cron": "bad", "open_api_key": "k",
                                "max_daily_downloads": 7, "legacy_secret": "x"}))
        loaded = config.load_config()
        self.assertEqual((loaded["download_root"], loaded["open_api_key"], loaded["max_daily_downloads"]),
                         ("/data/mine", "k", 7))
        self.assertEqual(loaded["schedule_cron"], "0 3 * * *")
        self.assertNotIn("legacy_secret", loaded)
        self.assertIn("cron", config.config_error())

    def test_new_source_is_enabled_unless_user_was_picky(self):
        legacy = {"download_root": "/d", "extra_rules": [{"range": "trending", "max_downloads": 5}]}
        self.assertEqual(config.validate_config(legacy)["enabled_sources"], list(SOURCE_IDS))
        self.assertEqual(config.validate_config(legacy)["extra_rules"][0]["source"], "pektino")
        upgraded = config.validate_config({**legacy, "enabled_sources": ["pektino", "twiidol", "twiclip"]})
        self.assertEqual(upgraded["enabled_sources"], list(SOURCE_IDS))
        picky = config.validate_config({**legacy, "enabled_sources": ["twiclip"], "default_source": "twiidol"})
        self.assertEqual((picky["enabled_sources"], picky["default_source"]), (["twiclip"], "twiclip"))
        # 升级后再关掉 SFMCompile，不会被重新打开
        closed = config.validate_config({**upgraded, "enabled_sources": ["pektino", "twiidol", "twiclip"]})
        self.assertEqual(closed["enabled_sources"], ["pektino", "twiidol", "twiclip"])
        old_all = config.validate_config({**legacy, "default_source": "twiidol", "ranking_range": "all"})
        self.assertEqual(old_all["ranking_range"], "yearly")

    def test_docker_mounts(self):
        # 单文件挂载：目标是挂载点，rename 报 EBUSY，要改为原地写入
        with patch("app.config.os.replace", side_effect=OSError(16, "Device or resource busy")):
            self.save_config(max_daily_downloads=42)
        self.assertEqual(json.loads(Path(config.CONFIG_PATH).read_text(encoding="utf-8"))["max_daily_downloads"], 42)
        self.assertEqual(list(self.base.glob("*.tmp")), [])
        # 宿主机没有 config.json 时，Docker 会建一个同名目录
        folder = self.base / "mounted" / "config.json"
        folder.mkdir(parents=True)
        (folder / "keep.txt").write_text("x", encoding="utf-8")
        self._swap(config, "CONFIG_PATH", folder)
        self._swap(config, "_config_cache", None)
        config.load_config()
        self.assertTrue((folder / "config.json").is_file())
        self.assertTrue((folder / "keep.txt").exists())


class EntryPointTests(AppTestCase):
    def test_reset_password(self):
        import main

        security.set_password("forgotten password")
        token = security.login("127.0.0.1", "forgotten password")
        with patch("sys.argv", ["main.py", "--reset-password"]), patch("builtins.print"):
            main.main()
        self.assertFalse(security.password_set())
        self.assertFalse(security.session_valid(token))

    def test_puid_switches_user_and_leaves_media_alone(self):
        import main

        calls = []
        fakes = {"getuid": lambda: 0, "chown": lambda path, uid, gid, follow_symlinks: calls.append(Path(path)),
                 "setgroups": lambda groups: calls.append(("groups", groups)),
                 "setgid": lambda gid: calls.append(("gid", gid)), "setuid": lambda uid: calls.append(("uid", uid))}
        for name, fake in fakes.items():
            patcher = patch.object(os, name, fake, create=True)
            patcher.start()
            self.addCleanup(patcher.stop)
        with patch.dict(os.environ, {"PUID": "", "PGID": ""}):
            main._drop_privileges()
        self.assertEqual(calls, [])
        umask = os.umask(0o022)
        self.addCleanup(os.umask, umask)
        with patch.dict(os.environ, {"PUID": "1026", "PGID": "100"}):
            main._drop_privileges()
        self.assertEqual(calls[-3:], [("groups", [100]), ("gid", 100), ("uid", 1026)])  # 顺序不能颠倒
        self.assertFalse([c for c in calls if isinstance(c, Path) and c.is_relative_to(self.downloads)])


class RuleTests(unittest.TestCase):
    def test_cover_hosts(self):
        for url in ("https://pbs.twimg.com/a.jpg", "https://twiclip.app/media/cover/a"):
            self.assertTrue(media_rules.is_cover_url(url))
        for url in ("https://pbs.twimg.com.evil.com/a.jpg", "http://pbs.twimg.com/a.jpg", "https://pbs.twimg.com@evil.com/",
                    "https://evil.com#pbs.twimg.com", "https://pbs.twimg.com:444/a.jpg", "https://pbs.twimg.com/a\n.jpg",
                    None, 1, ""):
            with self.subTest(url=url):
                self.assertFalse(media_rules.is_cover_url(url))

    def test_public_ip(self):
        from app.net import is_public_ip

        for ip in ("10.0.0.1", "192.168.1.1", "172.16.0.1", "127.0.0.1", "169.254.169.254", "0.0.0.0", "::1", "fe80::1",
                   "fd00::1", "::ffff:10.0.0.1", "100.64.0.1", "224.0.0.1", "garbage"):
            self.assertFalse(is_public_ip(ip), ip)
        for ip in ("1.1.1.1", "2606:4700:4700::1111", "198.18.0.5"):  # 最后一个是代理软件的 fake-ip
            self.assertTrue(is_public_ip(ip), ip)


if __name__ == "__main__":
    unittest.main()
