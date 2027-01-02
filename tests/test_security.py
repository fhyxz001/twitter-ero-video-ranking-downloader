"""安全复查发现的问题，逐条对应一个能复现原缺陷的用例。编号与安全复查报告一致。"""
import json
import os
import socket
import sys
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from io import BytesIO
from pathlib import Path
from unittest.mock import patch

from support import AppTestCase, Client, ServerTestCase, wait_until

import requests
from PIL import Image

from app import config, media_api, net, poster, rank_poster, security, sources, transfer
from app.library import library
from app.logging_utils import get_logs


def huge_png(side: int = 7000) -> bytes:
    """文件很小、像素很多的图片。"""
    out = BytesIO()
    Image.new("1", (side, side)).save(out, "PNG")
    return out.getvalue()


class S01S05LoginTests(ServerTestCase):
    def _login(self, password):
        client = Client(self.http.base_url)
        return client, client.post("/api/admin/login", {"password": password})

    def test_old_password_sessions_never_survive_a_change(self):
        """1. 登录与改密码同时进行，旧密码换来的会话也必须失效。"""
        current = "first-password"
        self.http.post("/api/admin/password", {"new": current})
        for index in range(6):
            stop, clients = threading.Event(), []

            def attack(password=current):
                while not stop.is_set():
                    client, reply = self._login(password)
                    if reply.status_code == 200:
                        clients.append(client)

            threads = [threading.Thread(target=attack) for _ in range(4)]
            for thread in threads:
                thread.start()
            wait_until(lambda: clients)
            following = f"password-{index}"
            reply = self.http.post("/api/admin/password", {"current": current, "new": following})
            self.assertEqual(reply.status_code, 200, reply.text)
            stop.set()
            for thread in threads:
                thread.join(20)
            survivors = [c for c in clients if c.get("/status").status_code == 200]
            self.assertEqual(survivors, [], f"第 {index + 1} 轮")
            self.assertEqual(self.http.get("/status").status_code, 200)  # 改密码的页面保持登录
            current = following
            security.login_limiter._failures.clear()

    def test_parallel_guesses_cannot_pass_the_limit(self):
        """5. 并发登录时，真正做校验的次数也不能超过上限。"""
        self.http.post("/api/admin/password", {"new": "right-password"})
        hashed, original = [], security._hash_password

        def counted(*args):
            hashed.append(1)
            return original(*args)

        with patch("app.security._hash_password", counted), ThreadPoolExecutor(60) as pool:
            codes = [r.status_code for _, r in pool.map(self._login, ["wrong-password"] * 60)]
        self.assertEqual((len(hashed), codes.count(401), codes.count(429)), (5, 5, 55))


class S02HostTests(ServerTestCase):
    """2. 没设密码时，只接受自家地址的 Host，避免外部网页借 DNS 重绑定操作后台。"""

    def _status(self, host, client=None, path="/status"):
        return (client or self.http).get(path, headers={"Host": host})

    def test_foreign_hosts_are_refused_without_password(self):
        for host in ("evil.example", "evil.example:2617", "192.168.1.5.nip.io", "nas.lan.evil.example"):
            with self.subTest(host=host):
                reply = self._status(host)
                self.assertEqual((reply.status_code, reply.json()["code"]), (403, "host_not_allowed"))
                for word in ("IP", "密码", "TRUSTED_ORIGINS"):
                    self.assertIn(word, reply.json()["error"])
        reply = self.http.post("/api/admin/xtok/pairing",
                               headers={"Host": "evil.example", "Origin": "http://evil.example"})
        self.assertEqual(reply.status_code, 403)
        reply = self.http.post("/api/admin/password", {"new": "hijacked-password"}, headers={"Host": "evil.example"})
        self.assertEqual(reply.status_code, 403)
        self.assertFalse(security.password_set())

    def test_home_network_names_keep_working(self):
        for host in ("192.168.1.10:2617", "[fe80::1]:2617", "localhost", "nas", "NAS:2617", "nas.local", "nas.local.",
                     "nas.lan", "nas.home.arpa"):
            with self.subTest(host=host):
                self.assertEqual(self._status(host).status_code, 200)

    def test_trusted_origins_and_password_lift_the_limit(self):
        with patch.dict(os.environ, TRUSTED_ORIGINS="https://nas.example.com, video.example.org:8443"):
            self.assertEqual(self._status("nas.example.com").status_code, 200)
            self.assertEqual(self._status("video.example.org:8443").status_code, 200)
            self.assertEqual(self._status("example.com").status_code, 403)
        self.http.post("/api/admin/password", {"new": "right-password"})
        # requests 按 Host 头匹配 Cookie，换了域名要自己带上
        session = self.http.session.cookies.get(security.SESSION_COOKIE)
        for cookie, expected in ((session, 200), ("wrong", 401)):
            reply = Client(self.http.base_url).get(
                "/status", headers={"Host": "nas.example.com", "Cookie": f"{security.SESSION_COOKIE}={cookie}"})
            self.assertEqual(reply.status_code, expected)

    def test_phone_api_is_not_affected(self):
        phone = self.pair()
        self.assertEqual(self._status("nas.example.com", phone, "/api/xtok/capabilities").status_code, 200)


class FakeProxy:
    """记录收到的请求行；对 /start 返回指定的跳转。"""

    def __init__(self, location=""):
        self.seen = seen = []

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                seen.append(self.path)
                self.send_response(302 if self.path.endswith("/start") else 200)
                if self.path.endswith("/start"):
                    self.send_header("Location", location)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"ok")

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.proxies = net.build_proxies(f"http://127.0.0.1:{self.server.server_port}")

    def close(self):
        self.server.shutdown()
        self.server.server_close()


class S03UrlConfusionTests(AppTestCase):
    """3. 校验和请求必须看到同一个主机。"""

    TRICKS = (
        "http://192.168.1.1\\.x.invalid/a.mp4",
        "http://192.168.1.1\\@x.invalid/a.mp4",
        "http://192.168.1.1%5C.x.invalid/a.mp4",
        "http://192.168.1.%31/a.mp4",
        "http://192.168.1.1%09.x.invalid/a.mp4",
    )

    def setUp(self):
        super().setUp()
        self._swap(net, "session_factory", requests.Session)
        real = socket.getaddrinfo

        def resolve(host, *args, **kwargs):
            if str(host).startswith("127."):
                return real(host, *args, **kwargs)
            raise socket.gaierror("名称解析失败")

        patcher = patch("socket.getaddrinfo", resolve)
        patcher.start()
        self.addCleanup(patcher.stop)

    def _open(self, proxy, url):
        with net.open_url(url, policy=net.public_http_url, proxies=proxy.proxies, public_only=True) as response:
            return response.status_code

    def test_proxy_never_receives_a_hidden_lan_address(self):
        for trick in self.TRICKS:
            for redirected in (False, True):
                with self.subTest(trick=trick, redirected=redirected):
                    proxy = FakeProxy(trick)
                    self.addCleanup(proxy.close)
                    with self.assertRaises(ValueError):
                        self._open(proxy, "http://public.invalid/start" if redirected else trick)
                    self.assertEqual(proxy.seen, ["http://public.invalid/start"] if redirected else [])

    def test_normal_links_still_work(self):
        proxy = FakeProxy()
        self.addCleanup(proxy.close)
        for url in ("http://public.invalid/a%20b.mp4?x=1&y=%2F", "http://public.invalid/海边.mp4", "http://a_b.invalid./x"):
            with self.subTest(url=url):
                self.assertEqual(self._open(proxy, url), 200)

    def test_site_policies_reject_accounts_and_backslashes(self):
        for policy in (media_api._site_policy, sources._own_host_policy("pektino.com")):
            for url in ("https://192.168.1.1\\@pektino.com/x", "https://user:pw@pektino.com/x"):
                with self.subTest(url=url), self.assertRaises(ValueError):
                    with net.open_url(url, policy=policy):
                        pass


class S04ParserCostTests(unittest.TestCase):
    """4. 源站返回异常页面时，解析耗时不能随长度平方增长。"""

    def _timed(self, parse, unit, head="", small=64 * 1024, full=2 * 1024 * 1024):
        for size, allowed in ((small, 1.0), (full, 5.0)):
            text = head + unit * (size // len(unit))
            started = time.perf_counter()
            parse(text)
            self.assertLess(time.perf_counter() - started, allowed, f"{unit[:40]!r} {size} 字节")

    def test_sfmcompile(self):
        for unit in ("<a ", "<a href=", '<a href="https://sfmcompile.club/abc/"', "<a x='https://sfmcompile.club/a'",
                     '<a href="https://sfmcompile.club/abc/">title ',
                     "http://sfmcompile.club/wp-content/uploads/", "poster='http://"):
            video = "https://sfmcompile.club/wp-content/uploads/a.mp4 "
            with self.subTest(unit=unit):
                self._timed(sources.parse_sfmcompile_page, unit, f"<article>{'' if 'uploads' in unit else video}")
                self._timed(sources.parse_sfmcompile_page, f"<article>{unit}")

    def test_pektino(self):
        full = media_api.MAX_RESPONSE_BYTES
        for unit in ('"items":[', "self.__next_f.push([", '"items":["', 'self.__next_f.push(["', "page=1", '"items"   ',
                     '"items":[[1],'):
            with self.subTest(unit=unit):
                self._timed(media_api.parse_ssr_media_items, unit, full=full)
                self._timed(media_api.parse_movie_source_links, unit, full=full)

    def test_large_real_page_is_still_parsed(self):
        rows = [{"id": str(n), "url": f"https://video.twimg.com/{n}.mp4", "title": "标题" * 20} for n in range(500)]
        noise = "".join(f'<script>self.__next_f.push([1,{json.dumps("x" * 900)}])</script>' for _ in range(3000))
        payload = json.dumps('3:["$","div",null,{"initialItems":' + json.dumps(rows) + "}]")
        html = f"{noise}<script>self.__next_f.push([1,{payload}])</script>"
        self.assertEqual(len(media_api.parse_ssr_media_items(html)), 500)


class S06ImageTests(ServerTestCase):
    """6. 像素过多的图片不解码。"""

    def test_upload_and_thumbnail(self):
        data = huge_png()
        (self.downloads / "clip.mp4").write_bytes(b"video")
        library.invalidate()
        reply = self.http.post("/api/poster/replace-cover", None, data={"stem": "clip"}, files={"file": ("a.png", data)})
        self.assertEqual(reply.status_code, 400)
        self.assertIn("尺寸", reply.json()["error"])
        self.assertFalse((self.downloads / "clip.png").exists())
        source = self.downloads / "clip.png"
        source.write_bytes(data)
        self.assertEqual(poster._get_or_create_thumb(source), source)

    def test_remote_covers(self):
        data = huge_png()
        url = "https://pbs.twimg.com/media/huge.png"
        self.fake.overrides = {url: lambda h, p, q: h.reply(200, data, "image/png")}
        self.assertFalse(transfer.save_cover(url, self.downloads / "a.mp4", None))
        self.assertEqual(list(self.downloads.iterdir()), [])
        self.assertIsNone(rank_poster._download_one(url, None))

    def test_collage_keeps_only_small_copies(self):
        out = BytesIO()
        Image.new("RGB", (3000, 2000), (9, 9, 9)).save(out, "JPEG")
        url = "https://pbs.twimg.com/media/big.jpg"
        self.fake.overrides = {url: lambda h, p, q: h.reply(200, out.getvalue(), "image/jpeg")}
        image = rank_poster._download_one(url, None)
        self.assertLessEqual(max(image.width / rank_poster.CELL_W, image.height / rank_poster.CELL_H), 1)

    def test_few_images_are_decoded_at_once(self):
        from app.images import open_image

        out = BytesIO()
        Image.new("RGB", (20, 20)).save(out, "PNG")
        active, peak, lock = [0], [0], threading.Lock()

        def decode(_):
            with open_image(BytesIO(out.getvalue())):
                with lock:
                    active[0] += 1
                    peak[0] = max(peak[0], active[0])
                time.sleep(0.02)
                with lock:
                    active[0] -= 1

        with ThreadPoolExecutor(12) as pool:
            list(pool.map(decode, range(12)))
        self.assertLessEqual(peak[0], 2)


class S07NestedJsonTests(ServerTestCase):
    """7. 一个嵌套过深的 JSON 不能拖垮整个列表。"""

    NESTED = "[" * 60_000

    def test_broken_sidecar(self):
        (self.downloads / "bad.mp4").write_bytes(b"one")
        (self.downloads / "bad.meta.json").write_text(self.NESTED, encoding="utf-8")
        (self.downloads / "good.mp4").write_bytes(b"two!")
        library.invalidate()
        reply = self.pair().get("/api/xtok/library")
        self.assertEqual(reply.status_code, 200, reply.text)
        self.assertEqual(len(reply.json()["items"]), 2)

    def test_site_responses(self):
        nested = lambda h, p, q: h.reply(200, '{"items":' + self.NESTED, "application/json")
        self.fake.overrides = {f"https://{host}/": nested
                               for host in ("pektino.com", "www.twiidol.com", "twiclip.app")}
        for source in ("pektino", "twiidol", "twiclip"):
            with self.subTest(source=source), self.assertRaises(ValueError):
                sources.fetch_media_items(None, source, "daily")
        self.assertFalse(sources.probe_media_source(None, "pektino")["ok"])
        media_api.parse_ssr_media_items(f'"items":{self.NESTED}{"]" * 60_000}')


class SettingsTests(ServerTestCase):
    def _save(self, **changes):
        return self.http.post("/save", {"download_root": str(self.downloads), "auto_download_enabled": False, **changes})

    def test_s08_open_download_dirs_reject_system_folders(self):
        system = [os.environ["SystemRoot"]] if os.name == "nt" else ["/etc", "/usr/share", "/"]
        for path in [*system, "relative/folder"]:
            with self.subTest(path=path):
                self.assertEqual(self._save(open_download_dirs=[path]).status_code, 400)
        self.assertEqual(self._save(open_download_dirs=[str(self.base)]).status_code, 200)
        self.assertEqual(config.load_config()["open_download_dirs"], [str(self.base)])

    def test_s09_link_credentials_stay_out_of_logs(self):
        self.save_config(open_api_key="k" * 20, open_download_allow_lan=True)
        reply = self.http.post("/api/open/download", {
            "key": "k" * 20, "url": "http://someone:pa55word@127.0.0.1:9/a.mp4?sig=s3cret", "path": "a.mp4"})
        self.assertEqual(reply.status_code, 200, reply.text)
        wait_until(lambda: any("外部下载失败" in line for line in get_logs()))
        text = "\n".join(get_logs())
        self.assertIn("http://127.0.0.1:9/a.mp4", text)
        for secret in ("pa55word", "someone", "s3cret"):
            self.assertNotIn(secret, text)

    def test_s10_proxy_user_is_masked_and_restored(self):
        for proxy in ("http://s3cret-token@10.0.0.2:7890", "http://user:s3cret-token@10.0.0.2:7890"):
            with self.subTest(proxy=proxy):
                self.save_config(proxy=proxy)
                reply = self.http.get("/status")
                self.assertNotIn("s3cret-token", reply.text)
                shown = reply.json()["config"]["proxy"]
                self.assertEqual(self._save(proxy=shown).status_code, 200)
                self.assertEqual(config.load_config()["proxy"], proxy)
                # 打码后的地址被改动过就无法还原，不能把星号当成账号存下来
                self.assertEqual(self._save(proxy=shown.replace("10.0.0.2", "10.0.0.3")).status_code, 400)
        for bad in ("http://user:pw@bad host:80", "http://10.0.0.2\\@x:80", "http://10.0.0.2:99999", "socks5://10.0.0.2:1"):
            with self.subTest(bad=bad):
                self.assertEqual(self._save(proxy=bad).status_code, 400)
        self.assertEqual(self._save(proxy="http://my_proxy:7890").status_code, 200)

    def test_s12_new_keys_must_be_long_enough(self):
        self.save_config(open_api_key="short")
        self.assertTrue(self.http.get("/status").json()["config"]["open_api_key_weak"])
        self.assertEqual(self._save().status_code, 200)  # 不改 key 时照常保存
        self.assertEqual(self._save(open_api_key="short").status_code, 200)
        self.assertEqual(config.load_config()["open_api_key"], "short")
        self.assertEqual(self._save(open_api_key="other").status_code, 400)
        self.assertEqual(self._save(open_api_key="x" * 16).status_code, 200)
        self.assertFalse(self.http.get("/status").json()["config"]["open_api_key_weak"])
        self.assertEqual(self._save(open_api_key="").status_code, 200)
        self.assertFalse(self.http.get("/status").json()["config"]["open_api_key_weak"])

    def test_s13_oversized_lists_are_rejected_early(self):
        for field, value in (("extra_rules", [1] * 400_000), ("enabled_sources", ["x"] * 100),
                             ("open_download_dirs", ["x"] * 100)):
            with self.subTest(field=field):
                started = time.monotonic()
                reply = self._save(**{field: value})
                self.assertEqual(reply.status_code, 422)
                self.assertIn(field, reply.json()["error"])
                self.assertLess(time.monotonic() - started, 1.5)

    def test_s14_unexpected_errors_keep_security_headers(self):
        with patch("app.routes.system.get_logs", side_effect=RuntimeError("boom")):
            reply = self.http.get("/status")
        self.assertEqual(reply.status_code, 500)
        self.assertEqual((reply.headers.get("X-Content-Type-Options"), reply.headers.get("Cache-Control")),
                         ("nosniff", "no-store"))
        self.assertNotIn("boom", reply.text)

    def test_requests_right_after_a_crash_succeed(self):
        with patch("app.routes.system.get_logs", side_effect=RuntimeError("boom")):
            for _ in range(40):
                self.assertEqual(self.http.get("/status").status_code, 500)
                self.assertEqual(self.http.post("/api/admin/xtok/pairing").status_code, 200)


class DeploymentTests(AppTestCase):
    def test_s11_access_log_does_not_record_signed_links(self):
        import main

        with patch("uvicorn.run") as run, patch.object(sys, "argv", ["main.py"]):
            main.main()
        self.assertIs(run.call_args.kwargs["access_log"], False)

    @unittest.skipIf(os.name == "nt", "Windows 没有 POSIX 权限")
    def test_s15_config_files_are_private(self):
        path = Path(config.CONFIG_PATH)
        self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        path.chmod(0o640)  # 用户自己调整过的权限要保留
        self.save_config(waterfall_per_page=50)
        self.assertEqual(path.stat().st_mode & 0o777, 0o640)
        path.chmod(0o644)
        path.write_text("{broken", encoding="utf-8")
        config.load_config()
        backups = [p for folder in (path.parent, Path(config.BACKUP_DIR)) for p in folder.glob("config.json.broken-*")]
        self.assertTrue(backups)
        self.assertEqual({p.stat().st_mode & 0o777 for p in backups}, {0o600})


if __name__ == "__main__":
    unittest.main()