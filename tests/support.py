"""测试公共部分。必须在导入 app 之前导入：先把配置、数据库和缓存指到临时目录。"""
import atexit
import json
import os
import shutil
import socket
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
FIXTURES = Path(__file__).parent / "fixtures"
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

WORKDIR = Path(tempfile.mkdtemp(prefix="xtok-tests-")).resolve()
atexit.register(shutil.rmtree, WORKDIR, ignore_errors=True)
os.environ.update(
    APP_CONFIG=str(WORKDIR / "config.json"),
    APP_STATE_DIR=str(WORKDIR / "state"),
    APP_CACHE_DIR=str(WORKDIR / "cache"),
)
for name in ("XTOK_TASK_DB", "XTOK_API_TOKEN", "TRUSTED_ORIGINS", "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"):
    os.environ.pop(name, None)

import requests  # noqa: E402

from app import config, devices, downloader, history, library, net, security, sources, state  # noqa: E402
from app.routes import open_download, xtok  # noqa: E402
from fake_sources import FakeSources  # noqa: E402


def read_fixture(name: str) -> str:
    return (FIXTURES / name).read_text(encoding="utf-8")


def load_fixture(name: str):
    return json.loads(read_fixture(name))


def wait_until(check, timeout: float = 10.0, message: str = "等待超时"):
    """轮询直到 check() 返回真值，并返回该值。"""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = check()
        if value:
            return value
        time.sleep(0.03)
    raise AssertionError(message)


class AppTestCase(unittest.TestCase):
    """每个用例一套全新的目录、配置、数据库和假站点。"""

    fake_options: dict = {}
    config_overrides: dict = {}

    def setUp(self):
        self.base = Path(tempfile.mkdtemp(dir=WORKDIR))
        self.downloads = self.base / "downloads"
        self.downloads.mkdir()
        self.fake = FakeSources(**self.fake_options)
        self.addCleanup(self.fake.close)

        self._swap(net, "session_factory", self.fake.session)
        self._swap(config, "CONFIG_PATH", self.base / "config.json")
        self._swap(config, "BACKUP_DIR", self.base)
        self._swap(config, "_config_cache", None)
        self._swap(history, "DB_PATH", self.base / "history.db")
        self._swap(history, "LEGACY_HISTORY_DB_PATH", self.base / "legacy-history.db")
        self._swap(history, "_initialized_path", None)
        state.state.use(self.base / "state.db")
        sources.clear_source_caches()
        for gate in sources.GATES.values():
            self._swap(gate, "interval", 0.0)
        library.library.__init__()
        devices.pairing.cancel()
        for limiter in (security.login_limiter, xtok.pair_limiter, open_download.key_limiter):
            limiter._failures.clear()
        downloader.runtime_state.update(is_running=False, last_run_time=None, last_result="尚未执行")
        self.save_config(**self.config_overrides)

    def _swap(self, target, name, value):
        original = getattr(target, name)
        setattr(target, name, value)
        self.addCleanup(setattr, target, name, original)

    def save_config(self, **changes):
        config.save_config({**config.DEFAULT_CONFIG, "download_root": str(self.downloads),
                            "auto_download_enabled": False, **changes})


class Client:
    """不读系统代理的 HTTP 客户端，默认带上同源页面会带的头。"""

    def __init__(self, base_url: str):
        self.base_url = base_url
        self.session = requests.Session()
        self.session.trust_env = False

    def __call__(self, method: str, path: str, **kwargs) -> requests.Response:
        kwargs.setdefault("timeout", 15)
        kwargs.setdefault("allow_redirects", False)
        return self.session.request(method, self.base_url + path, **kwargs)

    def get(self, path: str, **kwargs):
        return self("GET", path, **kwargs)

    def post(self, path: str, json=None, **kwargs):
        return self("POST", path, json=json, **kwargs)

    def delete(self, path: str, **kwargs):
        return self("DELETE", path, **kwargs)


class ServerTestCase(AppTestCase):
    """真正启动一次服务，用例通过套接字发 HTTP 请求。"""

    def setUp(self):
        super().setUp()
        self.start_server()

    def start_server(self):
        import uvicorn

        from app.server import app

        listener = socket.socket()
        listener.bind(("127.0.0.1", 0))
        self.port = listener.getsockname()[1]
        self.server = uvicorn.Server(uvicorn.Config(app, log_level="critical", timeout_graceful_shutdown=2))
        self._thread = threading.Thread(target=self.server.run, kwargs={"sockets": [listener]}, daemon=True)
        self._thread.start()
        self.addCleanup(self.stop_server)
        wait_until(lambda: self.server.started, message="服务没有启动")
        self.http = Client(f"http://127.0.0.1:{self.port}")

    def stop_server(self):
        self.server.should_exit = True
        self._thread.join(15)
        self.assertFalse(self._thread.is_alive(), "服务没有正常退出")

    def pair(self, name: str = "Pixel 9", platform: str = "android") -> Client:
        """走一遍真实配对流程，返回带令牌的客户端。"""
        code = self.http.post("/api/admin/xtok/pairing").json()["pairing"]["code"]
        reply = self.http.post("/api/xtok/pair", {"code": code, "device": name, "platform": platform})
        self.assertEqual(reply.status_code, 200, reply.text)
        phone = Client(self.http.base_url)
        phone.session.headers["Authorization"] = f"Bearer {reply.json()['token']}"
        phone.device_id = reply.json()["device_id"]
        return phone
