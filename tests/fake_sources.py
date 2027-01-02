"""本地假站点：按四个数据源和视频 CDN 的真实接口形状返回数据。

测试不访问真实站点。这里起一个本地 HTTP 服务器，再用自定义适配器把
https://<域名>/<路径> 转到 http://127.0.0.1:<端口>/<域名>/<路径>。除了域名解析和 TLS，
走的都是真实的套接字、重定向、Range 和流式传输。
"""
import hashlib
import io
import json
import re
import struct
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Callable, Dict, List, Optional
from urllib.parse import parse_qs, urlsplit, urlunsplit

import requests
from requests.adapters import HTTPAdapter

HOSTS = {
    "pektino.com", "www.pektino.com", "www.twiidol.com", "twiclip.app",
    "sfmcompile.club", "video.twimg.com", "pbs.twimg.com",
}
WORDS = ["海边日落", "街舞练习室", "周末露营", "城市夜景", "猫咪日常", "咖啡拉花", "滑板少年", "雨天窗边"]
AUTHORS = ["sample_user_a", "sample_user_b", "sample_user_c", "sample_user_d"]


def make_mp4(seconds: int = 12, size: int = 200_000) -> bytes:
    """结构合法的最小 MP4：ftyp + moov/mvhd + mdat 填充。能校验和读时长，但没有可播放的画面。"""
    def box(kind: bytes, body: bytes) -> bytes:
        return struct.pack(">I", 8 + len(body)) + kind + body

    mvhd = struct.pack(">IIIII", 0, 0, 0, 1000, seconds * 1000) + b"\0" * 80
    head = box(b"ftyp", b"isom\0\0\2\0isomiso2mp41") + box(b"moov", box(b"mvhd", mvhd))
    return head + box(b"mdat", b"\x5a" * max(0, size - len(head) - 8))


def make_cover(seed: str) -> bytes:
    from PIL import Image, ImageDraw

    digest = hashlib.md5(seed.encode()).digest()
    top, bottom = digest[:3], digest[3:6]
    image = Image.new("RGB", (540, 960))
    draw = ImageDraw.Draw(image)
    for y in range(960):
        draw.line([(0, y), (540, y)], fill=tuple(a + (b - a) * y // 960 for a, b in zip(top, bottom)))
    draw.ellipse([120, 320, 420, 620], outline=(255, 255, 255), width=6)
    out = io.BytesIO()
    image.save(out, "JPEG", quality=80)
    return out.getvalue()


class _QuietServer(ThreadingHTTPServer):
    daemon_threads = True

    def handle_error(self, request, client_address):
        pass  # 取消下载会主动断开连接，不需要打印堆栈


class FakeSources:
    """假站点本体。requests 记录收到的请求，overrides 可按地址前缀替换响应。"""

    def __init__(self, speed: int = 0, video_size: int = 200_000, video_file: Optional[bytes] = None, total: int = 90):
        self.speed = speed  # 每秒字节数，0 表示不限速
        self.video_size = video_size
        self.video_file = video_file
        self.total = total
        self.requests: List[dict] = []
        self.unexpected: List[str] = []
        self.overrides: Dict[str, Callable[[BaseHTTPRequestHandler, str, dict], None]] = {}
        self._covers: Dict[str, bytes] = {}
        self._server = _QuietServer(("127.0.0.1", 0), self._handler())
        self.port = self._server.server_address[1]
        threading.Thread(target=self._server.serve_forever, daemon=True).start()

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()

    def session(self) -> requests.Session:
        session = requests.Session()
        adapter = _RewriteAdapter(self)
        session.mount("https://", adapter)
        return session

    def count(self, prefix: str) -> int:
        return sum(1 for r in self.requests if r["url"].startswith(prefix))

    # ── 数据 ──

    def _item(self, index: int) -> dict:
        number = 1_900_000_000_000_000_000 + index
        return {
            "number": number,
            "title": f"{WORDS[index % len(WORDS)]} {index + 1}",
            "author": AUTHORS[index % len(AUTHORS)],
            "views": 90_000 - index * 731,
            "likes": 8_000 - index * 53,
            "seconds": 8 + index * 7 % 50,
        }

    def _video_url(self, number: int) -> str:
        return f"https://video.twimg.com/amplify_video/{number}/vid/avc1/720x1280/clip.mp4?tag=12"

    def _pektino_rows(self, start: int, count: int) -> List[dict]:
        rows = []
        for index in range(start, min(start + count, self.total)):
            item = self._item(index)
            rows.append({
                "id": str(item["number"]), "url_cd": f"cd{index:06d}", "url": self._video_url(item["number"]),
                "thumbnail": f"https://pbs.twimg.com/media/{item['number']}.jpg", "title": item["title"],
                "pv": item["views"], "favorite": item["likes"], "time": item["seconds"],
                "tweet_account": item["author"], "tweet_url": f"https://x.com/{item['author']}/status/{item['number']}",
                "posted_at": "2026-12-20T08:00:00Z",
            })
        return rows

    # ── 路由 ──

    def _route(self, handler, host: str, path: str, query: Dict[str, str]) -> None:
        reply = handler.reply
        if host in {"pektino.com", "www.pektino.com"}:
            if path == "/api/media":
                page, size = int(query["page"]), int(query["per_page"])
                last = (self.total + size - 1) // size
                reply(200, json.dumps({"items": self._pektino_rows((page - 1) * size, size),
                                       "currentPage": page, "lastPage": last}), "application/json")
            elif path.startswith("/zh-CN/movie/"):
                flight = json.dumps({"movie": {"tweet_url": "https://x.com/sample_user_a/status/1900000000000000001",
                                               "tweet_account": "sample_user_a"}})
                reply(200, f"<script>self.__next_f.push([1,{json.dumps(flight)}])</script>", "text/html")
            elif path.startswith("/zh-CN"):
                page = int(query.get("page", 1))
                start = (int(time.time()) % 60 if path.endswith("random") else (page - 1) * 20)
                flight = json.dumps({"initialItems": self._pektino_rows(start, 20)})
                links = "".join(f'<a href="?page={n}">{n}</a>' for n in range(1, self.total // 20 + 1))
                reply(200, f"<script>self.__next_f.push([1,{json.dumps(flight)}])</script>{links}", "text/html")
            elif path.endswith(".mp4"):
                self._send_video(handler, path)
            else:
                reply(404, "not found")
        elif host == "www.twiidol.com" and path in {"/api/ranking", "/api/history"}:
            start, limit = int(query.get("cursor", 0)), int(query["limit"])
            if query.get("random"):
                start = int(hashlib.md5(query["seed"].encode()).hexdigest(), 16) % 40
            rows = []
            for index in range(start, min(start + limit, self.total)):
                item = self._item(index + 200)
                rows.append({
                    "mediaKey": str(item["number"]), "tweetId": str(item["number"]),
                    "bestVideoUrl": self._video_url(item["number"]),
                    "thumbnailUrl": f"https://pbs.twimg.com/media/{item['number']}.jpg",
                    "createdAt": "2026-12-21T05:50:03.905Z", "count": 3,
                    "userName": item["author"], "userDisplayName": item["title"],
                })
            following = start + limit
            reply(200, json.dumps({"ok": True, "items": rows,
                                   "nextCursor": following if following < self.total else None}), "application/json")
        elif host == "twiclip.app":
            if path == "/api/clips":
                start, size = int(query["offset"]), 20 if query["board"] == "newest" else 40
                rows = []
                for index in range(start, min(start + size, self.total)):
                    item = self._item(index + 400)
                    clip = [f"x-{item['number']}-1", f"twixive-{item['number']}", f"clip-{index:04d}_"][index % 3]
                    rows.append({"id": clip, "rank": index + 1, "likes": item["likes"], "views": item["views"],
                                 "estimated_likes": item["likes"] if index % 2 else None,
                                 "duration_seconds": item["seconds"] + 0.5, "author": item["author"],
                                 "caption": f"@{item['author']} · {item['title']}",
                                 "page": f"https://x.com/i/status/{item['number']}/video/1"})
                reply(200, json.dumps({"total": self.total, "items": rows}), "application/json")
            elif path.startswith("/media/video/"):
                number = 1_900_000_000_000_000_000 + int(hashlib.md5(path.encode()).hexdigest()[:8], 16)
                reply(302, "", headers={"Location": self._video_url(number)})
            elif path.startswith("/media/cover/"):
                reply(302, "", headers={"Location": f"https://pbs.twimg.com/media/{path.rsplit('/', 1)[-1]}.jpg"})
            elif path.startswith("/tweet/"):
                reply(302, "", headers={"Location": "https://x.com/sample_user_a/status/1900000000000000001"})
            else:
                reply(404, "not found")
        elif host == "sfmcompile.club":
            match = re.fullmatch(r"/(?:page/(\d+)/)?", path)
            if path.startswith("/wp-content/uploads/") and path.endswith(".mp4"):
                self._send_video(handler, path)
            elif path.startswith("/wp-content/uploads/"):
                self._send_cover(handler, path)
            elif match and int(match.group(1) or 1) <= 3:
                page = int(match.group(1) or 1)
                blocks = []
                for index in range((page - 1) * 10, page * 10):
                    title = WORDS[index % len(WORDS)]
                    blocks.append(
                        f'<article id="post-{index}"><h2><a href="https://sfmcompile.club/sample-post-{index}/">'
                        f"{title} &amp; {index + 1}</a></h2>"
                        f'<video poster="https://sfmcompile.club/wp-content/uploads/2026/12/cover-{index}.jpg">'
                        f'<source src="http://sfmcompile.club/wp-content/uploads/2026/12/post-{index}.mp4"></video>'
                        "</article>")
                reply(200, f"<html><body>{''.join(blocks)}</body></html>", "text/html; charset=UTF-8")
            else:
                reply(404, "<html>not found</html>", "text/html")
        elif host == "video.twimg.com":
            self._send_video(handler, path)
        elif host == "pbs.twimg.com":
            self._send_cover(handler, path)
        else:
            reply(404, "not found")

    def video_bytes(self, path: str) -> bytes:
        if self.video_file is not None:
            return self.video_file
        seed = int(hashlib.md5(path.encode()).hexdigest()[:4], 16)
        return make_mp4(8 + seed % 50, self.video_size + seed)

    def _send_cover(self, handler, path: str) -> None:
        if path not in self._covers:
            self._covers[path] = make_cover(path)
        handler.reply(200, self._covers[path], "image/jpeg")

    def _send_video(self, handler, path: str) -> None:
        data = self.video_bytes(path)
        status, headers = 200, {"Accept-Ranges": "bytes"}
        match = re.fullmatch(r"bytes=(\d+)-(\d*)", handler.headers.get("Range", ""))
        if match:
            start = int(match.group(1))
            end = min(int(match.group(2) or len(data) - 1), len(data) - 1)
            if start >= len(data):
                handler.reply(416, "", headers={"Content-Range": f"bytes */{len(data)}"})
                return
            headers["Content-Range"] = f"bytes {start}-{end}/{len(data)}"
            status, data = 206, data[start:end + 1]
        handler.reply(status, data, "video/mp4", headers)

    def _handler(self):
        fake = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args):
                pass

            def reply(self, status, body=b"", content_type="text/plain", headers=None, length=None):
                data = body.encode("utf-8") if isinstance(body, str) else body
                self.send_response(status)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(data) if length is None else length))
                for name, value in (headers or {}).items():
                    self.send_header(name, value)
                self.end_headers()
                step = 16 * 1024
                for start in range(0, len(data), step):
                    chunk = data[start:start + step]
                    self.wfile.write(chunk)
                    if fake.speed and content_type == "video/mp4":
                        time.sleep(len(chunk) / fake.speed)
                if length is not None and length != len(data):
                    self.close_connection = True

            def do_GET(self):
                _, host, rest = self.path.split("/", 2)
                parsed = urlsplit("/" + rest)
                url = f"https://{host}{self.path[len(host) + 1:]}"
                query = {key: values[-1] for key, values in parse_qs(parsed.query, keep_blank_values=True).items()}
                fake.requests.append({"url": url, "headers": dict(self.headers), "time": time.monotonic()})
                try:
                    for prefix, override in fake.overrides.items():
                        if url.startswith(prefix):
                            override(self, parsed.path, query)
                            return
                    fake._route(self, host, parsed.path, query)
                except OSError:
                    self.close_connection = True

        return Handler


class _RewriteAdapter(HTTPAdapter):
    def __init__(self, fake: FakeSources):
        self.fake = fake
        super().__init__()

    def send(self, request, **kwargs):
        original = request.url
        parts = urlsplit(original)
        if parts.hostname not in HOSTS:
            self.fake.unexpected.append(original)
            raise requests.ConnectionError(f"测试环境没有这个站点：{parts.hostname}")
        request = request.copy()
        request.url = urlunsplit(("http", f"127.0.0.1:{self.fake.port}", f"/{parts.hostname}{parts.path or '/'}",
                                  parts.query, ""))
        kwargs["verify"] = False
        kwargs["proxies"] = {}
        response = super().send(request, **kwargs)
        response.url = original
        return response
