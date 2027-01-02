"""本地联调用的服务：真实后端 + 假站点 + 现成的示例数据，不访问外网，也不碰正式配置。

  .venv\\Scripts\\python.exe tests\\devserver.py --port 2618

数据默认放在系统临时目录的 xtok-dev 下，重启后保留；--reset 清空重来。
--video 指定一个能播放的 MP4，所有在线视频都会返回它，便于调试播放器。
"""
import argparse
import json
import os
import shutil
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT), str(Path(__file__).resolve().parent)]


def seed(downloads: Path, video: bytes = None) -> None:
    """造几条本地视频：平铺、按作者归档、手动放入各一类。"""
    from fake_sources import AUTHORS, WORDS, make_cover, make_mp4

    for index in range(14):
        author = AUTHORS[index % len(AUTHORS)]
        video_id = str(1_800_000_000_000_000_000 + index)
        folder = downloads / author if index % 2 else downloads
        folder.mkdir(parents=True, exist_ok=True)
        (folder / f"{video_id}.mp4").write_bytes(video or make_mp4(10 + index * 3, 300_000 + index * 40_000))
        (folder / f"{video_id}.jpg").write_bytes(make_cover(video_id))
        (folder / f"{video_id}.meta.json").write_text(json.dumps({
            "id": video_id, "title": f"{WORDS[index % len(WORDS)]}（本地 {index + 1}）",
            "source": ("pektino", "twiidol", "twiclip", "sfmcompile")[index % 4], "tweet_account": author,
            "author_url": f"https://x.com/{author}", "tweet_url": f"https://x.com/{author}/status/{video_id}",
        }, ensure_ascii=False), encoding="utf-8")
        os.utime(folder / f"{video_id}.mp4", (1_767_000_000 + index * 3600,) * 2)
    (downloads / "手动放入的视频.mp4").write_bytes(video or make_mp4(25, 500_000))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--port", type=int, default=2618)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--data", type=Path, default=Path(tempfile.gettempdir()) / "xtok-dev")
    parser.add_argument("--speed", type=int, default=600, help="假视频站限速，KB/s，0 为不限速")
    parser.add_argument("--size", type=int, default=4000, help="假视频大小，KB")
    parser.add_argument("--video", type=Path, help="用这个 MP4 代替合成视频")
    parser.add_argument("--reset", action="store_true", help="清空上次的调试数据")
    args = parser.parse_args()
    if args.port == 2617:
        parser.error("2617 可能是正式服务，请换一个端口")

    data = args.data.resolve()
    if args.reset and (data / ".xtok-dev").exists():
        shutil.rmtree(data)
    fresh = not (data / ".xtok-dev").exists()
    downloads = data / "downloads"
    downloads.mkdir(parents=True, exist_ok=True)
    (data / ".xtok-dev").touch()
    os.environ.update(APP_CONFIG=str(data / "config.json"), APP_STATE_DIR=str(data / "state"),
                      APP_CACHE_DIR=str(data / "cache"))
    os.environ.pop("XTOK_TASK_DB", None)

    from app import config, net
    from fake_sources import FakeSources

    video = args.video.read_bytes() if args.video else None
    fake = FakeSources(speed=args.speed * 1024, video_size=args.size * 1024, video_file=video)
    net.session_factory = fake.session
    if fresh:
        seed(downloads, video)
        config.save_config({**config.DEFAULT_CONFIG, "download_root": str(downloads), "auto_download_enabled": False})

    import uvicorn

    from app.server import app

    print(f"后台：http://{args.host}:{args.port}   数据：{data}", flush=True)
    uvicorn.run(app, host=args.host, port=args.port, log_level="warning", timeout_graceful_shutdown=2)


if __name__ == "__main__":
    main()
