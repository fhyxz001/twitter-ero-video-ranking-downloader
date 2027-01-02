"""程序入口：Docker / python 直接运行统一从这里启动。

  python main.py                    启动服务
  python main.py --reset-password   忘记后台密码时清除密码（需要能登录到主机）

业务代码按职责拆分在 app/ 包内：
  paths.py / config.py / state.py   路径、配置文件、状态数据库
  source_specs.py / media_rules.py  数据源能力声明、视频 ID 与地址规则
  net.py / media_api.py / sources.py  对外请求、四个数据源的客户端
  transfer.py / xtok_download.py    文件传输、持久下载队列
  images.py / offload.py            图片解码限制、慢请求的线程额度
  downloader.py                     定时下载
  library.py / poster.py            媒体库索引、本地视频页
  devices.py / sync.py / relay.py   手机配对与签名链接、跨设备同步、中转
  security.py                       后台登录、跨站防护、限流
  routes/ 与 server.py              路由与 FastAPI 应用装配
"""
import os
import sys


def _drop_privileges() -> None:
    """设置了 PUID / PGID 时，以 root 整理好目录权限后切换到该用户运行。"""
    uid_text, gid_text = os.getenv("PUID", "").strip(), os.getenv("PGID", "").strip()
    if not uid_text or not hasattr(os, "setuid") or os.getuid() != 0:
        return
    uid = int(uid_text)
    gid = int(gid_text) if gid_text else uid
    if uid == 0:
        return

    from app.paths import CACHE_DIR, CONFIG_PATH, HISTORY_DB_PATH, STATE_DIR, TASK_DB_PATH

    # 只接管程序自己的数据文件，不碰用户的媒体目录和程序代码
    owned = [STATE_DIR, TASK_DB_PATH.parent, CONFIG_PATH]
    for database in (TASK_DB_PATH, HISTORY_DB_PATH):
        owned.extend(database.parent.glob(f"{database.name}*"))
    if CONFIG_PATH.is_dir():
        owned.extend(CONFIG_PATH.glob("config.json*"))
    for name in ("logs", ".thumb_cache", ".rank_poster_cache"):
        directory = CACHE_DIR / name
        directory.mkdir(parents=True, exist_ok=True)
        owned.extend([directory, *directory.iterdir()])
    for path in owned:
        if path.exists():
            try:
                os.chown(path, uid, gid, follow_symlinks=False)
            except OSError as exc:
                print(f"无法修改 {path} 的属主：{exc}", file=sys.stderr)
    os.setgroups([gid])
    os.setgid(gid)
    os.setuid(uid)
    os.umask(0o002)


def main() -> None:
    _drop_privileges()
    if "--reset-password" in sys.argv[1:]:
        from app.security import set_password

        set_password("")
        print("后台密码已清除，请尽快在网页后台重新设置。")
        return

    import uvicorn

    from app.server import app

    uvicorn.run(
        app,
        host=os.getenv("APP_HOST", "0.0.0.0"),
        port=int(os.getenv("APP_PORT", "2617")),
        server_header=False,
        # 访问日志会记下完整的签名链接，能看容器日志的人就能拿去播放
        access_log=False,
        # 正在播放的连接不应拖住容器停止
        timeout_graceful_shutdown=8,
    )


if __name__ == "__main__":
    main()
