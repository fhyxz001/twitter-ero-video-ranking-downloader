# Twitter Ero Video Ranking Downloader

从四个数据源的榜单浏览和自动下载视频，提供网页后台，并与手机端 Xtok（Android）、ArkXtok（鸿蒙）联动：手机负责找和看，NAS 负责下载和保存。

[![Docker Pulls](https://img.shields.io/docker/pulls/hexbkyoma/twitter-ero-video-ranking-downloader)](https://hub.docker.com/r/hexbkyoma/twitter-ero-video-ranking-downloader)

## 功能

- **四个数据源** — Pektino、TwiIdol、TwiClip、SFMCompile，榜单、排序与 Xtok 一致，可单独开关
- **定时下载** — 按多条规则定时下载各源榜单，自动跳过已下载、已删除的视频和已屏蔽的作者
- **远程视频** — 在线浏览榜单，单条或批量下载；直连不通时自动经 NAS 的代理播放
- **下载队列** — 手机派单、网页下载和定时任务共用一个持久队列，有进度和速度，可取消、重试，重启后自动恢复
- **手机联动** — 网页生成二维码，App 扫码即连；在手机上推送下载、浏览和播放 NAS 媒体库、同步喜欢与播放进度
- **本地视频** — 浏览本地视频，媒体根目录可独立配置；支持 `.strm` 引用条目播放、预览播放、替换封面、批量删除、服务端分页与排序
- **网页后台** — 所有操作通过浏览器完成，端口 `2617`，可设置登录密码

## 配置

配置文件为程序同目录下的 `config.json`，首次运行自动生成：

| 字段 | 说明 | 默认值 |
|---|---|---|
| `download_root` | 视频下载根目录，绝对路径 | `/data/downloads` |
| `poster_root` | 本地视频媒体根目录（设置页"本地视频"中配置），留空回退 `download_root` | 空 |
| `proxy` | HTTP 代理地址，格式 `http://IP:端口`，空则直连 | 空 |
| `auto_download_enabled` | 是否开启定时自动下载 | `true` |
| `schedule_cron` | 定时执行 cron 表达式（5 位） | `0 3 * * *` |
| `max_daily_downloads` | 每次执行最大下载数量 | `10` |
| `default_source` | 默认数据源：`pektino` / `twiidol` / `twiclip` / `sfmcompile` | `pektino` |
| `enabled_sources` | 启用的数据源 | 全部 |
| `ranking_range` | 定时下载默认数据源的哪个榜单，取值见 [XTOK_API.md](XTOK_API.md) 第 5 节（随机榜除外） | `daily` |
| `extra_rules` | 附加的定时下载规则，最多 10 条：`{"source", "range", "max_downloads", "enabled"}` | 空 |
| `archive_mode` | 归档方式：`flat` 平铺 / `date` 按日期 / `author` 按作者分目录 | `flat` |
| `min_duration_seconds` | 定时下载跳过短于该秒数的视频，`0` 不限制 | `0` |
| `waterfall_per_page` | 远程视频每页展示数量，可选 `10/20/30/50/100` | `30` |
| `open_api_key` | 对外开放下载接口的 key，新设置的至少 16 位，留空则该接口关闭（可在设置页一键生成） | 空 |
| `open_download_dirs` | 开放下载接口额外允许写入的目录（绝对路径列表） | 空 |
| `open_download_allow_lan` | 开放下载接口是否允许下载内网地址 | `false` |

> 配置采用白名单制：仅保留上述键，历史版本遗留的其他键会在下次保存时自动清除。
> 配置文件损坏时不会被覆盖：原文件备份为 `config.json.broken-<时间>`（与任务数据库在同一目录），下载和定时任务暂停。修好文件后一分钟内自动恢复，也可以在设置页重新保存全部设置。

可选环境变量：

| 变量 | 说明 |
|---|---|
| `XTOK_TASK_DB` | 任务与设备数据库的位置，下载历史 `history.db` 存在同一目录。Docker 部署必须指向持久卷 |
| `XTOK_API_TOKEN` | 旧版 Xtok 使用的固定密钥，至少 24 位 ASCII。新版 App 扫码配对即可，不用设置 |
| `PUID` / `PGID` | 以指定用户运行容器内的程序，默认 root |
| `TRUSTED_ORIGINS` | 网页的来源地址，如 `https://nas.example.com`，多个用逗号分隔。两种情况需要：没设后台密码又用自定义域名访问；反向代理改写了 `Host` |
| `FORWARDED_ALLOW_IPS` | 反向代理的 IP。设置后才能从 `X-Forwarded-For` 认出每台设备，否则经代理访问的设备共用登录限流，一台输错 5 次会让所有人等 5 分钟 |
| `APP_HOST` / `APP_PORT` | 监听地址和端口，默认 `0.0.0.0:2617` |

## 部署

### Docker（推荐，支持 amd64 / arm64）

```bash
docker pull hexbkyoma/twitter-ero-video-ranking-downloader:latest
docker compose up -d
```

`docker-compose.yml` 默认映射：

| 容器路径 | 主机路径 | 说明 |
|---|---|---|
| `/app/config.json` | `./config.json` | 配置文件持久化 |
| `/data/downloads` | `/vol1/1000/AdultMedia/tw` | 视频下载目录，按自己的 NAS 修改 |
| `/data/xtok-state` | 命名卷 `xtok-state` | 任务、设备、后台密码、同步数据和下载历史 |

> `config.json` 中的 `download_root` 应设置为**容器内**路径 `/data/downloads`，而非主机路径。
> 如需把本地视频指向独立媒体库，为 `poster_root` 额外挂载一个容器路径（如 `/data/media`）并在设置页填写该容器内路径。

管理命令：

```bash
docker compose up -d                          # 启动
docker compose down                           # 停止
docker compose logs -f                        # 查看日志
```

### 首次迁移（从没有「手机连接」的旧版升级）

**旧版把下载历史存在容器内部，重建容器就会丢失，所以第一次升级必须先迁移，再重建容器。** 历史里有「删除过」「已忽略」的记录和作者关注、屏蔽名单。

用 Git 部署的，在部署目录执行：

```bash
git fetch && git checkout '@{upstream}' -- update.sh && bash update.sh
```

前半段先换上新版脚本，不能省：旧版的 `update.sh` 不会迁移，直接就重建容器。

脚本会先停下旧容器、把历史搬进持久卷并核对条数，再重建容器。任何一步失败都会停止更新并重新启动旧容器，旧数据不受影响，处理完提示的问题后重新执行即可。

没有用 Git 的，先把 `docker-compose.yml` 换成新版，再逐条执行。**任何一条报错都不要继续，用 `docker start twitter-ero-video-ranking-downloader` 可以恢复旧版。**

```bash
docker compose pull
docker stop twitter-ero-video-ranking-downloader
mkdir -p legacy && docker cp twitter-ero-video-ranking-downloader:/app/history.db legacy/
docker compose run --rm --no-deps -v "$PWD/legacy:/legacy:ro" twitter-ero-video-ranking-downloader python -m app.migrate_history /legacy/history.db
docker compose up -d
```

首次升级后还有两处变化：

- **用自定义域名打开网页后台、又没设密码的，会提示不接受这个域名。** 改用 NAS 的 IP 打开并设置后台密码，或者把域名加进 `TRUSTED_ORIGINS`。IP、`localhost`、`.local`、`.lan` 和不带点的主机名不受影响。
- 开放下载接口默认只能写入允许的目录，不覆盖文件，也不访问内网，详见 [OPEN_DOWNLOAD_API.md](OPEN_DOWNLOAD_API.md)。

### 日常更新

迁移过一次之后，所有数据都在持久卷里，数据库会自动升级，直接更新即可：

```bash
docker compose pull && docker compose up -d   # 更新镜像
bash update.sh                                # 或者：同步部署文件 + 更新镜像
```

### 安全建议

- 在网页后台设置登录密码。默认不设密码，同一局域网内的任何人都能修改设置和删除文件。忘记密码时执行 `docker exec twitter-ero-video-ranking-downloader python main.py --reset-password`。
- 不要把 `2617` 端口直接暴露到公网。需要外网访问时用 VPN，或放在带 HTTPS 的反向代理后面。反向代理请保留原始 `Host` 请求头，并设置 `FORWARDED_ALLOW_IPS`。
- 不想以 root 运行时设置 `PUID` / `PGID`，并确认该用户对下载目录有写权限。

### 手机联动

1. 用手机能访问的局域网地址打开网页后台，在「手机连接」里生成配对码。
2. 用 Xtok 或 ArkXtok 扫码，或者输入 NAS 的 IP 和 6 位配对码。
3. 还想在 App 里浏览 WebDAV、SMB、OpenList 时，在同一页填一次端口和路径，App 会自动读取并复用同一个 IP。账号密码仍在手机上输入，不经过这里。

接口约定见 [XTOK_API.md](XTOK_API.md)。

### 源码运行（Windows / Linux）

```bash
git clone https://github.com/你的用户名/twitter-ero-video-ranking-downloader.git
cd twitter-ero-video-ranking-downloader

python -m venv venv && source venv/bin/activate   # Windows: venv\Scripts\activate
pip install -r requirements.txt

python main.py
```

访问 `http://localhost:2617`。长期运行可用 systemd 等托管 `main.py`。

测试与联调（只用本地假站点，不访问外网）：

```bash
python -m unittest discover -s tests         # 全部测试
python tests/devserver.py --port 2618        # 带示例数据的调试服务
```

### 群晖 NAS / 离线部署

- **群晖 DSM**：容器管理器 → 注册表搜索镜像名下载 `latest`（或从文件导入离线镜像），端口映射 `2617:2617`，配置文件映射到 `/app/config.json`，环境变量 `TZ=Asia/Shanghai`。CPU 架构在控制面板 → 信息中心查看（Intel 系列选 amd64，Realtek/ARM 系列选 arm64）
- **完全离线**：GitHub Actions（Export Docker Image）按架构构建后，从该次运行的 Artifacts 下载离线包，`gunzip` 后 `docker load` 导入

## 常见问题

### Q: 如何把本地视频指向自己的媒体库？

**任务页 → 设置 → 本地视频 → 媒体根目录** 填写目录路径，保存后立即扫描；留空则使用视频下载根目录。该目录下的一级子文件夹会作为可筛选的分类。

### Q: `.strm` 文件是什么？如何播放？

`.strm` 是媒体库常用的"引用型"文本文件，内容只有一行——真实媒体的位置。本地视频会把 `.strm` 当作视频条目收录，播放时读取其内容：

- 内容为 `http(s)` 链接 → 服务端 302 重定向，浏览器播放器直接拉流
- 内容为本地文件路径（支持相对路径与 UNC 路径如 `\\NAS\share\a.mp4`）→ 服务端读取该文件供流，相对路径按 `.strm` 所在目录展开。只能指向视频文件，其他类型一律拒绝
- 同名图片文件（如 `Movie.jpg`）会作为其封面

> `.strm` 指向的远程链接需可直接访问（302/直链），HLS（m3u8）直链在部分浏览器上无法原生播放；Docker 部署时 strm 内的本地路径指的应是**容器内**可见的路径。

### Q: 容器启动报 `IsADirectoryError: '/app/config.json.tmp' -> '/app/config.json'`？

部署目录里没有 `config.json` 文件就直接 `docker compose up` 时，Docker 会先在宿主机创建一个同名**目录**挂载进容器，旧版本会因此崩溃循环。新版本已内置自愈：自动把配置写到该目录内的 `config.json`，拉取最新镜像重启即可。建议首次部署先创建好 `config.json` 文件。

## 技术栈

- **后端**：Python 3.11 + FastAPI + APScheduler
- **前端**：Vue 3 + Element Plus + Vite
- **容器**：Docker（多架构 amd64 + arm64）

## License

MIT
