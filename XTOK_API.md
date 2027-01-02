# Xtok 联动接口（api_level 2）

NAS 服务端、Android 端 Xtok、鸿蒙端 ArkXtok 共用的接口约定。三端实现以本文件为准；要改字段，先改这里。

- Base URL：`http://<NAS 局域网 IP>:2617`，所有路径以 `/api/xtok` 开头。
- 除标注「公开」或「签名链接」的接口外，都需要 `Authorization: Bearer <token>`。
- 出错时返回对应的 HTTP 状态码和 `{"detail": "给用户看的中文说明"}`。
- 时间一律是 Unix 秒（整数），时长是秒，大小是字节。没有值的字段返回 `null`，不省略。
- 只有标注 202 的接口返回 202，其余成功都是 200。没有其他内容的操作返回 `{"ok": true}`。
- 客户端忽略不认识的字段；服务端缺少某个 `features` 时，客户端隐藏对应入口，不报错。

## 兼容旧客户端

旧版 Xtok 只检查 `version == 1` 且 `sources` 含 `pektino`，并只认识任务的 `id/title/status/error/playable`。因此 `version` 固定为 `1`，能力升级看 `api_level` 和 `features`；旧请求体（只有 `request_id/video_id/title/url`）继续有效，缺省 `source` 视为 `pektino`。

## 1. 连接与配对

目标：用户只输入一个局域网 IP（或扫码），其余自动完成。

### `GET /hello`（公开）

```json
{"service": "xtok-nas", "version": 1, "api_level": 2, "name": "家里的 NAS", "enabled": true, "pairing": true}
```

`pairing` 表示当前是否有未过期的配对码。此接口不返回路径、版本细节或任何配置。

### `POST /pair`（公开，限流）

请求 `{"code": "123456", "device": "Pixel 9", "platform": "android"}`，`platform` 取 `android` / `harmony`。

成功返回 `{"token": "xt_…", "device_id": "…", "name": "家里的 NAS"}`。token 只返回这一次，服务端只存哈希。

| 状态码 | 含义 |
|---|---|
| 403 | 配对码错误 |
| 410 | 没有有效的配对码，或已过期 |
| 429 | 尝试次数过多，配对码已作废；或该手机 5 分钟内失败超过 10 次 |

配对码是 6 位数字，由网页后台生成，5 分钟有效，用一次即失效，累计输错 5 次作废。

### 扫码链接

网页后台把链接显示成二维码：`xtok://pair?h=192.168.1.10&p=2617&c=123456&tls=0`

两个 App 都注册 `xtok` scheme。打开链接后必须先显示目标地址，等用户确认才配对；地址必须是局域网 IP，`tls=1` 时才允许域名。

### token 的三种来源

设备 token（配对得到，可在网页单独吊销）、环境变量 `XTOK_API_TOKEN`（至少 24 位 ASCII，兼容旧部署）。两者同时有效，都用常量时间比较。未设环境变量时接口依然可用，只是必须配对。

## 2. 能力 `GET /capabilities`

```json
{
  "version": 1,
  "api_level": 2,
  "name": "家里的 NAS",
  "sources": ["pektino", "twiidol", "twiclip", "sfmcompile"],
  "features": ["batch", "progress", "cancel", "retry", "delete", "library", "library_delete",
               "exists", "feed", "relay", "sync", "status", "run_now"],
  "max_batch": 100,
  "services": {
    "webdav": {"port": 5005, "tls": false, "base_path": "/video"},
    "smb": {"port": 445, "share": "video", "base_path": ""},
    "openlist": {"port": 5244, "tls": false, "base_path": "/"}
  }
}
```

`services` 由用户在网页后台填一次，没填的为 `null`。App 配对后用它自动生成 WebDAV / SMB / OpenList 连接，主机地址复用同一个 NAS IP。这里只有端口和路径，**永远不下发账号密码**。

## 3. 下载任务

### 视频对象（提交时）

```json
{
  "request_id": "uuid",
  "source": "twiclip",
  "video_id": "1890000000000000000",
  "title": "…",
  "url": "https://…",
  "clip_id": "x-1890000000000000000",
  "thumbnail": "https://…",
  "author": "handle",
  "author_url": "https://x.com/handle",
  "source_url": "https://x.com/…",
  "url_cd": "",
  "duration": 31,
  "posted_at": "2026-12-01T00:00:00Z"
}
```

只有 `request_id`、`video_id`、`url` 必填。`twiclip` 的 `video_id`、`clip_id` 与视频地址里的 `clip_id` 必须对得上，否则返回 400。`video_id` 匹配 `[A-Za-z0-9_-]{1,100}`，`clip_id` 匹配 `[A-Za-z0-9_-]{4,128}`。三端对同一视频必须生成相同的 `video_id`。下表中的「替换」指：逐个把 `[^A-Za-z0-9_-]` 换成一个 `_`，不合并连续的 `_`，不去掉首尾的 `_`，最后截到 100 位。

| 源 | `video_id` | 允许的视频地址（每次重定向都重新校验） |
|---|---|---|
| `pektino` | 接口 `id`（空或 `0` 视为没有）→ 否则 `url_cd` → 否则从视频地址生成。`id` 和 `url_cd` 做替换；地址生成的结果若不符合 `[A-Za-z0-9_-]{1,100}`（例如含空格或中文），改用原始地址字符串 MD5 的前 16 位，避免不同视频得到相同 ID | `video.twimg.com`、`pektino.com`、`www.pektino.com`，路径以 `.mp4` 结尾 |
| `twiidol` | `tweetId`（或数字 `mediaKey`） | `video.twimg.com`，路径以 `.mp4` 结尾 |
| `twiclip` | `x-<数字>[-n]` → `<数字>[_n]`（n=1 省略）；`twixive-` / `cosxive-<数字>` → `<数字>`；其余 → 对 `twiclip_<clip_id>` 做替换 | 首跳 `twiclip.app/media/video/<clip_id>`（不带扩展名），再跳到 `video.twimg.com` 或 Pektino 域名的 `.mp4` |
| `sfmcompile` | 对 `sfmcompile_<slug>` 做替换 | `sfmcompile.club/wp-content/uploads/….mp4` |

服务端旧规则生成过的 ID 仍要能判重，升级后不重复下载已有视频。

全部要求 HTTPS、443 端口、无账号信息、无 fragment。封面只接受上述站点与 `pbs.twimg.com`、`www.twiidol.com`；封面失败不影响视频。

### 任务对象

```json
{
  "id": "1890000000000000000", "title": "…", "source": "twiclip", "author": "handle",
  "status": "running", "error": "", "playable": false,
  "received": 1048576, "total": 20971520, "progress": 0.05, "speed": 2097152,
  "size": null, "created_at": 1767340800, "updated_at": 1767340860,
  "media_key": null, "cover_url": null, "stream_url": null, "origin": "app"
}
```

`origin` 是任务来路：`app` 手机派单、`web` 网页、`schedule` 定时任务。

`status`：`pending` / `running` / `success` / `failed` / `canceled`。排队中或总大小未知时 `total`、`progress` 为 `null`；`speed` 只在下载中有值，单位是字节每秒。成功后 `media_key`、`stream_url` 有值，有封面时 `cover_url` 有值：NAS 已存下封面时指向本地文件，否则（排队、下载中、失败、已取消）经 NAS 中转站点上的封面。已成功的文件后来被移走时，任务变为 `failed`，可以重试；文件放回来后自动恢复为 `success`。

### 接口

| 方法与路径 | 说明 |
|---|---|
| `POST /downloads` | 提交一条，202 返回任务对象。同一视频重复提交返回已有任务；NAS 已有文件时直接返回 `success` |
| `POST /downloads/batch` | `{"items": [视频对象…]}`，最多 100 条。返回 `{"results": [{"video_id", "ok", "task", "error", "code"}]}`，单条失败不影响其他，缺 `request_id`、格式不对的条目也只影响自己。`code` 只在失败时有值：`invalid` / `queue_full` |
| `GET /downloads` | `{"tasks": [...], "counts": {"pending", "running", "success", "failed", "canceled"}}`，进行中在前，最多 200 条 |
| `POST /downloads/{id}/cancel` | 取消排队或进行中的任务，清理临时文件，返回任务对象。返回 200 后，这个视频一定不会再出现在 NAS 上。已经结束、或视频已传完正在保存时不能再取消，返回 409 |
| `POST /downloads/{id}/retry` | 重试失败或已取消的任务，返回任务对象。同样受 300 条上限约束，超出返回 429 |
| `DELETE /downloads/{id}` | 只删除记录，不删除视频文件。进行中的任务返回 409 |
| `GET /downloads/{id}/file` | 播放文件，支持 Range。保留给旧客户端 |

手机和网页的进行中任务合计最多 300 条，超出返回 429；参数不合法返回 400；任务不存在返回 404；NAS 的配置文件损坏、不知道该存到哪里时返回 503，`detail` 可以直接显示。相同 `request_id` 的重复提交只返回已有任务，不会再次触发下载，失败后要重新下载请用 `retry` 或换新的 `request_id`。App 有进行中任务时每 1.5 秒轮询一次，否则停止轮询。

取消收到 409 时，客户端显示 `detail` 并重新拉取列表，不要先把任务标成已取消：它很快会变为 `success`。

下载目录里已有同名文件、但不是同一条视频时，任务以 `failed` 结束并在 `error` 里说明，不覆盖也不修改原文件。

## 4. NAS 媒体库

覆盖所有来路的视频：App 派单、网页手动下载、定时任务、手动放入的文件，包含按日期或作者归档的子目录。

| 方法与路径 | 说明 |
|---|---|
| `GET /library?page=1&page_size=30&q=&sort=added_desc&source=&author=` | `{"items": [...], "page", "has_next", "total"}` |
| `GET /library/{key}` | 单个媒体库对象，带新的签名链接；不存在返回 404。客户端只保存 `media_key`，播放前用它换链接 |
| `DELETE /library/{key}` | 删除这一个视频文件，以及只属于它的封面和元数据；同名不同扩展名的视频共用的封面和元数据会保留。NAS 上没有同一条视频的其他文件时，在历史中标记为已删除 |
| `POST /exists` | `{"ids": [...]}`（最多 200）→ `{"existing": {"<video_id>": "<media_key>"}}` |

`sort`：`added_desc` / `added_asc` / `name_asc` / `size_desc` / `duration_desc` / `random`。`random` 每次取第 1 页时重新洗牌，往后翻页保持同一顺序。`page_size` 最大 100。`q` 按标题、作者、编号和文件名匹配，空格分隔的多个词需同时满足。

文件名不是合法 `video_id` 的手动放入文件，`id` 为 `file_<key>`。

```json
{
  "key": "24 位十六进制", "id": "1890000000000000000", "title": "…", "author": "handle",
  "source": "twiidol", "source_url": "https://x.com/…", "duration": 31, "size": 20971520,
  "added_at": 1767340800, "cover_url": "/api/xtok/media/cover/…", "stream_url": "/api/xtok/media/file/…"
}
```

`key` 是不透明标识，不含路径。服务端只通过扫描索引反查，绝不把它当路径拼接。

### 签名链接

`cover_url`、`stream_url`、`relay_url`、`relay_thumbnail` 都是相对路径，自带 `exp`、`d`（设备）和 `sig`（HMAC-SHA256），**不需要** Authorization 头，方便图片和播放器组件直接使用。有效期 6 到 7 小时，同一小时内重复请求得到完全相同的链接，可以直接当缓存键；吊销设备后立即失效；过期返回 403，客户端重新请求列表即可。token 本身绝不出现在 URL 中。

`cover_url` 可以追加 `&size=thumb` 取长边 480 像素的 WebP 缩略图，适合列表；经中转的封面会忽略这个参数，返回原图。

## 5. 由 NAS 代取的发现页

ArkXtok 配对后即可得到全部数据源；Xtok 在手机没有代理时也可以改用它。

- `GET /sources` → `{"default": "pektino", "sources": [{"id", "label", "note", "ranges": [{"id", "label", "group", "sortable", "schedulable"}], "sorts": [{"id", "label"}], "categories": [{"id", "label"}]}]}`，只列出后台已启用的源。`group` 取 `rank` / `discover`；`sortable` 表示该榜单能否排序；`schedulable` 表示能否用于定时任务（随机榜为 `false`）。网页的 `GET /api/sources` 使用同样的结构。
- `GET /feed?source=&range=&sort=&category=&page=1&per_page=30&seed=&refresh=` → `{"items": [...], "page", "has_next"}`
  - `twiclip`、`sfmcompile` 每页条数由站点决定，`per_page` 不生效。
  - `twiidol`、`twiclip`、`sfmcompile` 的非随机榜单在 NAS 上缓存 15 分钟，下拉刷新时传 `refresh=true` 跳过缓存。随机榜翻页时保持同一个 `seed`，重新随机时换一个。
  - 站点限流或连不上时返回 502，`detail` 可以直接显示；不要自动重试，同一站点触发限制后 NAS 会暂停请求 15 分钟，四个源都是如此。

```json
{
  "id": "…", "source": "twiidol", "clip_id": null, "title": "…", "url": "https://…", "thumbnail": "https://…",
  "author": "handle", "author_url": "https://x.com/handle", "source_url": "https://x.com/…", "url_cd": "",
  "duration": null, "play_count": null, "favorite_count": null, "likes_estimated": false,
  "comment_count": null, "posted_at": "",
  "relay_url": "/api/xtok/relay?…", "relay_thumbnail": "/api/xtok/relay?…", "media_key": null
}
```

榜单与排序的 ID（沿用服务端已保存配置中的命名，Xtok 在客户端做映射）：

| 源 | `range` | `sort` |
|---|---|---|
| `pektino` | `daily` `weekly` `monthly` `all` `treasure` `trending` `random` | `default` `pv` `favorite` `newest` `duration_desc` `duration_asc` |
| `twiidol` | `daily` `weekly` `monthly` `yearly` `weekly_likes` `monthly_likes` `yearly_likes` `newest` `random`；旧值 `all` 等同 `yearly` | 无 |
| `twiclip` | `trending`（热门，即站点的 heat）`daily` `weekly` `monthly` `newest` `all`；`trending` 与 `newest` 不可排序 | `default` `favorite` `pv` `duration_desc` `newest` |
| `sfmcompile` | `newest` | 无 |

客户端先读 `/sources`，只使用其中列出的 ID。

`media_key` 非空表示 NAS 已有该视频，客户端显示「NAS 已有」并优先播放 NAS 文件。地址不在允许范围内时 `relay_url` / `relay_thumbnail` 为 `null`。

`POST /source-links` `{"source", "url_cd", "clip_id"}` → `{"source_url", "author", "author_url"}`，懒查询原帖。

### 页面解析的长度上限

自己解析源站页面的客户端与服务端用同一套规则。没有长度上限的写法遇到异常页面时，耗时随长度的平方增长，会卡住界面。

`sfmcompile` 先按 `<article` 切分，每段截到 `</article>`，再用下面的正则（忽略大小写）：

```text
视频  https?://sfmcompile\.club/wp-content/uploads/[^\s"'<>]{1,1000}\.mp4
封面  poster=["'](https?://[^"']{1,1000})["']
标题  <a[^<>]{1,500}href=["'](https://sfmcompile\.club/([a-z0-9-]{1,200})/)["'][^<>]{0,500}>([^<]{2,200})</a>
```

`pektino` 从网页里取 JSON 数组（`initialItems` 等键和 `self.__next_f.push(`）时，单个数组最多扫描 400 000 字符，每一轮查找的总扫描量最多为 `2 × 文本长度 + 500 000` 字符，用完就停止并返回已找到的结果。响应体上限：`pektino` 8 MB，`sfmcompile` 2 MB。

### 中转 `GET /relay`（签名链接）

NAS 使用自己配置的代理拉流并透传 Range，手机不必开代理。只允许第 3 节列出的视频与封面地址（含 `twiclip.app/media/cover/`），每次重定向都重新校验。App 自己抓到的地址先换签名：`POST /relay/sign` `{"urls": [...]}`（最多 60）→ `{"urls": {"<原地址>": "<relay 路径>"}}`，不在允许列表的地址不出现在结果里。

## 6. 跨设备同步 `POST /sync`

App 内默认关闭，由用户开启；无痕模式下不产生也不上传任何记录。

请求：

```json
{"cursor": 0, "changes": [{"kind": "like", "key": "1890000000000000000", "updated_at": 1767340800, "deleted": false, "data": {}}]}
```

返回 `{"cursor": 42, "changes": [...], "has_more": false, "rejected": []}`，包含其他设备在 `cursor` 之后的变更。单次提交和返回都最多 500 条（包含下面说的纠正记录）；`has_more` 为真时用新的 `cursor` 继续拉取。

- 冲突时 `updated_at` 较新的生效；超前服务器时间 5 分钟以上的按服务器时间处理。
- 提交的变更比服务端旧时不生效，`changes` 会带回服务端版本，客户端以它为准。所以 `changes` 里可能有 `cursor` 之前的记录。
- 格式不对的单条被跳过并列在 `rejected`（`{"kind", "key", "error"}`，取不到的字段为空串），其余照常生效；客户端不要重发它们。
- 服务端数据被重置过时会从头返回全部记录，客户端按 `updated_at` 合并即可。

| `kind` | `key` | `data` |
|---|---|---|
| `like` | `video_id` | 视频快照：第 3 节字段去掉 `request_id` |
| `progress` | `video_id` | 视频快照，加 `position_ms`、`duration_ms`、`finished` |
| `later` | `video_id` | 视频快照。稍后再看；网页后台可以把视频「发到手机」，就是写入这一类。来自 NAS 本地文件的条目带 `media_key`，此时 `url` 可能为空、`source` 可能为 `null`，播放前用 `GET /library/{media_key}` 换链接 |
| `author` | 小写 handle | `{"handle", "relation": "follow" / "block"}` |

每条 `data` 不超过 8 KB，未知 `kind` 忽略。快照只保留第 3 节列出的字段、`media_key` 和进度字段，其他字段会被丢弃；不在允许范围内的视频与封面地址会被清空。`author` 就是网页后台的关注、屏蔽名单，定时下载读的也是这一份，屏蔽的作者不再被下载。

## 7. 状态

- `GET /status` → `{"scheduler": {"enabled", "running", "last_run_time", "last_result", "next_run_time", "progress": {"total", "done"}}, "disk": {"free", "total"}, "queue": {"pending", "running", "failed"}, "library": {"count", "size"}}`
- `POST /run-now` → 立即执行一次定时下载，已在运行或配置文件损坏时返回 409。

## 8. 网页后台接口（前端与服务端之间）

沿用现有后台风格：`{"ok": true, …}` 或 `{"ok": false, "error": "…"}`。

| 方法与路径 | 说明 |
|---|---|
| `GET /api/admin/session` | `{"password_set", "authenticated"}` |
| `POST /api/admin/login` / `logout` | `{"password"}`；成功写入 HttpOnly、SameSite=Strict 会话 Cookie，30 天有效；密码错误返回 401 和 `code: wrong_password`，5 分钟内错 5 次限流 |
| `POST /api/admin/password` | `{"current", "new"}`；`new` 为空表示取消密码，长度 6–128 位。当前密码错误返回 403 和 `code: wrong_password`。修改后其他会话全部失效 |
| `GET /api/admin/xtok` | `{"name", "env_token": bool, "services", "concurrency", "pairing": null 或 {"code", "expires_at", "uri"}, "devices": [{"id", "name", "platform", "created_at", "last_seen"}]}` |
| `POST /api/admin/xtok` | 保存 `name`、`services`、`concurrency`（1–3），只改请求里出现的字段；返回结构同 GET |
| `POST /api/admin/xtok/pairing` / `DELETE` | 生成或作废配对码。POST 返回 `{"ok", "pairing": {"code", "expires_at", "uri"}}`；推断不出局域网 IP 时 `uri` 为 `null`，由前端按浏览器地址拼接 |
| `DELETE /api/admin/xtok/devices/{id}` | 吊销设备 |
| `GET /api/xtok-tasks` | `{"ok", "enabled", "running", "tasks", "counts"}`。字段同第 3 节任务对象，`cover_url` / `stream_url` 是登录态可直接访问的同源地址，未下载完的任务 `cover_url` 走封面代理 |
| `POST /api/admin/xtok/tasks/{id}/cancel`、`/retry`，`DELETE /api/admin/xtok/tasks/{id}` | 同第 3 节 |
| `POST /api/admin/xtok/tasks/clear` | 清除已结束的任务记录，可选 `{"status": "success"}` 只清一类；返回 `{"ok", "removed"}` |
| `POST /api/admin/queue` | `{"items": [视频对象…], "force": false}`，可省略 `request_id`；返回结构同 `/downloads/batch`。默认跳过历史中已删除、已下载、已忽略的视频和已屏蔽的作者，此时 `ok` 为 `false`，`code` 为 `deleted` / `downloaded` / `ignored` / `blocked`；`force` 为真时不跳过。网页的单条与批量下载都走这个持久队列，立即返回 |
| `POST /api/poster/delete` | `{"folder", "videos": ["two.mp4"]}`，`videos` 传列表项的 `video` 字段。只删除指定的文件和只属于它的封面、元数据；返回 `{"ok", "deleted": [...], "kept": [...]}`，`kept` 是与同名视频共用而保留的文件。有文件不存在时返回 404，一个都不删 |
| `GET` / `POST /api/admin/later`，`DELETE /api/admin/later/{video_id}` | 「发到手机」列表。POST 接受 `{"item": 视频对象}` 或 `{"media_key": "…"}`；GET 返回 `{"ok", "items"}`，每项加 `updated_at` |
| `GET` / `POST /api/admin/likes`，`DELETE /api/admin/likes/{video_id}` | 网页点赞，写入第 6 节的 `like`。GET 返回 `{"ok", "ids"}`，POST 同上 |
| `GET /api/waterfall/proxy-image?url=` | 封面代理，白名单与逐跳校验同中转接口，只放行图片类型 |

`/api/poster` 的每一项带 `media_key`、`video_id`、`source`。同名不同扩展名的视频各占一项，用 `folder` 加 `video` 作唯一标识。`/status` 不返回密钥明文，只给 `open_api_key_set`，旧的短 key 另有 `open_api_key_weak: true`，界面据此提示更换；代理地址里的账号和密码显示为 `******@`，原样提交回来时服务端会还原，改了地址却仍带星号时返回 400。`/save` 中缺省 `open_api_key` 表示不改，空字符串表示关闭，新设的 key 至少 16 位。未登录统一返回 401 和 `{"ok": false, "error": "请先登录", "code": "auth_required"}`；登录限流返回 429，带 `retry_after` 秒数。

其他错误码：

| 状态码与 `code` | 含义 | 前端处理 |
|---|---|---|
| 403 `host_not_allowed` | 没设后台密码，又通过不认识的域名访问。允许 IP、`localhost`、不带点的主机名、`.local` / `.lan` / `.home.arpa`，以及 `TRUSTED_ORIGINS` 里的主机 | 显示 `error`，不要跳登录页 |
| 409 `config_broken` | 配置文件有问题（`/status` 的 `config_error` 非空）。此时定时下载暂停，`/save-quick`、`/run-now`、`/api/waterfall/settings` 被拒绝 | 提示用户检查并用 `/save` 提交完整设置，服务端先备份原文件再写入 |
| 503 | 配置文件损坏，暂时不能提交或重试下载 | 显示 `error` |
| 429 `queue_full` | 进行中的任务已满 300 条 | 显示 `error` |

写请求会拒绝来自其他网站的调用：比对 `Sec-Fetch-Site`，没有时比对 `Origin` 与 `Host`。前端统一带上 `X-Requested-With: XMLHttpRequest` 即可通过；反向代理改写了 `Host` 又用别的前端时，把来源加进环境变量 `TRUSTED_ORIGINS`。

未设置后台密码时保持现状（局域网内直接可用），界面提醒设置。设置后，除 `/health`、静态资源、登录接口、`/api/xtok/*` 与自带 key 的 `/api/open/download` 外，全部要求登录。

## 部署

- `/data/xtok-state` 必须是持久卷，只运行一个服务实例；任务、设备、后台密码、同步数据和下载历史都存在其中。
- HTTP 只在可信局域网使用。需要外网访问时用 VPN 或受信任的 HTTPS，不要直接暴露端口。
