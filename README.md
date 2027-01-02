# TG搬运工（TgPorter）后端

把个人 Telegram 账号的媒体自动保存/备份到自己 NAS 的飞牛原生应用后端。
Go 单二进制，MTProto 用 [gotd/td](https://github.com/gotd/td) v0.120.0
（与 Go 1.23.4 兼容的版本），状态存 SQLite（`modernc.org/sqlite`，纯 Go 免 CGO）。

> 完整应用：Go 后端 + 嵌入式前端（`internal/web/index.html`）+ fnOS 打包
> （`packaging/fnos/`）。生产环境只走飞牛统一网关 Unix socket
> （`-socket` 参数），仅飞牛管理员可进入（校验 `X-Trim-Isadmin`），
> 无独立 TCP 端口、无应用密码；`-addr` 仅供本地开发调试（无管理员门禁，
> 启动日志会明示警告，切勿对外暴露）。

## 安装（飞牛 fnOS）

1. 在飞牛应用中心安装「TG搬运工」（或手动安装签名 FPK：
   `dist/TgPorter-0.1.34-x86-signed.fpk` / `-arm-signed.fpk`，
   构建方法见 `packaging/fnos/build.sh`）。
2. 在应用设置里**授权下载保存目录**（及迁移旧目录，如需），授权后
   **重启应用**使授权生效（`TRIM_DATA_ACCESSIBLE_PATHS` 启动时注入）。
3. 点桌面「TG搬运工」图标打开（仅管理员可见），按首次配置向导完成：
   ① my.telegram.org 申请 API_ID/API_HASH ② @BotFather 创建 Bot 拿
   Token ③ 手机号+验证码登录、选保存目录（代理可选填并测连通）。
   已有旧 tg-saver 容器时，可在向导顶部一键迁移（先停旧容器）。
4. 去「来源频道」添加频道、群组或「我的收藏」，也可以把消息转发给你的 Bot。

卸载时可选择保留数据（默认）或删除全部应用数据；已下载到授权目录的
媒体文件不会被卸载删除。

## 架构

```
cmd/tgporter/main.go        入口：-data 数据目录、-socket 网关 socket、-addr 开发 TCP
internal/app                装配：store/engine/manager/notify/api
internal/store              SQLite：配置/来源/任务/去重/通知中心/通知渠道/日志
                            密钥 AES-GCM 加密（secret.key 0600），掩码返回
internal/engine             下载队列：并发 1-32 运行时可调、.part 断点续传、
                            暂停/继续/取消/优先/重试、进度/速度/ETA、去重、
                            大小上限、类型过滤、分组目录、文件名模板、SSE 事件
internal/tgclient           gotd 双客户端：
                            - Bot 客户端：token 登录、收转发/指令、白名单校验
                            - 用户客户端：手机号+验证码(+2FA)登录、监听来源
                              频道/群/我的收藏新消息建任务、启动历史回扫(RESUME_SCAN_LIMIT)
                            - 分片取数 upload.getFile、FILE_REFERENCE_EXPIRED
                              自动刷新、FLOOD_WAIT 退避、代理 dialer
internal/notify             通知中心 + 外部渠道：企业微信/钉钉/飞书/Webhook/
                            邮件SMTP/Bark/Server酱/PushPlus/ntfy/TG Bot
                            （逐渠道开关、测试、按事件 completed/failed/session_invalid）
internal/proxyx             http CONNECT / socks5 代理 dialer + 连通测试
internal/naming             文件名模板、重名短哈希、来源/类型分组目录
internal/migrate            tg-saver 迁移：Telethon session/.env/downloaded.json 导入
internal/api                JSON HTTP API + SSE + 媒体库文件服务（路径穿越防护）
                            compat.go 为前端兼容层：camelCase 别名/部分更新合并/
                            网关前缀与 <base> 注入（/app/tgporter 无尾斜杠可达）
internal/web                嵌入式前端单页（相对路径 api/... 调用）
```

### 下载与续传

- 任务按分片（默认 512 KiB，可配 64–1024 KiB）调用
  `upload.getFile`（`CDNSupported=false`），按偏移顺序写入
  `<目标>.part`；已下字节持久化在 SQLite。重启/暂停后从 `.part` 实际
  大小与持久化计数的较小值、向下对齐分片边界续传（撕裂的尾片重拉）。
- 同时下载数 1–32（默认 16），设置保存后运行时立即生效（调度器重评估，
  不中断进行中的任务；调小后等自然回落）。
- 每个账号的每个文件 DC 最多同时取 4 片。已知大小的文件在首片成功后，
  单任务最多同时取 4 片，两个活跃任务各取至多 2 片，三个及以上任务停止
  新增预读。分片按偏移顺序写入，遇到预读错误或短片时从缺口重新获取。
- 短暂断线先在同一池重试。连续异常时只替换发生错误的那一代连接池，
  待旧池的在途请求结束后再关闭。跨 DC 使用真实分片请求检查授权。
- 已登录账号断线后会使用保存的会话自动重连。代理隧道建立后若 12 秒内
  未收到首字节，会关闭该连接。可在「总览」单独点「重连用户账号」或
  「重连Bot」。旧连接未退出时不会重复启动。会话失效仍需重新登录。
- Telegram 报引用失效时按原消息刷新。Bot 转发优先查 Bot 私聊的副本，
  再尝试用户可访问的原频道消息。刷新后用获取引用的账号在原偏移继续。
  原消息删除、文件被替换或账号失去访问权时仍可能无法恢复。
- 下载遇到 `FLOOD_WAIT` 或 `FLOOD_PREMIUM_WAIT` 时暂停新请求，在途分片可继续落盘。
  账号重连保留等待时间。连接和限流不消耗文件重试次数，完整分片推进后重新
  计算连续失败次数。首次启动会自动为 SQLite 任务表增加 `retry_at` 列。
- 单任务进度百分比/速度（EWMA）/剩余时间经 `GET /api/tasks` 与 SSE 推送。
- 文件名模板默认 `{原名}`，变量 `{来源} {日期} {消息ID} {原名} {类型}
  {大小}`（英文别名 `{source} {date} {message_id} {name} {type} {size}`
  亦可）；重名自动加短哈希后缀；已有文件不改名。
- 目录按来源→类型两级分组（均可关），来源可单独设保存子目录/类型过滤/
  大小上限。去重唯一键 `(chat_id, message_id, file_key)`，chat_id 用
  Telethon 标记 ID（频道 `-100<id>`、群 `-<id>`、用户 `<id>`），与旧
  `downloaded.json` 兼容；无文件键的旧记录以 `file_key='*'` 导入，
  匹配该消息任意文件。

### 监听「我的收藏」

从 0.1.34 起，登录 Telegram 用户账号后，打开「来源频道」→「＋ 我的收藏」，
确认账号、保存目录和下载类型，点「添加并监听」。默认只接收新消息。
手机或电脑上直接发到收藏、从频道或群组转发到收藏的媒体，都按「我的收藏」
归档。此功能默认关闭，「同步我的频道」和自动添加来源都不会开启它。

- 要下载以前的收藏，点来源行的「回扫」，可选最近 100 条、500 条或全部历史。
  启动时补扫沿用全局回扫条数，默认 0。类型、大小限制和去重规则同其他来源。
- 收藏绑定到添加时的用户账号。切换账号后，原账号的收藏会暂停，新账号需要
  单独添加。多个账号如需分目录保存，请分别指定子目录。
- 仅登录 Bot 无法访问个人收藏。开启此功能不会监听其他私聊，也不会将转发
  消息的原频道添加为监听来源。停用或移除来源不会删除已下载的文件。

### 频道设置和下载记录

- 在「来源频道」的「操作」中点「设置」，可修改保存子目录、类型、大小上限
  和讨论群监听。子目录应位于默认保存目录下，留空沿用默认规则。
- 在「下载任务」的「已完成」「失败」或「全部历史」里，可搜索文件名或来源，
  单条删除或勾选多条后点「批量删除记录」。每页 100 条，「全选本页」只选
  本页可见记录，切换分页、标签或搜索条件会清空选择。
- 删除前会确认数量。仅删除已完成、失败、已取消或已跳过的记录，跳过
  排队、下载中、暂停以及仍在收尾的任务。媒体、`.part` 临时文件和去重
  信息均保留。删除无法撤销，原记录的重试入口随之消失，统计按剩余记录计算。

### 排查下载速度

同一账号、同一代理、同一文件 DC 下可依次对比 1、4、16 个任务的总速度和
单任务速度。每组先预热再观察一分钟，遇到限流先等倒计时结束。16 个任务
集中在同一个池时会轮流占用 4 个请求位置。

管理员可在总览的 `GET /api/overview` 响应里查看
`userAccount.downloadHealth.pools`。按账号和 DC 分组，`home` 代表主 DC。
`active` 和 `limit` 是当前在途数和上限。其余字段是本代连接池内的累计值，
池重建时会重新计数。对同一池间隔一分钟取两次样本，比较增量。

- `queue_ms / requests` 表示平均建池和排队时间。等候时间随并发增长且总速度
  基本不变时，可以降低同时下载数。
- `fetch_ms / requests` 表示平均取片耗时，包含 gotd 内部连接和网络往返。
  单任务也很慢时，结合 `errors`、分片大小和代理线路排查。
- `bytes` 统计分片返回的字节，包含预读。以任务已写入的进度判断断点位置。
  分享诊断信息时只提供池统计和脱敏错误，避免分享完整接口响应或会话。

### 安全存储

- Bot Token / API_HASH / 代理密码 / 通知渠道密钥：AES-GCM 加密存 SQLite，
  密钥文件 `secret.key` 0600；API 只返回掩码，保存时掩码值视为未修改。
- gotd session 文件 `user.gotd.session` / `bot.gotd.session` 0600。
- 日志分级 `download/error/system`（info/warn/error），不记录任何密钥、
  不刷 MTProto DEBUG；保留最近 20000 条，可导出。

## tg-saver 数据迁移（免重新登录）

`POST /api/migrate` 一键导入旧 data 目录：

1. **Telethon session → gotd session**：Telethon 的 `user.session` /
   `bot.session` 是 SQLite，`sessions` 表含
   `dc_id/server_address/port/auth_key`。gotd 的 `session.Data` 正是
   `{DC, Addr, AuthKey, AuthKeyID, Salt, Config}`，其中
   `AuthKeyID = SHA1(auth_key)[12:20]` 可本地推导；gotd 本身也提供
   `session.TelethonSession` 把 Telethon StringSession 转成同一结构，
   说明同一 `auth_key` 可在两个 MTProto 栈间复用。导入器读 SQLite →
   构造 `session.Data` → 用 gotd `session.Loader` 写存储（0600）。
   Telethon 不存 server salt/config，gotd 连接时自动重协商。
   **因此免重新登录在协议层可行**（本次以合成 session 数据验证了
   转换与 gotd Loader 读回；真实账号未实测，见下）。
2. **`.env` 配置**：BOT_TOKEN/API_ID/API_HASH（加密存储）、代理、分组、
   并发、去重、单文件上限、回扫条数、白名单、通知用户等映射到新配置。
3. **`downloaded.json`**：容错解析多种形态（复合键列表、chat:message、
   map、chat→消息ID 列表、对象数组、wrapper）导入去重库，重复导入幂等。
4. **下载目录**直接复用（分组结构兼容）；可选把 Telethon `entities`
   的 access_hash 导入为来源。
5. **双在线冲突防护**：导入的是与旧容器**相同的 auth_key**。同一
   auth_key 双端同时在线可能被 Telegram 判定 `AUTH_KEY_DUPLICATED` /
   使会话失效（账号风控风险）。因此默认导入后置 `migration_pending`、
   **不启动客户端**，报告明确提示先停旧容器；用户确认后调用
   `POST /api/clients/activate`（或迁移时 `activate:true`）才启用。
   `verify_session:true` 会短连接校验（Auth 状态 + Self）后立即断开，
   但校验期间仍与旧容器短暂双在线，同样有失效风险，默认关闭。

## HTTP API

所有接口 JSON；错误形如 `{"ok":false,"error":"..."}`。

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/api/health` | 健康检查 |
| GET | `/api/overview` | 总览：双账号状态、统计、进行中/最近完成、通知、存储 |
| GET | `/api/status` | 双客户端状态 + 迁移待启用 + 运行任务数 |
| GET | `/api/tasks?status=&q=&chat_id=&limit=&offset=&summary=1` | 按文件名或来源搜索并分页。`running` 包含下载中和暂停，`active` 还包含排队，`history` 只含已结束任务。可指定单个状态。`summary=1` 附各标签计数和总速度 |
| POST | `/api/tasks/batch` | `{"action":"delete","ids":[1,2]}` 仅删除已结束的记录，每次 1–2000 个 ID，返回去重后的成功数和跳过数。也支持 `pause`、`resume`、`start`、`cancel`、`retry` |
| POST | `/api/tasks/{id}/pause\|resume\|cancel\|retry\|prioritize` | 任务操作 |
| DELETE | `/api/tasks/{id}?remove_part=1` | 原有单任务接口，可选删除 `.part`。界面删除历史记录使用上面的批量接口 |
| POST | `/api/tasks/pause-all` / `resume-all` | 批量暂停/继续 |
| GET | `/api/sources` | 来源列表（含今日/累计完成数），`currentUserId` 为当前用户 ID，未登录时为 0 |
| POST | `/api/sources` | 用 `{link, join, scan}` 或 `{chat_id,...}` 添加来源。添加「我的收藏」时传 `{"peerType":"self","chatId":123,"rescan":"new"}`，将 123 换成上一步的 `currentUserId` |
| PUT/PATCH | `/api/sources/{id}` | 改启停/保存目录/类型/大小上限 |
| POST | `/api/sources/{id}/toggle` | 启停开关 |
| POST | `/api/sources/{id}/scan` | 历史回扫 `{"limit":500}` 或 `{"rescan":"all"}`（异步，202） |
| DELETE | `/api/sources/{id}` | 删除来源 |
| GET | `/api/library?path=` | 媒体库浏览（来源→类型，隐藏 .part/.trash） |
| GET | `/api/library/file?path=` | 预览/播放文件（Range，路径穿越+软链防护） |
| POST | `/api/library/delete` | 删除进回收站 `.trash/<时间>/` |
| GET | `/api/library/trash?path=` / POST `/api/library/trash/empty` | 回收站浏览/清空 |
| GET | `/api/settings` | 设置 + 密钥掩码 |
| PUT | `/api/settings` | 保存设置（并发等运行时生效；代理/API 变更自动重启客户端） |
| GET | `/api/wizard/state` | 向导完成状态 |
| POST | `/api/wizard/api-credentials` | 保存 API_ID/API_HASH（加密） |
| POST | `/api/wizard/bot-token` | 校验 Bot Token（getMe 返回用户名）并保存、启动 Bot |
| POST | `/api/wizard/send-code` | 发送登录验证码 `{phone}` |
| POST | `/api/wizard/submit-code` | 提交验证码，返回 `authorized` 或 `waiting_password` |
| POST | `/api/wizard/submit-password` | 提交 2FA 密码 |
| POST | `/api/wizard/download-dir` | 选保存目录（校验可写） |
| POST | `/api/wizard/proxy-test` / `/api/proxy/test` | 代理连通测试（默认探 Telegram DC） |
| POST | `/api/clients/{user\|bot}/start\|stop\|restart` | 客户端启停 |
| POST | `/api/clients/activate` | 迁移后启用（确认旧容器已停） |
| GET | `/api/notifications?limit=&unread=1` | 通知中心 |
| POST | `/api/notifications/read` | 标记已读 `{ids}`（空=全部） |
| GET | `/api/notify-kinds` | 渠道类型与字段定义 |
| GET/POST | `/api/notify-channels` | 渠道列表（掩码）/新建 |
| PUT/DELETE | `/api/notify-channels/{id}` | 修改/删除渠道 |
| POST | `/api/notify-channels/{id}/test` | 发送测试通知 |
| GET | `/api/logs?category=&level=&limit=&offset=` | 日志分级查询 |
| GET | `/api/logs/export` | 导出日志文本 |
| GET | `/api/events` | SSE 实时推送（`task` / `notification` 事件 + 心跳） |
| POST | `/api/migrate` | tg-saver 一键迁移（见上；前端 camelCase 亦可，返回 `loginFree`/`imported{config,session,dedupRecords,downloadDir}`） |
| GET | `/`、`/app/tgporter`、`/app/tgporter/` | 嵌入式前端页面（网关前缀自动剥离 + `<base>` 注入） |

前端兼容别名（与上表等价）：`POST /api/tasks/{id}/priority`、
`POST /api/sources/{id}/rescan`、`DELETE /api/library`（`{id}`）、
`POST /api/library/open-dir`、`POST /api/notify/read-all`、
`POST /api/notify/test/{kind}`、`POST /api/wizard/login/send-code`、
`POST /api/wizard/login/verify`（返回 `needPassword`）、
`POST /api/wizard/complete`。设置接口支持前端分块部分更新
（下载/代理/白名单/逐渠道通知），缺失字段保留原值不清空；
响应同时带 snake_case 与 camelCase 字段、密钥掩码与 `notify` 渠道视图。
保存/迁移目录在 fnOS 注入授权目录时会被校验必须位于授权范围内。

Bot 指令（白名单用户）：`/start` `/help` `/status` `/pauseall`
`/resumeall`；转发媒体给 Bot 即下载，转发频道消息自动添加来源。
白名单为空时 Bot 只回复对方的 TG 用户 ID 供填入设置，不执行任何操作。

## 构建与测试

```bash
export GOTOOLCHAIN=local   # 使用 Go 1.23.4；gotd 锁定 v0.120.0
go build ./...
go vet ./...
go test ./...
go test -race ./...
go test ./internal/engine -run '^$' -bench BenchmarkOrderedParts -benchtime=3x
./tgporter -data ./data -addr 127.0.0.1:38478   # 本地开发
./tgporter -data /path/to/appdata -socket /path/to/gateway.sock  # fnOS 网关
```

单元测试覆盖：文件名模板/重名哈希/分组目录、去重（含 `*` 通配）、
下载完成落盘、`.part` 断点续传、并发上限与运行时调大、暂停/继续/
取消/重试/优先、大小上限与类型过滤跳过、配置加密往返与掩码保存、
通知渠道密钥掩码保留、媒体库路径穿越/软链防护/Range 预览/回收站、
`downloaded.json` 多形态导入、Telethon session 合成数据导入
（auth_key 字节与 AuthKeyID 校验、0600）、`.env` 导入、通知渠道
签名/请求形态（本地 httptest）、HTTP CONNECT 代理、媒体提取。

## 未实测 / 已知限制（如实说明）

- **真实 Telegram 登录未实测**：按要求未使用真实 Token/账号。验证码、
  2FA、Bot 登录、频道监听、历史回扫、真实分片下载均按 gotd v0.120.0
  API 实现并通过编译，但需在 NAS 上用真实账号验证一次（尤其验证码
  投递、2FA 分支、频道 update 形态）。
- **免登录迁移未用真实 session 实测**：合成数据验证了格式转换；
  真实 auth_key 能否被 Telegram 接受、salt 重协商是否顺利，需停旧
  容器后在 NAS 上验证。双在线冲突风险见迁移一节。
- CDN 重定向下载未实现：`upload.getFile` 设 `CDNSupported=false`，
  正常走直连分片；若服务端仍返回 CDN redirect，任务会失败并给出
  明确错误（可重试）。
- 单文件最多预读 3 片，由活跃任务数自动控制。`part_threads` 仍为预留字段。
  基准测试使用固定延迟的模拟数据源，实际速度取决于 Telegram、代理和 NAS 网络。
- 私有邀请链接（`t.me/+...`）不能直接添加来源：需先加入后转发一条
  消息给 Bot 识别，或用公开用户名添加。
- 总览展示剩余已完成记录的累计字节和磁盘可用空间。删除历史记录不会
  释放媒体占用的空间，总览未遍历下载目录计算实际占用。
