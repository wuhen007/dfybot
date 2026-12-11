# dfyBOT

[English](README.md)

dfyBOT 是一个独立运行的 QQ 机器人服务端，使用 Rust 编写，不依赖 DeepSeek Harness。OneBot v11 与 QQ 官方开放平台共用同一套聊天引擎、记忆和权限系统。

## 功能一览

| 能力 | 说明 |
| --- | --- |
| 聊天回复 | OneBot v11 与 QQ 官方机器人双渠道，会话按渠道和场景隔离 |
| 逐会话中断 | 面板可中断正在生成的回复 |
| 插入消息 | 面板可以主人身份向指定会话插入一条消息并继续对话，需先配置至少一个主人账号 |
| 人格 | 多个人格卡片，可设默认人格、按会话覆盖 |
| 心情 | 按会话记录，正负面措辞触发变化，随时间衰减，只影响语气 |
| 语音 | 入站语音转文字（ASR），按设置合成语音回复（TTS） |
| 表情包 | 自动收藏收到的贴图，可检索、发送并统计使用次数 |
| 长期记忆 | 事实、人物档案、相处经验、说话方式四类，支持搜索、编辑、JSON 导入导出 |
| 私聊自动记忆 | 回复后在后台提取记忆，带敏感内容过滤 |
| 主动搭话 | 仅面向白名单中的主人私聊，支持清醒时段、轮换目标、每日晚安 |
| 权限 | 主人列表、会话白名单、群聊响应策略、记忆写入权限 |
| 管理面板 | 网页面板，九个页面，深浅双主题 |
| 数据维护 | SQLite WAL、数据库备份与恢复、过期数据清理 |
| 桌宠 | 可选的独立进程，只读取主人会话的心情与活动汇总 |

## 快速开始

安装 Rust stable 和当前平台所需的 C/C++ 链接器。若要通过 OneBot 发送语音，还需要 `ffmpeg` 和 SILK 编码器。

```powershell
cargo test
cargo build --release
.\target\release\dfybot.exe init
```

编辑生成的 `config.toml`，设置模型服务的 API Key 环境变量，先用试运行模式启动。试运行会记录预期回复，但不会发给 QQ 用户。

```powershell
$env:AURABOT_MODEL_KEY = "你的模型 API Key"
.\target\release\dfybot.exe check
.\target\release\dfybot.exe serve
```

`init` 生成的默认配置监听 `127.0.0.1:8787`。服务默认只监听本机回环地址；若要接收 QQ 官方平台 Webhook，需要把 `server.listen` 绑定到可从公网访问的地址，并在反向代理上配置 TLS。

## 管理面板

面板地址由 `server.listen` 决定。管理接口全部需要 Bearer 令牌：首次启动时随机令牌写入 `data/admin.token`，也可以用 `AURABOT_ADMIN_TOKEN` 环境变量提供（至少 24 个字符，可用 `server.admin_token_env` 改名）。令牌保存在浏览器 `sessionStorage`，关闭标签页即失效。

面板是零依赖的单页应用：不加载 CDN、字体或脚本库，图标为内联 SVG。默认深色主题，可在顶栏切换浅色，选择保存在浏览器 `localStorage`。窄屏下侧栏收进抽屉。

| 页面 | 内容 |
| --- | --- |
| 概览 | 运行状态、关键指标、最近会话、接入状态、运行记录 |
| 会话 | 会话列表与对话记录，可应用人格、中断回复、插入消息、清除会话 |
| 人格 | 新增、编辑、保存人格卡片，设置默认人格 |
| 记忆 | 添加、搜索、编辑、删除记忆，导入导出 JSON |
| 表情包 | 预览、编辑名称与标签、删除 |
| 语音 | 语音回复开关；识别与合成模型、音色在面板中只读 |
| 主动搭话 | 总开关、作息时段、最短间隔、时区、搭话目标、主人私聊白名单、晚安 |
| 权限 | 群聊响应策略、语音回复、主动搭话、试运行开关 |
| 系统 | 导出数据库备份、恢复备份、清理过期数据、运行日志 |

面板不修改服务端配置。模型、渠道、语音服务的地址与密钥，以及主人列表、会话白名单、记忆写入权限，都只能改 `config.toml` 或环境变量。

## 长期记忆行为

自动整理在私聊生成的回复保存后进行，并且按完整的“用户消息 + 机器人回复”轮次计数。默认累计 4 轮后整理；面板中的 `memory_extract_every` 可设置为 1–20。群聊消息和主动搭话消息不会触发自动整理。

`chat.memory_permission` 同时控制自动整理和显式记忆写入：

| 设置 | 行为 |
| --- | --- |
| `off` | 关闭后台自动整理和显式记忆写入 |
| `owner_private` | 只整理主人私聊，并写入共享 `*` 范围；能否读取仍受主人的私聊范围限制 |
| `everyone` | 私聊自动整理到对应的精确会话范围 |

记忆搜索使用 SQLite FTS5 词法索引，中文采用相邻双字分词并按 BM25 排序。`chat.memory_recall = 0` 会关闭自动注入提示词，但模型仍可调用显式的 `search_memory` 工具，最多返回 10 条结果。自动注入最多包含 6 条记忆，且不会把来源消息原文放进提示词。

可选的语义检索由 `config.toml` 中的 `[retrieval]` 控制；`retrieval.enabled` 默认为 `false`，因此旧配置仍使用词法 FTS。启用后，每条记忆的 `subject` 和 `text` 会生成 embedding，对应向量保存在 SQLite 中。当前问题只在本次检索请求中生成 embedding，不会持久化；候选进入重排前仍先按现有会话和共享记忆可见性规则过滤。

默认服务指向 SiliconFlow，embedding 模型为 `BAAI/bge-m3`，`retrieval.embedding.dimensions = 1024`（允许范围为 1 到 4096），其值必须与 embedding 服务实际返回的向量维度一致。目前只有 SiliconFlow 的 `Qwen/Qwen3-*` 模型请求会发送 `dimensions` 参数；其他服务和模型必须按其输出维度配置。默认重排模型为 `BAAI/bge-reranker-v2-m3`；SiliconFlow 当前将其列为免费，但这不代表长期额度或 SLA 承诺。`AURABOT_RETRIEVAL_KEY` 是两个服务共用的默认 API Key 环境变量，可通过 `retrieval.embedding.api_key_env` 或 `retrieval.reranker.api_key_env` 分别覆盖。自定义地址和模型使用 `retrieval.embedding.base_url`、`retrieval.embedding.model`、`retrieval.reranker.base_url` 和 `retrieval.reranker.model`。

自动记忆注入和显式 `search_memory` 调用都会等待语义重排，超时配置范围为 1–3 秒，硬上限为 3 秒。重排失败时保留 RRF 混合排序；查询 embedding 失败或没有有效的已存向量候选时，使用现有 SQLite FTS5/BM25 结果。后台任务会在 embedding 模型、端点或维度改变后重新生成向量。记忆容量最高可配置为 100,000 条；在该规模下向量查询会执行精确扫描，这是已知的延迟边界。

来源保存的是引用，而不是复制聊天记录：服务只保存产生来源的会话、消息 ID、角色、时间和内容哈希。原消息仍存在时，管理面板可以按需请求最多 300 个字符的动态预览；原消息清理后只保留这些元数据。忘记某个会话会删除该会话的来源引用，但如果共享记忆还有其他来源，记忆本身仍会保留。

首期不包含群聊问答学习和群主审核、独立知识库或模型供应商设置；这些功能留到后续阶段。

## 接入渠道

### OneBot v11

dfyBOT 作为 WebSocket 客户端主动连接 `onebot.ws_url`，因此 OneBot 实现端需要提供 WebSocket 服务端。启用 `onebot.enabled`，在 `onebot.bot_id` 填写机器人自己的 QQ 号，并把 `onebot.http_url` 设为该实现端的 HTTP API 根地址。访问令牌通过 `onebot.token_env` 指定的环境变量读取。

支持群聊、私聊、图片、贴图和语音记录。收到语音后通过配置的 ASR 服务转成文字。发送语音回复需要：

- `voice.enabled = true`，并设置语音服务 API Key。
- 安装 `ffmpeg`。
- 把 `voice.silk_encoder` 指向一个 SILK 编码器程序：从标准输入读取单声道、24 kHz WAV，向标准输出写入 SILK 数据。
- 打开 `chat.voice_replies = true`。

语音下载受 `voice.max_bytes` 限制，媒体 URL 必须使用 HTTPS，且主机名需要列入 `voice.media_hosts`。

### QQ 官方机器人

在 QQ 开放平台创建机器人，配置 `official.app_id`、`official.secret_env` 及对应的 App Secret 环境变量。支持两种传输方式：

- Webhook：设置 `official.transport = "webhook"`，把平台回调地址指向 `https://你的域名/official/webhook` 并转发到本服务。服务会处理 URL 验证，并在事件入队前校验 Ed25519 签名。
- WebSocket：设置 `official.transport = "websocket"`，服务主动连接 QQ Gateway，并在连接中断后重连。此方式只需要服务能够访问外网。

官方账号标识是平台提供的不透明 ID，与 OneBot 的 QQ 号分开保存。官方语音回复要求 `voice.tts_format = "opus"`；媒体上传回复已实现群聊和 C2C 私聊场景，其他场景会退回文字回复。

### 语音服务

ASR 和 TTS 使用 OpenAI 兼容接口，通过 `voice.base_url`、`voice.asr_model`、`voice.tts_model`、`voice.tts_voice` 和 `voice.tts_format` 配置，API Key 环境变量由 `voice.api_key_env` 指定。`chat.voice_replies` 控制是否优先用语音发送回复，不可用时回退为文本。

## 安全与数据

- 建议先保持 `chat.enabled = false` 和 `chat.dry_run = true`，在面板确认模型、渠道、回复风格和权限后再开启实际发送。
- 把稳定的平台用户 ID 配置到 `chat.owners` 后再启用主人命令。OneBot 使用 QQ 号，官方机器人使用平台 OpenID。`chat.allowed_sessions` 非空时只处理白名单内的会话。
- 主人私聊命令：`/status`、`/silent`、`/active`、`/persona <名称>`、`/remember <内容>`、`/forget`。其中 `/status` 和 `/active` 在关闭接话时仍然可用。
- 群聊响应策略 `chat.group_mode` 可选 `mention`（默认）、`keyword`、`all`；`keyword` 模式配合 `chat.group_keywords`。同一发送者受 `chat.cooldown_secs` 冷却限制，群消息按 `chat.group_debounce_ms` 合并，重复事件会被丢弃。
- 记忆写入权限由 `chat.memory_permission` 控制（`off`、`owner_private`、`everyone`）。主人私聊在 `owner_private` 权限下写入的共享记忆只在主人私聊中可见。
- 聊天记录、记忆与会话按渠道和场景隔离。上下文长度、输入与回复长度、队列容量、历史保留天数和记忆容量均有上限，SQLite 使用 WAL。
- 过期数据清理需要手动触发：面板「系统」页的「清理过期数据」按钮按 `server.retention_days` 删除历史消息。
- 模型可以搜索会话记忆和表情包，并在 `chat.memory_permission` 允许时保存记忆。服务端不会执行模型生成的 Shell 命令、任意 HTTP 请求或下载的插件。
- 不要把管理接口暴露到未受保护的公网。

## 可选桌宠

桌宠是单独的可选程序，不会和服务端共用进程：

```powershell
cargo build --release --features desktop-pet --bin dfybot-pet
.\target\release\dfybot-pet.exe --server http://127.0.0.1:8788 --token-file data/admin.token
```

把示例中的端口替换为 `server.listen` 配置的实际端口。桌宠每 3 秒请求一次受令牌保护的 `/api/pet/state`，只接收主人会话的心情与活动汇总，不接收聊天内容。角色动画使用仓库内 Shenshen 素材，素材选择与许可记录见 [素材说明](assets/shenshen/README.md)。发布时请保留 `assets/shenshen` 目录结构和许可文件。

本机回环地址可以使用 HTTP；远程服务地址必须使用 HTTPS。

## 验证与限制

运行 `cargo fmt --check`、`cargo test` 和 `cargo build --release` 验证服务端。桌宠可通过上面的命令单独构建。

真实平台联调需要配置各自的凭据和 QQ 沙箱；官方平台各场景及媒体链路仍需按实际获批权限验证。OneBot 语音输出需要与本地 SILK 编码器配合测试。

当前项目仍在开发中，不能视为已完成全部生产环境验证。

## 许可证

MIT，详见 [LICENSE](LICENSE)。原项目采用 MIT 许可证；本项目保持 MIT 许可并注明产品概念来源，代码为独立实现。
