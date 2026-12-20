# Apiary

**Apiary** 在单机上管理多个订阅账号，提供统一的模型路由和协议转换。Claude Code 通过独立容器和 apiary-netd 运行，Codex、Grok 和 Antigravity（agy）使用宿主机上的本地 Worker。

## 协议与续写

| 接口 | 行为 |
| --- | --- |
| `/v1/messages` | Anthropic Messages。Claude Code 使用交互式 TUI，支持外部 MCP 工具回传，部分请求使用 `-p`。 |
| `/v1/chat/completions` | OpenAI Chat Completions。支持文本、推理、图片、内联 PDF 和函数调用的跨协议转换。 |
| `/v1/responses` | OpenAI Responses。支持 HTTP、SSE、WebSocket 的 `response.create`、`response.interrupt` 和 `previous_response_id`。 |
| `/v1/responses/compact`、`/responses/compact` | Codex 账号支持上下文压缩。可用 `previous_response_id` 接续，返回 `response.compaction`。 |
| `/v1beta/models/*` | Gemini 格式的请求经 Chat Completions 适配层进入同一网关。 |

裸模型名优先使用推断出的平台。跨平台回退到 Codex、Grok 或 Agy 时，如果账号没有配置模型白名单，网关只接受该平台内置目录中的模型。新模型可以加入账号白名单，也可以用 `claude/claude-sonnet-4-5`、`codex/gpt-5.4` 等显式前缀限定平台。

Responses 历史保存在网关内存中，按网关密钥和账号组隔离。每条记录有效期为 6 小时，最多保留 2048 条，内容预算为 256 MiB。重启、过期或容量淘汰后，使用失效 ID 会返回 HTTP 400 和 `previous_response_not_found`，此时客户端应重发完整输入。续写只继承对话内容，包括 `generate:false` 预热时提交的输入。每轮都需要重传仍然有效的 `instructions` 和工具声明。HTTP 的 `store:false` 不保存该轮历史，WebSocket 历史始终只在当前连接内有效，断开后需重发完整输入。

Claude Code 的普通文本续聊在同一账号内核对网关密钥、会话提示、模型、系统指令、工具声明和历史前缀。匹配时只提交新增内容。每轮成功后，Worker 会为符合条件的对话保留转录快照，供并发分支、取消后重试和进程回收后的 `--resume` 使用。单份快照上限为 4 MiB，每个 Worker 最多保留 32 份、合计 16 MiB，默认 1 小时后过期。未匹配或没有可用转录时使用请求携带的历史重新开始。包含图片的请求走完整重放，挂起的工具调用走独立的唤醒流程。

Claude 转到 `-p` 时会重新提交请求中的系统指令和完整历史。若交互模式明确返回第三方应用的计费提示，且尚未输出内容或调用工具，Worker 会对没有外部工具的请求尝试 `-p`，并按系统指令前缀记住该选择 12 小时。工具结果和用户追问分开传递。与截图一起出现的说明文字随截图交给工具回调。技能正文跟随对应的 `Skill` 结果，执行期间追加的用户消息也会进入冷启动回放。工具唤醒后如果没有待处理的调用，也没有可验证的续聊前缀，Worker 会回收进程。下一轮请继续携带完整对话，或在 Responses 接口使用有效的 `previous_response_id`。

同一轮的并行工具结果可以一次提交，也可以通过并发请求提交。即使账号满载需要排队，同批请求也共享一个执行槽。Worker 收到首份结果后等待 2 秒，超时会返回 HTTP 400 和 `incomplete_tool_results`，原调用仍保持挂起，可以合并后重试。并发请求共享一次执行和同一份结果或上游错误。每个客户端都能看到该轮的用量，网关只计费一次。通过 Responses 并发提交时，每个成功保存的响应 ID 都包含同批的全部结果。原账号仍在线但无法分配执行槽时，网关返回 HTTP 429 和 `Retry-After`，保留挂起的调用。原账号不可用或请求切换模型时，只有包含工具调用历史和全部结果的请求才能换账号重放。客户端改写调用 ID 时，网关按密钥、会话、模型、对话前缀和工具名称、顺序、参数匹配，只有唯一匹配的批次才能复用原进程。

Claude 默认关闭内置工具。显式提供 `web_search` 等搜索工具并允许调用时，Worker 只额外启用 Claude 自带的 `WebSearch`。普通同名函数仍交给客户端。跨协议转换时，`allowed_tools.mode` 只接受 `auto` 和 `required`。Claude 和 Chat 不能保证只查缓存，请求指定 `external_web_access:false` 时会返回 HTTP 400。

Antigravity（Agy）兼容旧版和统一登录凭据。导入 `antigravity-oauth-token` 或 `antigravity-oauth-token-unified` 的完整内容即可。切换账号会停止旧终端并清除会话索引。续聊时请保留相同的网关密钥、会话标识、模型、工具定义和完整历史。每个账号最多保留 32 条续聊索引和 8 份快照，索引默认 24 小时过期。快照包含原生对话数据库和相关文件，存放在账号数据卷内。

网关支持 gzip 和 zstd。Agy 请求解压后最多 512 MiB，其他 Worker 仍限制为 16 MiB。超过 16 MiB 的在途请求和 WebSocket 排队帧共享 512 MiB 解码预算，预算不足时返回 503。Agy 单张图片最多 10 MiB，单个视频 50 MiB，单个 PDF 20 MiB，每条消息最多 10 个 PDF。历史图片和视频只保留最近连续的最多 3 个附件，合计最多 4 MiB。当前轮次的附件单独校验。

Agy 账号因登录过期停用后，后台和手动用量检查都可以在确认有效额度窗口后恢复账号。Grok 遇到 401 时优先尝试 CLI 续期，暂时无法续期时保留登录。Claude 自动选择运行时会检查 preload 支持，已有候选无法确认兼容且缺少 2.1.337 时会尝试下载并校验该版本。手动指定的账号版本保持不变。

Agy 同批并行工具的结果需要一次提交。缺少结果时会返回 `incomplete_tool_results`，请补齐后重试。默认等待工具回传 1 小时。图片和超过 10,240 字节的工具输出会按调用标注后补发给原终端。流式响应中的 `: working` 是保活注释，收到 `error` 后的 `[DONE]` 只表示流已结束。

Messages 与 Responses 互转时会保留签名思考块和脱敏思考块。客户端回放时应保留 `reasoning.encrypted_content` 原值。发往原生 Responses 服务前，网关会移除仅供 Claude 回放的封装。Chat 返回的调用 ID 如果含有 Messages 不接受的字符，网关会做可逆编码，回传结果时恢复原值。

Chat 或 Messages 通过 Codex、Grok 调用工具时，请原样回传工具调用 ID。网关会用其中的随机标识关联可回放的加密推理，按密钥、分组、会话提示、账号和提供方隔离。该缓存仅保存在内存中，最多 6 小时、2048 条、32 MiB。缓存过期或网关重启后仍可还原原始调用 ID。Messages 请求需显式设置 `thinking.type` 为 `adaptive` 或 `enabled`，单独提供 `output_config.effort` 不会开启思考。

Claude 在输出前以 `stop_reason=refusal` 结束时，原生 Messages 保留 `refusal` 和正常终止事件，Responses 在提交前返回 400。已有正文后发生拒绝，Responses 保留已发内容，以 `incomplete/content_filter` 结束。`model_context_window_exceeded` 映射为 `incomplete/max_output_tokens`。策略拒绝不会换号或处罚账号。

Claude 的 JSON Schema 输出会先校验再返回，流式请求也会等到校验完成。交互模式使用内部 MCP 工具提交答案，`-p` 模式使用 `--json-schema`。Schema 可以引用自身定义，Worker 不读取外部引用。

Responses 的 SSE 和 WebSocket 在断流时会补发一次 `response.failed`，沿用已收到的响应 ID 和创建时间，序号接在上一事件之后。`response.incomplete` 会记录上游返回的用量。HTTP 在允许保存历史时可以从该响应继续，WebSocket 只从成功完成的响应续写。仅标识为 Codex 的客户端收到上游私有事件，其他客户端收到的心跳是 SSE 注释。WebSocket 的 HTTP 错误帧会保留 `Retry-After` 等重试信息。

在 Responses WebSocket 上，发送 `{"type":"response.interrupt","response_id":"当前响应 ID"}` 可中断正在生成的回复。成功时依次收到 `response.interrupt.accepted` 和 `response.incomplete`，可继续用当前连接发起下一轮。ID 不匹配或没有进行中的回复时收到 `response.interrupt.failed`。

Codex Worker 会自动优先使用上游 WebSocket。续聊时如果历史前缀匹配，只发送增量。比较历史时会忽略条目顶层的 `internal_chat_message_metadata_passthrough`。上一轮的回复允许消息阶段变化、函数参数按等价 JSON 重写，以及仅含 `turn_id` 的元数据被省略。改动正文、调用 ID 或参数值仍会发送完整历史。复用的连接在收到回复前失效时，会用新连接发送完整请求。如果新连接无法建立或在回复前断开，则回退到 HTTP。已开始返回回复的请求不会在传输层重发。

`/responses/compact` 和 `compaction_trigger` 生成的原生压缩项优先交回生成账号。生成账号不可用时，只有同组、获授权且支持目标模型的 Codex 账号能尝试读取。工具唤醒仍绑定原账号。网关在 SQLite 中保存密文的 SHA-256 摘要、账号、分组、提供方和时间，保留最近 30 天内最多 1024 条。`store:false` 同样记录压缩项归属，但不会保存可通过 HTTP 响应 ID 接续的对话。旧记录缺少分组且原账号也已移除时，客户端需要重发完整历史。标题、自动审查等辅助请求在原账号不可用时可以省略压缩项。

Codex 明确拒绝加密历史时，Worker 会先尝试移除旧推理项。只有来源未知的压缩项仍被拒绝时，才会尝试省略它。备用账号拒读已知压缩项后，网关在内存中记录这对生成账号和读取账号，30 天内跳过该组合。若生成账号限流且其他账号都无法读取，客户端收到 429 和重试时间。只收到空白文本后发生可重试错误时，仍可恢复或切换账号。正常结束的空白回复照常转发。收到有效正文、工具调用、策略拒绝或非零用量后不重发。流式请求只在开头 1 MiB 内检查这类错误。

Grok 明确拒绝加密历史时，网关只在收到有效输出和非零用量之前恢复请求。原生 Responses 会先移除其他账号或来源未知的密文，再按需移除本账号被拒绝的密文，最后才尝试省略无归属的压缩项。已记录为本账号生成的压缩项会保留，即使是 `store:false` 对话。若没有可安全省略的内容，直接返回原错误。正文、工具调用和结果仍保留。网关用摘要记录所属账号和拒绝情况，按密钥、分组、会话和账号隔离。Chat 和 Messages 则撤销本次被拒绝的推理引用。

跨协议转换时，首轮回复前的系统指令构成固定前缀。后续 `system` 和 `developer` 指令保留在当轮，Codex 按 `developer` 发送，转换到 Messages 时作为 `<system-reminder>` 放在工具结果之后。

Codex 的额度、模型和请求转发遇到普通 401 时保留登录。上游明确指出令牌过期或撤销时，Worker 最多刷新一次。额度和模型查询会重读一次。生成请求只为下一轮刷新，本轮由网关按路由规则决定是否换号。刷新被明确永久拒绝或重读时新令牌仍被明确拒绝时，服务器会先核对当前凭据，再将账号标为需重新登录。即使 HTTP 状态是 200，网关也会识别完整 JSON 中的失败，错误和普通 JSON 应答的检查上限为 2 MiB。上游策略错误（如 `cyber_policy`）按 400 返回，不切换账号、不处罚账号。`guard_events` 仅记录规则、请求标识等元数据。

HTTP 流在等待 Worker 响应头和首个有效内容时，网关会暂存上游的起始事件。等待 3 秒后开始发出 SSE 注释，每 5 秒保活一次。在 4 分钟和 1 MiB 的暂存上限内，仍可对可重试错误切换账号。已发送保活注释后若全部尝试失败，客户端会收到对应协议的流式错误。进入转发阶段后，静默时每 15 秒保活。连续 30 分钟没有收到上游事件时，网关以 `upstream_timeout` 结束流并记录 504。

Responses 流在输出过程中断开时，网关会保留已发送的内容，以 `response.failed` 结束，并在请求日志中记录 502。已发出的 HTTP 状态码保持不变。客户端主动中断只结束本轮，可以在同一 WebSocket 连接继续下一轮。Codex 上游主动取消时，若尚无有效输出或用量，网关可以切换账号。已有输出时返回 `response.failed`，并清理该轮的失效会话绑定。断流和取消均不参与首字延迟或生成速度统计。若上游返回完整 JSON，WebSocket 客户端会依次收到创建事件、各输出项的完成事件和对应的终止事件。

Codex 保留客户端显式设置的 `tool_choice`，包括 `required`、`none` 和指定函数。如果所有工具均因上游不支持而被过滤，且输入中也没有附加工具，则不再要求调用工具。缺失、`null` 或空字符串默认使用 `auto`。如果只为回放历史搜索补充声明，且原请求没有提供工具，则将 `auto` 改为 `none`。`tool_search` 由客户端执行时会保留。自动续用上游状态时，Worker 会核对网关密钥、线程和轮次。未提供 `turn_id` 时不会按缓存键继承状态。显式传入的状态也必须是该 Worker 曾为同一网关密钥记录的值。

Chat 请求按 `reasoning_effort`、`reasoning.effort`、`output_config.effort` 的顺序读取推理强度。GPT-6.3 Astra 的 `persistent` 通过 Codex Responses 发送为 `disabled`。Messages 请求需要启用 `thinking` 才会读取 `output_config.effort`。

握手返回 200、404、405、426 或 501 时，只有当前 Worker 对该主机改用 HTTP 10 分钟。拨号失败、超时、403 等其他错误只影响本次请求。上游以 1009 关闭连接时，该 Worker 在 10 分钟内只对达到拒绝大小的消息跳过 WebSocket。客户端仍可独立选择 HTTP 或 WebSocket 连接网关。

首字延迟（TTFT）只统计成功流式请求中可观测的首个内容事件。非流式请求的 `request_logs.ttft_ms` 为 0，看板显示「—」，不计入平均 TTFT 或 `fastest` 测速。总耗时仍记录在 `latency_ms`。

## 运行配置

`APIARY_ROUTING_STRATEGY` 默认是 `smart`。正常额度档先比较较长额度窗口的重置时间，同一小时再比较较短窗口。窗口都相同或都未知时，优先选择当前并发较少的账号，并发相同再选择每小时可用周额度较多的账号。可用的会话绑定仍然优先。

本地 Worker 每轮最多并发查询 4 个账号的额度，整轮限时 2 分钟。若超时，下一轮从第一个未完成的账号继续。Codex 单账号查询限时 20 秒，每次最多等待 8 秒接收响应头。连接失败时会在 250 至 500 毫秒后用新连接再试一次。调用已取消、证书验证失败或上游已返回 HTTP 状态时不会触发这次重试。连续两次读到同一窗口已用尽，且两次重置时间都在未来、相差不超过 10 分钟时，调度采用较晚的截止时间。额度恢复或重置时间已过时，新读数立即生效。

上游报告过载时，网关按账号和模型分别退避。首次等待约 30 秒，上下浮动 20%，连续过载逐级翻倍。退避基数最高 10 分钟，随机浮动后最长 12 分钟。上游指定更长的等待时间时，该指示按最多 10 分钟计入本地退避。同一模型成功响应或 30 分钟未再过载后重新计数。

其他策略有 `drain`、`pace`、`least_used` 和 `fastest`。`drain` 在额度耗尽或余额不足后转到下一个账号。临时限流和 Worker 忙不会推进游标。Agy 按模型池分别使用 5 小时和 7 天窗口，单池额度耗尽只影响对应模型池。

`fastest` 按账号和模型记录流式首个内容片段的延迟及后续生成速度，估算 200 个 Token 的回复耗时。样本权重每 20 分钟减半，1 小时没有新样本的账号将重新参与测速。当候选中同时有已测速和未测速的账号时，每 5 次非粘性选择会轮流优先尝试一个未测速账号。

## Codex 账号质量

在「已接入订阅」打开「Codex 质量」，可按账号快检、完整检测、深测或查看上游模型偏差。首次校准请先在已知健康的账号完成完整检测，选择「设为正常基线」。自动巡检与自动停调默认关闭，开启后按整个 Codex 账号管理新请求。检测会消耗订阅额度，详见[检测口径、用量限制和恢复流程](./docs/codex-quality.md)。

## 设计文档

- 架构调研：[docs/claude-subscription-pool-cloud-research-2026-12-01.md](./docs/claude-subscription-pool-cloud-research-2026-12-01.md)
- 终版技术方案：[docs/technical-design.md](./docs/technical-design.md)

## 快速开始

```sh
# 1. 运行后端测试
make test-race

# 2. 构建前端运营看板
make web-install && make web-build

# 3. 编译全部二进制
make build

# 4. 交叉编译 Linux amd64 产物
make build-linux
```

## 更新 Claude Hive

Claude 的 `apiary-worker` 和 `apiary-mcp-helper` 随镜像发布。在已安装前端依赖和 Docker 的构建机上运行以下命令，一次构建 Linux amd64 二进制和 Hive 镜像。

```sh
make hive-image
```

默认镜像名为 `apiary-hive:local`。自定义镜像时，构建命令和宿主机服务应使用相同的 `APIARY_HIVE_IMAGE`。将新镜像加载到部署主机，更新同一次构建的 `bin/linux-amd64/apiary-server`。等各账号的活跃请求和挂起工具调用都结束后，保留账号数据卷，逐个用新镜像重建 Claude Hive 容器。仅重启原容器仍会使用旧版 Worker。
