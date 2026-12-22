# Apiary Codex 模块 TLS 与线级指纹分析及演进记录

> 初始分析：2026-12-21
>
> 最近更新：2026-12-21（同步 `71bde07` 已上线状态、P1/P2 Review 修复及假设边界纠偏）
>
> 参考基线：
> - **Apiary**：`internal/codexbridge/`、`cmd/apiary-server/`（Go `1.26` 模块配置，内置默认 Codex 版本 `0.177.3` 并支持动态更新，见 `internal/codexbridge/auth.go`）
> - **本机官方客户端实测样本**：`@openai/codex` `codex-cli 0.155.0` 原生 Rust 二进制（`darwin/arm64` 本地回环抓包；注意：版本早于 Apiary 当前默认 `0.177.3`，不同版本/OS/依赖的握手可能存在差异，仅作该版本样本参考）
> - **社区参考实现**：[`zyycn/codex-proxy-rs`](https://github.com/zyycn/codex-proxy-rs)（锁定官方 Codex `823ea830c0` 握手基线）、`magpie`（Go 实现）

---

## 1. 当前状态总览（改造前基线 vs 当前代码实现）

提交 `71bde07` 已将 **纯 Go 方案（方案 2）** 上线至生产环境；随后的 P1/P2 Review 修复当前已落入本地分支（待发布上线）。以下为各改造项的当前代码状态：

| 维度 | 改造前（`bee7494` 及之前） | 当前实现（`71bde07` + P1/P2 修复） | 关键源码 |
| --- | --- | --- | --- |
| **ChatGPT Backend HTTP/1.1** | `http.DefaultTransport` 默认协商 `h2` | 强制 HTTP/1.1（`ForceAttemptHTTP2=false`、空 `TLSNextProto`、无 ALPN） | `internal/codexbridge/tls.go` |
| **Codex HTTP TLS ClientHello** | 裸 Go `crypto/tls` | `uTLS` 模拟 Linux `vendored OpenSSL 3.x`（30 套件、11 扩展、8 Groups、`X25519MLKEM768+X25519`、无 ALPN） | `internal/codexbridge/tls.go` |
| **Codex WebSocket TLS ClientHello** | `gorilla/websocket` 裸 Go `crypto/tls` | `uTLS` 模拟 `rustls 0.23.46 + aws-lc-rs 1.18.1`（10 套件、10 扩展随机化、4 Groups、无 ALPN），经 `NetDialTLSContext` 接入 | `internal/codexbridge/socket.go`、`tls.go` |
| **TLS 握手超时与代理认证** | — | 已在本地修复 `DialTLSContext` 独立 10s 握手超时、`AfterFunc` 取消同步、SOCKS5 握手超时及 RFC 7617 原始代理凭据编码（支持特殊字符与无密码冒号） | `internal/codexbridge/tls.go` |
| **SIWC / OAuth 传输隔离** | 与 Codex 共用 Transport | SIWC OAuth/Revoke（`main.go`）、SIWC Refresh/JWKS（`siwc.go` 经 context 标记）及 `api.openai.com` 数据面均走标准 Go HTTP/2 Transport，未绑定代理时显式 `Proxy=nil` 与 Codex 出口语义保持一致 | `internal/codexbridge/tls.go`、`siwc.go`、`cmd/apiary-server/main.go` |
| **TLS Record 写入缓冲** | Go 默认 4KB 写缓冲 + 动态渐增 Record | `WriteBufferSize=64KB` + `DynamicRecordSizingDisabled=true`（参考 `magpie` `wholeRecords`） | `internal/codexbridge/tls.go` |
| **WS `response.create` 顶层字段顺序** | `map[string]any` 字母重排 | `marshalOrderedResponseCreate` 按官方顶层键顺序输出 | `internal/codexbridge/socket.go` |
| **HTTP Zstd 压缩** | 已实现（`klauspost/compress/zstd` L3） | 保持不变 | `internal/codexbridge/zstd.go` |
| **每账号连接池隔离** | 已实现（独立 `localWorkerInstance`） | 保持不变 | `cmd/apiary-server/local_workers.go` |
| **Rust Transport Sidecar** | 未引入 | **M1/M2/M3 本地实现已就绪（待发布与单账号灰度）**，通过 `APIARY_CODEX_TRANSPORT_SOCK` + `APIARY_CODEX_TRANSPORT_ACCOUNTS` 开关控制，未启用或不可达时自动 `fallback-utls` | `transport/codex-rs/`、`internal/codexbridge/sidecar_transport.go`、`deploy/systemd/apiary-codex-transportd.service` |

---

## 2. 事实发现与待验证假设的明确区分

### 2.1 可证实的传输层事实（已通过源码对照与本地回环抓包验证）

1. **官方 Rust `codex-cli` 在不同路径上使用「双 TLS 栈」**：
   - **HTTP 路径**（`chatgpt.com/backend-api/codex/*`、`auth.openai.com`）：默认经 `reqwest` + `native-tls`（Linux 发布版为静态 `vendored OpenSSL`，macOS 为 `Security.framework` / SecureTransport，Windows 为 SChannel），仅在配置自定义 CA 时切到 `rustls`；**ALPN 为空（`[]`），走 HTTP/1.1**。
   - **WebSocket 路径**（`wss://.../responses`）：使用 OpenAI fork 的 `tokio-tungstenite` / `tungstenite-rs`，底层为 `rustls` + `aws-lc-rs`（优先后量子 `X25519MLKEM768`），**ALPN 为空（`[]`）**。
2. **改造前 Apiary 的传输特征与官方客户端明显不同**：
   - 应用层发送 `originator: codex_cli_rs` 与 `User-Agent: codex_cli_rs/... (Linux 6.8.0; x86_64)`；
   - 改造前底层发出标准 Go `crypto/tls` ClientHello（含 4 个 TLS 1.2 CBC 套件、无 `0x00ff` SCSV、扩展序与 `rustls`/OpenSSL 不同），并在 HTTP 路径协商 `h2` ALPN。
3. **ChatGPT Backend 禁用 HTTP/2 有明确的工程稳定性依据（而非仅针对指纹）**：
   - `magpie`（`internal/provider/codex_http1.go`）记录了单条 HTTP/2 复用连接上 Codex 流被上游重置（`INTERNAL_ERROR`）及经本地代理出现 `PROTOCOL_ERROR` 的真实案例；
   - 需要注意：**强制 HTTP/1.1 并非零成本**——会减少单连接多路复用、略增并发连接数和代理资源占用，需结合生产监控持续观察；同时 Apiary 的普通 Codex 推理主路径优先走 WebSocket，HTTP/1.1 主要影响 HTTP 回退、模型列表与额度查询。

### 2.2 尚未经线上因果验证的假设（需通过生产数据检验）

以下推论目前**缺乏线上 A/B 实测因果证据**，明确标记为**待验证假设**，不作为既定事实：
- OpenAI 或 Cloudflare 是否依据 TLS 指纹对账号执行降智（模型能力下降）或直接封禁；
- 账号质量观测异常是否由 Go `crypto/tls` 或 Go HTTP/2 导致；
- 改造为 `uTLS` 或 Rust Sidecar 后能够量化降低多少比例的风控识别；
- 即便引入 Rust Sidecar，也不应宣称在所有维度上与不断迭代的官方客户端“100% 永久一致”（仍受版本漂移、代理环境与行为特征影响）。

---

## 3. 改造前本地回环抓包与官方基线对比

> 说明：以下 Go 样本为本机 Go `1.27.1` 抓包（线上 Go `1.26` 核心套件/扩展结构一致，仅签名算法细节略有差异）；官方客户端样本为 `codex-cli 0.155.0`（`darwin/arm64`）；Linux HTTP 基线引自 `codex-proxy-rs`（对应官方 Codex `823ea830c0`）。

### 3.1 ClientHello 逐项对比

| 维度 | 改造前 Apiary Go HTTP（默认 H2） | 改造前 Apiary Go WS | 官方 `codex-cli 0.155.0` WS（`rustls 0.23.36 + aws-lc-rs 1.16.2`） | 官方 `codex-cli 0.155.0` macOS HTTP（`native-tls`） | Linux 官方 HTTP 基线（`codex-proxy-rs` `vendored OpenSSL 3.x`） |
| --- | --- | --- | --- | --- | --- |
| **JA4** | `t13d1312h2_f57a46bbacb6_f50d94e863eb` | `t13d131100_f57a46bbacb6_f50d94e863eb` | `t13d101000_61a7ad8aa9b6_f9531d972513` | `t12d220700_0d4ca5d4ec72_3304d8368043` | 30 套件 / 11 扩展 / 无 ALPN（见 3.2） |
| **最高版本** | TLS 1.3 (`0x0304`) | TLS 1.3 (`0x0304`) | TLS 1.3 (`0x0304`) | TLS 1.2 (`0x0303`) | TLS 1.3 (`0x0304`) |
| **ALPN** | `[h2, http/1.1]` | `[]` | `[]` | `[]` | `[]` |
| **Cipher 数量** | 13（含 4 个 CBC，TLS 1.2 在前） | 13（同左） | 10（TLS 1.3 在最前、AES-256 优先、0 CBC、末尾 `0x00ff` SCSV） | 22（`0x00ff` 打头，全 TLS 1.2） | 30（OpenSSL 3.x 排序） |
| **Extensions 数量** | 12（`SNI` 第一，缺 `35`/`45`） | 11（少 `16`） | 10（含 `35`/`45`，`rustls 0.23.46+` 随机排序） | 7 | 11（`65281` 第一，含 `22`/`35`/`45`） |
| **Supported Groups** | 5 个（含 `P-521`） | 5 个 | 4 个（`X25519MLKEM768`, `X25519`, `P-256`, `P-384`） | 3 个（无 X25519） | 8 个（含 `X448`, `ffdhe2048/3072`） |
| **Key Shares** | `X25519MLKEM768(1216B)`, `X25519(32B)` | 同左 | `X25519MLKEM768(1216B)`, `X25519(32B)` | 无 | `X25519MLKEM768(1216B)`, `X25519(32B)` |

### 3.2 当前 `internal/codexbridge/tls.go` 锁定的双指纹基线

- **HTTP Profile（`codexLinuxHTTPClientHelloSpec`，已由 `TestCodexHTTPClientHelloMatchesOfficialLinuxOpenSSL` 锁定）**：
  - 30 Cipher Suites：`[4866, 4867, 4865, 49196, 49200, 159, 52393, 52392, 52394, 49195, 49199, 158, 49188, 49192, 107, 49187, 49191, 103, 49162, 49172, 57, 49161, 49171, 51, 157, 156, 61, 60, 53, 47]`
  - 11 Extensions：`[65281, 0, 11, 10, 35, 22, 23, 13, 43, 45, 51]`（无 ALPN）
  - 8 Groups：`[4588, 29, 23, 30, 24, 25, 256, 257]`；KeyShares：`(4588, 1216), (29, 32)`
  - 26 Signature Algs：`[2309, 2310, 2308, 1027, 1283, 1539, 2055, 2056, 2074, 2075, 2076, 2057, 2058, 2059, 2052, 2053, 2054, 1025, 1281, 1537, 771, 769, 770, 1026, 1282, 1538]`
- **WebSocket Profile（`codexWebSocketClientHelloSpec`，已由 `TestCodexWebSocketClientHelloMatchesOfficialRustls` 锁定）**：
  - 10 Cipher Suites：`[4866, 4865, 4867, 49196, 49195, 52393, 49200, 49199, 52392, 255]`
  - 10 Extensions 集合：`{0, 5, 10, 11, 13, 23, 35, 43, 45, 51}`（每次连接随机化顺序，无 ALPN）
  - 4 Groups：`[4588, 29, 23, 24]`；KeyShares：`(4588, 1216), (29, 32)`
  - 13 Signature Algs：`[1283, 1027, 1539, 2055, 2054, 2053, 2052, 1537, 1281, 1025, 2308, 2309, 2310]`

---

## 4. TLS 之外的线级差异现状

1. **WebSocket Upgrade 握手头与压缩参数（仍有差异）**
   - 官方 `tungstenite`（`codex-proxy-rs` `tests/transport/websocket/fingerprint.rs`）发出 20 个全小写 Header 的固定顺序，且 `sec-websocket-extensions: permessage-deflate; client_max_window_bits`；
   - Apiary 当前仍用 `gorilla/websocket`，在线路上输出 `Title-Case` 头名，且 `EnableCompression: true` 发出 `permessage-deflate; server_no_context_takeover; client_no_context_takeover`（`magpie` 使用 `coder/websocket` 同样存在此类差异）。
2. **`response.create` JSON 序列化顺序（顶层已对齐，嵌套对象仍由 Go `encoding/json` 输出）**
   - Apiary 已通过 `marshalOrderedResponseCreate` 对齐了顶层 16 个官方字段顺序；
   - `magpie` 采用 `gjson` 字节级拼接（零全量反序列化），连嵌套对象字节顺序一并保留；如后续大包 CPU/内存开销显著，可参考该方式优化。
3. **WebSocket 大消息分片策略与上传期并发读写**
   - `codex-proxy-rs` 对齐了官方 fork `tungstenite` 的应用层大消息 Continuation 分片策略及上传期间并发读上游错误帧/回 Pong 机制；
   - Apiary 在 `socket.go` 中调用 `gorilla/websocket` 的 `WriteMessage` 写入整条消息（`gorilla` 底层仍可能按写缓冲区拆分为多个 Frame），但未做与官方一致的显式分片阈值控制及上传期间并发读错误帧处理。

---

## 5. 实现与 Review 中确认的关键工程坑点（均已修复）

1. **Go `net/http` 在设置 `Proxy` 时会绕过 `DialTLSContext`**：
   - `base.Proxy` 仅对 `http://` 目标返回代理 URL，对 `https://` 返回 `nil, nil`，确保 `https://` 始终进入 `codexDialer.dialHTTPTLS`（内部统一处理直连 / HTTP CONNECT / SOCKS5 隧道后再执行 `uTLS`）。
2. **`socket.go` 对自定义 `DialTLSContext` 的静默降级保护**：
   - `socketResponse` 显式识别 `*codexTransport`，将 `tr.dialer.dialRaw` 与 `tr.dialer.dialWSTLS` 接入 `gorilla/websocket.Dialer.NetDialContext` / `NetDialTLSContext`，避免退回 HTTP。
3. **P1-1：自定义 `DialTLSContext` 缺少独立 TLS 握手超时（已修）**：
   - 设置 `DialTLSContext` 后 Go `net/http` 会忽略 `Transport.TLSHandshakeTimeout`，且拨号 context 已与请求取消解耦；
   - 已在 `dialTLS` 与 `dialHTTPConnect`（`proxyTLS`）中引入独立的 10s 握手超时，并在握手成功后清零 conn deadline，既防止静默对端/代理造成连接和 goroutine 泄漏，又不影响长流式 SSE/WebSocket 生成（见 `TestCodexTLSHandshakeTimeoutClosesStalledConnection`）。
4. **P1-2：HTTP 代理 Basic Auth 特殊字符转义错误（已修）**：
   - `url.Userinfo.String()` 会返回 URL 百分号转义后的字符串，导致含 `@`/`/`/`%` 密码的代理返回 `407`；
   - 已改为基于 `Username()` + `Password()` 拼接未转义原始凭据按 RFC 7617 进行 Base64 编码（见 `TestCodexHTTPConnectProxyAuthSpecialChars`）。
5. **P2-1：SIWC 与 Codex Backend 传输策略分离（已修）**：
   - `cmd/apiary-server/main.go` 中的 SIWC OAuth / Revoke 改回标准代理 `*http.Client`；
   - `codexTransport` 内置 `standard`（标准 Go HTTP/2 + `crypto/tls`）并按 Host 将 `api.openai.com` 分流至标准通道，避免 ChatGPT Backend 的 HTTP/1.1 兼容策略波及 SIWC（见 `TestCodexTransportDispatchesSIWCAPIHostToStandardHTTP2`）。

---

## 6. 演进路线对比与当前优先级

| 方案 | 状态 | 解决的问题 | 遗留差距与代价 |
| --- | --- | --- | --- |
| **方案 1：纯 Go 禁 HTTP/2** | 已包含在方案 2 中 | 规避 ChatGPT Backend H2 断流与 Go H2 指纹 | 仍有 Go `crypto/tls` 特征；HTTP/1.1 会改变连接复用数 |
| **方案 2：纯 Go + `uTLS` 双指纹 + 保序 JSON** | **`71bde07` 已上线，P1/P2 修复待发布** | 对齐 HTTP OpenSSL & WS `rustls` ClientHello、独立握手超时、SIWC 分流、顶层 JSON 保序 | `gorilla/websocket` 头大小写/压缩参数仍偏离 `tungstenite`；官方升级 TLS 库需同步 spec |
| **方案 3：独立 Rust Codex Transport Sidecar** | **M1/M2/M3 本地已实现（待灰度发布）** | 真实 OpenSSL / `rustls`、官方 20 头序、`client_max_window_bits`、libzstd、可按账号白名单 A/B 灰度 | 引入 Rust 构建链与常驻 sidecar 进程运维复杂度 |

### 当前决策

- 保持 **方案 2（Go `uTLS`）** 为全量默认底座，同时通过 **方案 3（`apiary-codex-transportd`）** 的 `APIARY_CODEX_TRANSPORT_ACCOUNTS` 白名单灰度 1~2 个账号做生产 A/B 对照，重点观察以下指标：
  - Codex 请求成功率及 `429` / `403` / `502` 分布；
  - WebSocket 建连成功率与 HTTP 回退率；
  - 流式响应中途断开率；
  - TTFT、生成速度及连接/goroutine 资源占用；
  - 同账号、同模型、相同推理强度下的质量检测结果。

---

## 7. 方案 3 实现记录：`apiary-codex-transportd`（Rust Codex Transport Sidecar）

> **当前状态**：M1（HTTP）、M2（WebSocket）、M3（Docker/systemd/Makefile）本地实现与跨进程 E2E 测试全部就绪，尚未提交部署。
>
> **已确认默认降级策略**：`fallback-utls`（sidecar 不可用或未配置时自动退回已上线的 Go `uTLS` 双指纹传输层，不退回裸 Go `crypto/tls`，优先保障线上新请求可用性）。

### 7.1 职责边界与拓扑

`Apiary` `internal/codexbridge/` 的公网出站面仅集中在 `cfg.HTTPClient.Do(req)` 与 `socket.go` 的 `socketResponse()` 两条路径，复刻 `apiary-egressd` 的独立常驻 sidecar 模式：
- **Go `apiary-server` 保留全部业务逻辑**（OAuth/SIWC、`TokenManager`、`sanitize`、`tool_schema`、`turn_state`、SSE 聚合、`socketPool` 多轮 `previous_response_id` 增量、重试与冷却、质量观测、mihomo 路由与蓝绿发布）；
- **Rust `apiary-codex-transportd` 只负责公网发包**：监听本地 Unix Socket `/var/lib/apiary/codex-transportd.sock`，承接公网 HTTP/1.1 与 WSS 出站。

```text
SubRouter / Gateway
        │
        ▼
apiary-server (Go, 蓝绿 8080/8081)
  └─ codexbridge (鉴权 / 清洗 / turn_state / socketPool / 聚合 / 冷却)
        │  Unix Socket 明文 HTTP/1.1 & 无压缩 WS 桥接（拨号失败自动 fallback-utls）
        ▼
apiary-codex-transportd (Rust 常驻守护进程)
  ├─ GET  /healthz  ──▶ 探活与连接计数 (http_clients, active_ws)
  ├─ POST /v1/http  ──▶ reqwest 0.12.28 + vendored OpenSSL 3.x (HTTP/1.1, ALPN=[], zstd L3)
  └─ GET  /v1/ws    ──▶ openai-oss-forks/tokio-tungstenite + rustls 0.23.46 + aws-lc-rs 1.18.1
                        (官方 20 头序 + permessage-deflate; client_max_window_bits + 4xx/Close(1009) 透传)
        │  HTTP CONNECT / SOCKS5
        ▼
apiary-egressd (mihomo 分片 127.0.0.1:18100..18110) ──▶ chatgpt.com / auth.openai.com
```

### 7.2 本地 Unix Socket 协议（3 个内部端点）

1. **`GET /healthz`**：返回进程状态、HTTP 连接池数（`http_clients`）、活跃 WSS 连接数（`active_ws`）。
2. **`POST /v1/http`**：Go 侧 `sidecarTransport` 实现 `http.RoundTripper`，通过 `X-Apiary-Transport-*` 控制头传入 `Method`、`Target`、`Proxy`、`Account`（按 `sha256(account_id, proxy)` 隔离 `reqwest::Client` 与内存 Cookie Jar）、`Fresh-Conn`、`Compress=zstd`；Rust 剥离控制头后发出 HTTP/1.1 请求并流式透传上游状态码/响应头/SSE body（拨号或证书阶段失败返回 `502` + `X-Apiary-Transport-Error` 供 Go 还原对应传输/证书错误类型；内层 Unix 客户端关闭重定向跟随，将 3xx 原样交由外层决定）。
3. **`GET /v1/ws`**：Go 侧 `sidecarTransport.dialWebSocket` 通过无压缩本地 Unix Socket 发起 WS Upgrade；Rust 侧先使用 `openai-oss-forks/tokio-tungstenite` + `rustls=0.23.46` + `aws-lc-rs=1.18.1` 按官方 20 头顺序与 `permessage-deflate; client_max_window_bits` 连接上游 WSS，成功后再返回 `101`（附带上游响应头）并双向转发帧（`> 1 MiB` 文本自动按 1 MiB 切分 Continuation 帧，限制单消息 32 MiB / 单帧 16 MiB 防 OOM，透传 `Close(1009)`）；上游 `4xx/5xx` 握手拒绝（含 `X-Should-Retry: false`）原样透传回 Go，复用 Go 侧全部既有多轮与冷却状态机。

### 7.3 降级与重试边界（`fallback-utls` 与既有容灾策略）

- **Sidecar 层 `fallback-utls`（仅限发包前）**：当 `APIARY_CODEX_TRANSPORT_SOCK` 未配置、socket 不存在或拨号 sidecar 失败且**请求确认尚未发往上游**时，自动回退至同账号的 Go `uTLS` 传输层（`codexTransport`）并限频告警；一旦请求已进入 Sidecar，Sidecar 自身绝不自动重放，也不会把已发出的请求回退到 Go 传输层。
- **优雅关停不阻塞新请求**：`apiary-codex-transportd` 收到 `SIGTERM`/`SIGINT` 后立即关闭 Unix Listener、删除 socket 文件并向空闲 Keep-Alive 连接发出 `graceful_shutdown`，新请求立刻触发 `fallback-utls`，仅等待在途 HTTP/WS 请求在 30 秒内自然排空。
- **业务层与网关层沿用 Apiary 既有容灾语义**：
  - WebSocket 业务层沿用 Apiary（与 Magpie 一致）的 `socket.go` 边界：在收到有效计费进度（`progress.started`）或上游 `X-Should-Retry: false` 之前发生断线/1009 等错误时允许回退 HTTP，已有进度后严格禁止重放；
  - Gateway 号池层沿用 `worker_forward.go` 既有策略：账号 Worker 在尚未向客户端写出任何内容前返回普通 502 时可切换其他健康账号容灾，已有 `X-Apiary-No-Retry: 1` 或已开始吐流后不再换号重试。

### 7.4 文件清单、构建与灰度方式

- **源码与配置**：
  - `transport/codex-rs/`（`Cargo.toml`、`Cargo.lock`、`Dockerfile`、`src/{lib,main,tls,http_forward,ws_bridge}.rs`、`tests/{http_transport,ws_wire}.rs`）
  - `internal/codexbridge/sidecar_transport.go`、`sidecar_transport_test.go`
  - `deploy/systemd/apiary-codex-transportd.service`、`deploy/systemd/apiary-server@.service`、`Makefile`
- **构建**：`make build-codex-transportd-linux`（Ubuntu 22.04 / glibc 2.35 Docker 构建并导出至 `bin/linux-amd64/apiary-codex-transportd`，构建过程中自动执行 `cargo test --locked` 含 Linux `vendored OpenSSL` ClientHello 全字段校验）。
- **灰度开启**（在 `/etc/apiary/apiary.env` 配置）：
  - `APIARY_CODEX_TRANSPORT_SOCK=/var/lib/apiary/codex-transportd.sock`
  - `APIARY_CODEX_TRANSPORT_ACCOUNTS=<canary_account_1>,<canary_account_2>`（留空则全量 Codex 账号启用）。
