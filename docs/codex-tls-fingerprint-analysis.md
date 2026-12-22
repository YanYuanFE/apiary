# Apiary Codex 模块 TLS 与线级指纹差异分析

> 记录时间：2026-12-21  
> 对比基线：
> - **Apiary**：`internal/codexbridge/`、`cmd/apiary-server/local_workers.go`（Go `1.26` 模块配置，本机实测 Go `1.27.1`）
> - **官方客户端**：`@openai/codex` `codex-cli 0.155.0` 原生 Rust 二进制（`darwin/arm64` 本地回环抓包）
> - **社区参考实现**：[`zyycn/codex-proxy-rs`](https://github.com/zyycn/codex-proxy-rs)（对齐官方 Codex `823ea830c0` 握手基线）、`magpie`（Go 实现）

---

## 1. 核心结论

1. **官方 Rust `codex-cli` 并非单一 TLS 栈，而是「双 TLS 栈」**：
   - **HTTP 路径**（`chatgpt.com/backend-api/codex/*`、`auth.openai.com`）：默认走 **`reqwest` + `native-tls`**（Linux 发布版为静态 `vendored OpenSSL`，macOS 为 `Security.framework` / SecureTransport，Windows 为 SChannel），仅在配置自定义 CA（`CODEX_CA_CERTIFICATE` / `SSL_CERT_FILE`）时切到 `rustls`。且 **ALPN 为空（`[]`），走 HTTP/1.1，不协商 `h2`**。
   - **WebSocket 路径**（`wss://.../responses`）：使用 OpenAI 官方 fork 的 `tokio-tungstenite` / `tungstenite-rs`，底层走 **`rustls` + `aws-lc-rs`（优先后量子 `X25519MLKEM768`）**，**ALPN 为空（`[]`）**。
2. **Apiary 当前存在高置信度跨层矛盾**：
   - 应用层请求头声明自己是 Rust 客户端（`originator: codex_cli_rs`、`User-Agent: codex_cli_rs/... (Linux 6.8.0; x86_64)`，见 `internal/codexbridge/auth.go`）；
   - 传输层却是 **100% 裸 Go `crypto/tls`**（JA4 套件哈希 `f57a46bbacb6` 几乎是 Go 标准库身份证），并且 HTTP 路径克隆 `http.DefaultTransport` 默认协商 **Go `x/net/http2`（`ALPN=[h2, http/1.1]`）**；
   - 在 VPS 机房 + 多账号号池场景下，“`codex_cli_rs` UA + Go JA4 + Go H2”是极易被 Cloudflare / OpenAI 边缘聚类的非官方转发特征。
3. **除 TLS ClientHello 之外，线级差异还覆盖 4 个层面**：
   - HTTP/2 vs HTTP/1.1（含 Cloudflare/ChatGPT 边缘 H2 复用流触发 `INTERNAL_ERROR` / `PROTOCOL_ERROR` 的稳定性问题）；
   - WebSocket Opening 原始 HTTP/1.1 头大小写（小写 vs `Title-Case`）、20 个头的精确顺序，以及 `Sec-WebSocket-Extensions` 压缩参数差异；
   - `response.create` JSON 顶层字段顺序（保序 vs Go `map[string]any` 字母序）与 HTTP 请求体 `zstd` level 3 压缩对齐；
   - （已对齐项）账号级连接池隔离：Apiary 已为每个账号维护独立的 `localWorkerInstance` 和 `http.Client`，不跨账号复用 TCP/TLS 会话，这一点与 `codex-proxy-rs` 一致。

---

## 2. 三方底层传输栈对比

| 维度 | Apiary `codexbridge`（当前） | 官方 `codex-cli 0.155.0`（Rust） | `zyycn/codex-proxy-rs`（Rust） | `magpie`（Go） |
| --- | --- | --- | --- | --- |
| **HTTP TLS 栈** | Go `crypto/tls`（无指纹模拟） | `reqwest 0.12.28` + `native-tls`（Linux: OpenSSL；macOS: SecureTransport） | `reqwest =0.12.28` + `native-tls =0.2.14` + Linux `openssl-sys =0.9.118 (vendored)`；自定义 CA 时退回 `rustls` | Go `crypto/tls` |
| **HTTP 协议 / ALPN** | `http.DefaultTransport` 默认 **`[h2, http/1.1]`** | **HTTP/1.1（`ALPN=[]`）** | **HTTP/1.1（`ALPN=[]`）** | 对 `chatgpt.com` 强制 **HTTP/1.1（不发 `h2`）** |
| **WebSocket TLS 栈** | `gorilla/websocket` + Go `crypto/tls`（`TLSClientConfig == nil`） | `tokio-tungstenite` + `tokio-rustls 0.26.4` + `rustls 0.23.36` + `aws-lc-rs 1.16.2` | `openai-oss-forks/tokio-tungstenite` + `rustls =0.23.46` + `aws-lc-rs =1.18.1` + `prefer-post-quantum` | `coder/websocket` + Go `crypto/tls` |
| **WS 压缩协商** | `permessage-deflate; server_no_context_takeover; client_no_context_takeover` | `permessage-deflate; client_max_window_bits` | `permessage-deflate; client_max_window_bits` | — |
| **账号连接池隔离** | 每账号独立 `localWorkerInstance` / `http.Client` | 单机单账号 | 按 `(ca_key, sha256(account_id, proxy))` 独立缓存 `reqwest::Client` | 按账号/代理维度隔离 |

> Apiary 关键代码位置：
> - `cmd/apiary-server/local_workers.go:265-278`：`buildProxyHTTPClient` 直接 `http.DefaultTransport.(*http.Transport).Clone()`
> - `internal/codexbridge/auth.go:223-229`：默认 `HTTPClient` 同样克隆 `http.DefaultTransport`
> - `internal/codexbridge/auth.go:241-266`：`ApplyClientHeaders` 写入 `originator: codex_cli_rs` 与 `User-Agent`
> - `internal/codexbridge/socket.go:93-100, 182-186`：`gorilla/websocket.Dialer` 复用 `tr.DialContext`/`tr.Proxy`

---

## 3. 实测 ClientHello 与官方基线逐字段对比

### 3.1 本机本地回环抓包汇总（无外网请求）

| 维度 | Apiary Go HTTP（默认 H2） | Apiary Go WS（`TLSClientConfig=nil`） | 官方 `codex-cli 0.155.0` WS（`rustls 0.23.36 + aws-lc-rs 1.16.2`） | 官方 `codex-cli 0.155.0` macOS HTTP（`native-tls`） |
| --- | --- | --- | --- | --- |
| **JA4** | `t13d1312h2_f57a46bbacb6_f50d94e863eb` | `t13d131100_f57a46bbacb6_f50d94e863eb` | `t13d101000_61a7ad8aa9b6_f9531d972513` | `t12d220700_0d4ca5d4ec72_3304d8368043` |
| **JA3** | `e69402f870ecf542b4f017b0ed32936a` | `20b279993ae2e137e62b9647c6d768fb` | `946dde0005c272f61f0f52ff7e081b7c` | `e4d448cdfe06dc1243c1eb026c74ac9a` |
| **ClientHello 长度** | 1529 B | 1511 B | 1465 B | 171 B |
| **最高版本** | TLS 1.3 (`0x0304`) | TLS 1.3 (`0x0304`) | TLS 1.3 (`0x0304`) | TLS 1.2 (`0x0303`) |
| **GREASE** | `false` | `false` | `false` | `false` |
| **ALPN** | **`[h2, http/1.1]`** | `[]` | **`[]`** | **`[]`** |
| **Cipher 数量** | 13 | 13 | **10** | 22 |
| **Cipher 特征** | 10 个 TLS 1.2 在前（含 4 个 CBC：`c009/c013/c00a/c014`），3 个 TLS 1.3 在后（`1301/1302/1303`），无 `0x00ff` SCSV | 同左 | **TLS 1.3 在最前且 AES-256 优先**（`1302, 1301, 1303`），后接 6 个 ECDHE-AEAD，**0 个 CBC**，末尾带 `0x00ff` SCSV | `0x00ff` SCSV 打头，全 TLS 1.2 |
| **Extensions 集合与顺序** | 12 个：`0(SNI), 11, 65281, 23, 18(SCT), 5, 10, 13, 50, 16(ALPN), 43, 51`；缺 `35(session_ticket)`、`45(psk_modes)` | 11 个（同左少 `16`） | 10 个：`35, 10, 11, 45, 51, 43, 5, 13, 23, 0(SNI)`；无 `65281` / `18` / `50`（`rustls 0.23.46+` 扩展顺序按连接随机化） | 7 个：`0, 10, 11, 13, 5, 18, 23` |
| **Supported Groups** | 5 个：`X25519MLKEM768(4588), X25519(29), P-256(23), P-384(24), P-521(25)` | 同左 | 4 个：`X25519MLKEM768(4588), X25519(29), P-256(23), P-384(24)`（无 `P-521`） | 3 个：`P-256, P-384, P-521` |
| **Key Shares** | `X25519MLKEM768(1216B), X25519(32B)` | 同左 | `X25519MLKEM768(1216B), X25519(32B)` | 无 |
| **Signature Algs** | 13 个（Go 1.27 前置 ML-DSA `0904-0906`，随后 `rsa_pss_rsae_sha256` 打头） | 同左 | 10 个（`ecdsa_secp384r1_sha384 (0x0503)` 打头；`rustls 0.23.46 + aws-lc-rs 1.18.1` 末尾追加 `0904-0906` 共 13 个） | 8 个经典 PKCS1/ECDSA |

### 3.2 Linux 生产环境官方 Codex HTTP 基线（来自 `codex-proxy-rs` `tests/transport/tls.rs`）

Apiary 生产部署在 Linux x86_64，与 `User-Agent: ... (Linux 6.8.0; x86_64)` 匹配的官方 HTTP 握手是 **vendored OpenSSL 3.x**（`official_linux_http_hello`）：

- **Cipher Suites（30 个）**：`[4866, 4867, 4865, 49196, 49200, 159, 52393, 52392, 52394, 49195, 49199, 158, 49188, 49192, 107, 49187, 49191, 103, 49162, 49172, 57, 49161, 49171, 51, 157, 156, 61, 60, 53, 47]`
- **Extensions（11 个）**：`[65281, 0, 11, 10, 35, 22, 23, 13, 43, 45, 51]`（`renegotiation_info` 第一、含 `encrypt_then_mac(22)`、无 ALPN）
- **Supported Groups（8 个）**：`[4588(X25519MLKEM768), 29(X25519), 23(P-256), 30(X448), 24(P-384), 25(P-521), 256(ffdhe2048), 257(ffdhe3072)]`
- **Key Shares**：`(4588, 1216), (29, 32)`
- **Signature Algs（26 个）**：`[2309, 2310, 2308, 1027, 1283, 1539, 2055, 2056, 2074, 2075, 2076, 2057, 2058, 2059, 2052, 2053, 2054, 1025, 1281, 1537, 771, 769, 770, 1026, 1282, 1538]`
- **ALPN**：`[]`（HTTP/1.1）

---

## 4. TLS 之外的 4 项线级指纹差异

1. **HTTP/2 `SETTINGS` 帧暴露与流重置风险**
   - Go `http.DefaultTransport` 对 `chatgpt.com` 协商 `h2` 后，会发送 Go `x/net/http2` 独有的 `SETTINGS`（`INITIAL_WINDOW_SIZE=4194304`, `MAX_HEADER_LIST_SIZE=10485760`）与 `WINDOW_UPDATE=1073741824`。
   - `magpie` 已实证：单条 HTTP/2 连接承载多个 Codex 流会被上游/边缘偶发 `INTERNAL_ERROR` / `PROTOCOL_ERROR` 中途断流，因此在 `internal/provider/codex_http1.go` 强制对 ChatGPT 后端走 HTTP/1.1 且 TLS Hello 不发 `h2`。
2. **WebSocket Upgrade 握手头顺序、大小写与压缩扩展**
   - `codex-proxy-rs`（`tests/transport/websocket/fingerprint.rs`）锁死了官方 `tungstenite` 发出的 **20 个全小写 Header 精确顺序**：
     `host`, `connection`, `upgrade`, `sec-websocket-version`, `sec-websocket-key`, `chatgpt-account-id`, `authorization`, `user-agent`, `originator`, `x-codex-installation-id`, `version`, `x-codex-beta-features`, `x-client-request-id`, `session-id`, `thread-id`, `x-codex-window-id`, `x-codex-turn-metadata`, `x-codex-routing-hint`, `openai-beta`, `sec-websocket-extensions`。
   - Apiary 使用 `gorilla/websocket`，在线路上会输出 `Title-Case` + 字典序头名，且 `EnableCompression: true` 发出的 `Sec-WebSocket-Extensions` 带有 `server_no_context_takeover; client_no_context_takeover`，与 `tungstenite` 的 `permessage-deflate; client_max_window_bits` 不同。
3. **JSON Key 序列化顺序与请求体压缩**
   - `codex-proxy-rs` 启用 `serde_json` `preserve_order`，锁死 `response.create` 的字段顺序（`type`, `model`, `instructions`, `input`, `tools`, `tool_choice`, `parallel_tool_calls`, `reasoning`, `store`, `stream`, `include`, `prompt_cache_key`, `generate`, `client_metadata`, `request_country`），并固定 `zstd =0.14.5`（压缩级别 3）。
   - Apiary 在 `internal/codexbridge/socket.go:102-154` 将请求体反序列化进 `map[string]any` 再 `json.Marshal`，所有顶层键按字母重排（`type` 排到末尾）。
4. **WebSocket 大包续传分帧（Continuation Frames）与身份头**
   - `codex-proxy-rs` 对齐了官方 fork `tungstenite` 的分片续传与 `x-codex-installation-id` / `x-codex-routing-hint` / `x-codex-window-id` 等头。

---

## 5. Apiary 改造时的代码级坑点

1. **`socket.go` 对自定义 `DialTLSContext` 的静默降级保护**：
   - `internal/codexbridge/socket.go:98`：
     ```go
     if !ok || tr.DialTLSContext != nil || tr.DialTLS != nil || ... {
         return nil, nil
     }
     ```
   - 若仅给 `http.Transport` 挂 `uTLS` 的 `DialTLSContext` 而不修改 `socket.go`，会导致 **所有 Codex `/responses` 静默放弃 WebSocket、全部退回 HTTP**。
   - 正确做法：接入自定义 TLS 拨号器时，必须同步传给 `gorilla/websocket.Dialer.NetDialTLSContext`（`v1.5.3` 已原生支持），并把 HTTP 与 WS 分别绑定对应的 TLS Profile（Linux HTTP OpenSSL Profile / WS `rustls` Profile）。
2. **`uTLS` 与 HTTP/2 的兼容性**：
   - `uTLS` 与 Go 标准库 `net/http` 的 HTTP/2 自动升级耦合脆弱；正好官方 Codex 对 `chatgpt.com` 本身就走 **HTTP/1.1（`ALPN=[]`）**，禁用 `ForceAttemptHTTP2` 后用 `uTLS` 仅跑 HTTP/1.1 + WSS，反而既更像官方又更稳定。

---

## 6. 可行演进方案对比与建议

| 方案 | 改动范围 | 解决的问题 | 遗留差距 | 维护成本 |
| --- | --- | --- | --- | --- |
| **方案 1：纯 Go 禁 HTTP/2（最小改动）** | 仅改 `local_workers.go` / `codexbridge/auth.go` Transport 配置 | 消除 Go H2 指纹与 `INTERNAL_ERROR` 断流，对齐 HTTP/1.1 | 仍是 Go `crypto/tls` JA3/JA4；WS 握手头与 JSON 序未变 | 极低 |
| **方案 2：纯 Go + `uTLS` 双指纹 + 保序 JSON** | 引入 `refraction-networking/utls`，实现 Linux OpenSSL & `rustls 0.23` 两套 `ClientHelloSpec`；改造 `socket.go` 走 `NetDialTLSContext` + 保序结构体 | **消除 Go JA3/JA4 + H2 暴露**，与官方 TLS 握手字节级对齐，保持单 Go 二进制、零 CGO | `gorilla/websocket` 头大小写/顺序与 `permessage-deflate` 仍偏离 `tungstenite`；官方升级 `rustls`/`openssl` 需同步 spec | 中 |
| **方案 3：独立 Rust Codex Transport Sidecar** | 保留 Apiary 全部 Go 控制面/冷却/egressd/蓝绿部署；新增轻量 Rust transport 进程（锁定 `codex-proxy-rs` 同款 `reqwest`/`vendored openssl`/`rustls`/`aws-lc-rs`/`openai-oss-forks/tokio-tungstenite`），接管 `codex` worker 上游发包 | **TLS、HTTP/1.1、WS 握手头顺序/小写、`permessage-deflate`、Zstd level 3、大包分帧一次性 100% 与官方对齐**，可直接引入 `tls.rs` + `fingerprint.rs` CI 门禁 | 新增 Rust 构建链与一个本地 sidecar 进程生命周期（可复刻 `apiary-egressd` 模式） | 中高（一次性投入，长期跟随官方锁文件升级最省心） |

### 推荐推进顺序

1. **立即可做（P0）**：先落 **方案 1**（`codexbridge` 强制 HTTP/1.1、`ALPN=[]`），零风险且直接提升长流式稳定性。
2. **中长期防风控（二选一）**：
   - 如果希望保持 Apiary 纯 Go 单二进制、快速消除 80% 的边缘风控识别：**实施 方案 2（`uTLS` 双指纹 + `socket.go` `NetDialTLSContext` + 保序序列化）**，并补齐本地回环 `ClientHello` 单测锁定 JA4；
   - 如果后续号池规模继续扩大、或上游开始严查 WS 握手头顺序 / `permessage-deflate` / Zstd 线级细节：**实施 方案 3（轻量 Rust Codex Transport Sidecar）**，复用 `localWorkerManager` 现有的每账号 Unix Socket 契约无缝切换。
