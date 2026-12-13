# Apiary 技术方案与技术栈设计（终版）

> **项目名称**：Apiary  
> **文档定位**：Apiary 唯一工程真源（架构定界、技术栈、隔离与桥接设计、调度与安全护栏、Schema 与前端看板）  
> **更新日期**：2026-12-01  
> **关联背景**：[claude-subscription-pool-cloud-research-2026-12-01.md](./claude-subscription-pool-cloud-research-2026-12-01.md)

---

## 1. 架构定界与整体技术栈

### 1.1 系统边界（诚实定界，不做伪分布式）
- **Apiary 定位为单机高密度订阅隔离节点**：`volume_path`、Rootless Docker 与 `gvisor-tap-vsock` 强绑定单台 Linux x86_64 宿主机，**不设计伪多机共享存储**；
- **水平扩展方式**：由上层商业网关（如 `SubRouterAI`）聚合多台独立 Apiary 节点，单台 Apiary 节点专注做好「单机极高防封隔离 + 1× 额度真 CLI 桥接 + 本地精细调度」。

### 1.2 核心技术栈

| 层次 | 选型 | 选型理由 |
| --- | --- | --- |
| **控制面网关 (`apiary-server`)** | **Go 1.24+** · **Gin** · **`coder/websocket`** | 高并发 SSE 流式转发稳健，单静态二进制内嵌前端，与 SubRouterAI / Magpie 技术栈一致 |
| **独立网络守护进程 (`apiary-netd`)** | **Go 1.24+** · **`gvisor-tap-vsock`** · **`miekg/dns`** | 与 `apiary-server` 进程解耦：**网关重启或热升级不导致容器断网**；帧通道走每舱独立 Unix Socket 支持断线自动重连 |
| **出口代理层** | **Mihomo（分片多实例 / 动态路由）** | 按批分片运行轻量 Mihomo 实例（避免单点故障与全局配置重载切断全机活跃 SSE 流），配 watchdog 联动 `EgressGate.Close()` |
| **执行面桥接 (`apiary-worker`)** | **Go 1.24+** + 官方原版 `claude` 二进制（**`claudetui` 交互模式为主，`-p` 自动降级兜底**） | 对标 Magpie：`claudetui` 走 `cli` entrypoint 保持 **1× 订阅额度消耗**（避免 `-p`/`sdk-cli` 的 2× 额度翻倍损耗），边缘场景自动降级 `-p` 兜底 |
| **容器运行时** | **Rootless Docker**（私有 Socket）+ **Debian 13 Slim** | 无需 KVM，普通 Linux x86_64 VPS 可部署；cgroup v2 硬限额（CPU/内存/PIDs） |
| **按需登录池 (`Auth Pod`)** | **Xvfb + Chromium + x11vnc + websockify** | 仅加号/掉登录时按需拉起一次性容器，屏蔽 Linux Keyring 强制明文落盘至持久化卷，授权完即销毁 |
| **存储与状态** | **SQLite（WAL 模式，`modernc.org/sqlite` 纯 Go 无 CGO）** | 契合单机高密度节点定位，零外部依赖、保持 `CGO_ENABLED=0` 单静态二进制部署、读写分离 + 30 天滚动清理，宿主机 `APIARY_MASTER_KEY`（AES-256-GCM）加密敏感凭据 |
| **前端运营看板 (`web/`)** | **React 19 + TypeScript + Vite + Bun** · **Tailwind CSS v4 + shadcn/ui** · **TanStack Query + Recharts + `@novnc/novnc`** | 与主站技术栈一致，`go:embed` 打入 `apiary-server` 单二进制；支持 SSE 实时事件流与弹窗内嵌 noVNC 授权 |

---

## 2. 进程拓扑与权限模型

宿主机运行 **3 个独立 systemd 用户服务**（彻底解耦网关重启与网络平面）：

```text
[浏览器看板 / SubRouterAI] ──HTTPS/WS/SSE──▶ [Caddy / Nginx]
                                                   │
                                                   ▼
                                     ┌───────────────────────────┐
                                     │   apiary-server (Go)      │  ← 可随时灰度/重启，不影响容器网络
                                     │   • go:embed web/dist     │
                                     │   • Data Plane (/v1/*)    │
                                     │   • Admin API (/api/v1/*) │
                                     │   • Guard (L1 + L2 + L3)  │
                                     │   • Scheduler & Warmup    │
                                     │   • Hive & Auth 编排       │
                                     └──────┬─────────────┬──────┘
                                            │             │ 控制指令 / 内部调用 (Unix Socket)
                                            ▼             ▼
                   ┌──────────────────────────────┐   ┌───────────────────────────────┐
                   │   apiary-netd (独立常驻守护)   │   │  apiary-docker (Rootless)     │
                   │   • 每舱独立 gvisor-tap-vsock │   │  ├── Hive Pod #01..N          │
                   │   • 每舱独立帧 Unix Socket    │◀─▶│  │   • --network=none         │
                   │   • EgressGate (Fail-Closed) │   │  │   • PID1 建TAP→降权exec     │
                   │   • Watchdog 联动 Mihomo     │   │  │   • 只读挂载版本父目录      │
                   └──────────────┬───────────────┘   │  │   • apiary-worker (TUI/-p)  │
                                  ▼                   │  └── Auth Pod (临时拉起即毁)    │
                   ┌──────────────────────────────┐   └───────────────────────────────┘
                   │   Mihomo 分片实例池           │
                   │   (每实例承载 15–25 账号出口)  │
                   └──────────────────────────────┘
```

### 容器最小权限启动链（解决 `--network=none` + TAP 权限矛盾）
Hive Pod 严禁 `--privileged`，启动时仅授予 `/dev/net/tun` 设备访问与最小 `CAP_NET_ADMIN`：
1. **PID 1 初始化（`apiary-init`）**：在容器私有 netns 内调用 `ioctl(TUNSETIFF)` 创建 TAP 网卡、配置虚拟 IP/默认路由，并连接宿主机 bind-mount 的专属帧 Unix Socket（断线自动指数退避重连，支持 `apiary-netd` 重启自愈）；
2. **彻底降权**：完成网络桥接后，立即通过 `capset` 丢弃 `CAP_NET_ADMIN` 及全部特权、设置 `PR_SET_NO_NEW_PRIVS`，切换至该舱随机非 root 用户（UID/GID ≠ 0）；
3. **启动 Worker**：`exec apiary-worker`，后续拉起的所有官方 `claude` 子进程完全运行在无特权普通用户下（同时满足官方 CLI 禁止 UID 0 + `--dangerously-skip-permissions` 的硬约束）。

---

## 3. 核心子系统技术设计

### 3.1 宿主机帧级网络隔离面（`apiary-netd` + `internal/egress`）

- **全流量强接管**：容器无宿主机网卡，全部以太网帧经专属 Unix Socket 送入 `apiary-netd` 中对应的 `virtualnetwork.VirtualNetwork`。
- **EgressGate 白名单与 Fail-Closed**：
  - 仅放行经该账号绑定 Mihomo 节点的 IPv4 TCP；全部 DNS 经同一代理节点转为 DoH；
  - 默认阻断公网 UDP（含 WebRTC/QUIC）、IPv6、ICMP、元数据地址（`169.254.169.254`）与私网段直连；
  - Mihomo 分片实例健康 watchdog 或出口体检失败时，立即触发 `EgressGate.Close()`，绝不回退宿主机直连。
- **控制面入向通信**：统一通过每舱宿主机侧 bind-mount 的专用控制 Unix Socket（仅限宿主机回环控制面连接，避免走模拟以太网帧承载大流量 SSE 的额外拷贝开销）。
- **宿主机资源调优**：Mihomo 与 `apiary-netd` 强制 `LimitNOFILE >= 65536`。

### 3.2 官方二进制托管与安全热切换（`internal/runtime`）

- **按目标容器 ABI 拉取**：宿主机下载器显式指定目标容器镜像 ABI（`linux-x64` glibc / Debian 13，而非宿主机自身 ABI），下载官方发布包并校验 SHA-256。
- **父目录只读挂载（解决单文件 inode 无法热切换）**：
  - 宿主机存放 `/opt/apiary/runtimes/claude/<version>/claude`；
  - 容器只读挂载**版本父目录**：`-v /opt/apiary/runtimes/claude:/runtimes/claude:ro`；
  - `apiary-worker` 每次 spawn 官方进程时，按控制面下发的目标版本路径执行，实现**零重建容器的灰度验证、全量滚动切换与秒级回滚**。
- **更新与探测开关**：显式禁用官方 CLI 自动更新，但**不得**盲目设置 `CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC`（否则会破坏 `/usage` 额度读取）。

### 3.3 无头协议桥接 Worker（对标 Magpie `claudetui` 双引擎 + MCP 挂起）

统一 `ProviderDriver` 接口（`/v1/chat/completions` 在 `gateway` 层统一转为 canonical `MessagesRequest` / `ResponsesRequest`）：

```go
type ProviderDriver interface {
    Name() string // "claude_code" | "codex" | "gemini"
    HandleMessages(ctx context.Context, req *MessagesRequest, stream EventWriter) error
    HandleResponses(ctx context.Context, req *ResponsesRequest, stream EventWriter) error
    ProbeQuota(ctx context.Context) (*QuotaSnapshot, error)
    HealthCheck(ctx context.Context) error
}
```

#### `claude_code` 驱动核心设计（对标 Magpie）：
1. **双引擎自适应：主路径 `claudetui`（1× 额度）+ 兜底 `-p`**：
   - **主路径（`claudetui` 交互式 PTY 模式）**：通过 PTY 驱动官方交互式 `claude` 二进制，上报 `cli` entrypoint，**避免 `-p`（`sdk-cli`）的 2× 额度损耗**；启动后常驻 `idle` 池摊销冷启动准备耗时（`ReadyWait`）；
   - **自动降级路径（`claude -p`）**：遇到交互模式不兼容的边缘请求（如多模态图片粘贴失败 `unpasted`、或被上游识别为第三方 App System Prompt 拒绝 `thirdParty`）时，对该类会话自动临时切换 `-p` 兜底，保证请求成功率；
   - **客户端中断（HTTP 499）处理**：`claudetui` 模式下不依赖不可用的 `rewind`，而是对标 Magpie 切分/回溯 session 文件做 `branch`，确保后续重发仍能复用已缓存前缀。
2. **动态 stdio MCP 挂起透传与防泄漏治理**：
   - 外部调用方的 `tools[]` 由 `apiary-mcp-helper` 以 stdio MCP 暴露给官方 `claude`；`tools/call` 阻塞等待时向调用方返回 `tool_use`，下一轮带回 `tool_result` 后唤醒同一轮进程；
   - **严格防泄漏边界**：
     - `parkLongest = 5m`（超过 5 分钟未回传 `tool_result` 强制回收挂起进程）；
     - `parkedMost`（单舱最大挂起数，默认 8–12）+ `supersede`（同会话客户端压缩历史、替换首条消息并回传原批次结果时，回收旧挂起进程。保留开头的分支独立执行）；
     - **执行并发与挂起槽位分离**：账号并发拆分为 `active_concurrency`（默认 `2–3`）与 `parked_slots`（默认 `8–12`），挂起等待期间释放执行槽，收到 `tool_result` 唤醒时重新申请执行槽。
3. **凭据防窃取与沙箱加固**：
   - 官方 CLI 默认使用 `--tools ""`。客户端显式声明并允许搜索时，仅启用 `--tools WebSearch`。两种模式都使用 `--strict-mcp-config` 和 `--setting-sources ""`，交互模式限制允许调用的工具，`-p` 使用 `--dangerously-skip-permissions`（严禁以 UID 0 运行）。
   - 每次运行分配**独立空临时 `cwd`**（绝非 `$HOME` 或 `~/.claude`），禁止加载任何 `hooks` 或 `CLAUDE.md`；对租户工具名做防冲突映射与校验。
4. **并发文件锁与签名思考块**：
   - 严格兼容 `proper-lockfile` 的 `mkdir` 锁与定时 `Chtimes` 续租；支持透传签名 `thinking` / `redacted_thinking` 块。

### 3.4 独立按需登录池（`internal/authpool`）

- **凭据落盘与 Keyring 屏蔽**：Auth Pod 启动时显式清空/屏蔽 `DBUS_SESSION_BUS_ADDRESS`、不安装 `gnome-keyring`/`libsecret`，强制官方登录态明文落盘至持久化卷的 `~/.claude/.credentials.json`。
- **UID 与路径强一致**：Auth Pod 动态复用目标 Hive Pod 相同的非 root `linux_user` / UID、`$HOME` 与 `CLAUDE_CONFIG_DIR`，确保交接后 `proper-lockfile` 与文件权限完全一致。
- **卷读写互斥**：创建 Auth Session 前，编排器先将对应 Hive Pod 切为 `DRAINING` → 排空/停止 `claude` 进程后再挂载卷启动 Auth Pod；宿主机重启时根据 `auth_sessions` 表自动清理残留孤儿登录容器。

### 3.5 智能调度引擎（对标 Magpie 窗口经济学）

1. **Seat 实时画像**：
   - 被动实时学习（`Learns`）：从官方流式事件（`rate_limit_event`）与响应头（`x-codex-*`）实时更新额度与重置时间；
   - 临近耗尽加速探测（`NearOut`）：平时 5–15 分钟查一次，接近上限时切为每 1 分钟高频探测（且避免使用会意外激活未开启窗口的探针）；
   - 维护 1 小时半衰期衰减的 `Tokens` 热度与衰减 `TTFT`/`TPS`。
2. **粘性路由与 Tool-Call 强绑定**：
   - **Tool-Call 唤醒优先**：携带 `tool_result` 唤醒挂起 MCP 进程时，**强绑定原 Pod**（即使原 Pod 处于软冷却，只要未断网/未 401 仍允许完成当前挂起 turn；排队超时返回 429 并保留挂起调用，原 Pod 失联时仅允许携带完整调用历史和整批结果的请求在健康 Pod 上冷启动重建）；
   - **同会话并发竞争处理**：对同一 `session_id` 并发到达的侧边请求/重试，Worker 内实现队列等待或 session `branch`，防止盲目新建进程击穿 Prompt Cache。
3. **可插拔策略与窗口预热防风控**：
   - 支持 `Smart`（默认：临期额度优先 `Soon`/`WeekLow` + `Pace` 速率均衡）、`Drain`（逐号烧干最大化 Cache）、`Pace`、`LeastUsed`、`Fastest`、`Weight`、`InOrder`；
   - **Window Warm-up（防批量风控版）**：开启预热的账号在窗口重置后，强制叠加 **1–25 分钟随机抖动 + 仅在账号本地 `TZ` 活跃时段触发 + 多样化自然短句 + 全局预热限速**，且对已报周限/冷却的账号严禁重复预热。
4. **模型族级精准冷却与防静默降级**：
   - 归一化模型族（`opus` / `sonnet` / `haiku` / `fable` / `mythos` 及 `[1m]` 后缀），按账号绑定 `TZ` 解析无时区重置文案与跨年边界；
   - **仅冷却受限模型族**，同账号其他模型族照常服务；**严禁跨模型族静默降级**（全池 Opus 冷却时直接返回 429/503，绝不拿 Sonnet 顶替）；
   - 默认在窗口达 100% 时硬熔断，防止穿透 Extra Usage。

### 3.6 前置内容安全护栏（`internal/guard`）

- **L1 极速规则层（同步，`< 5ms`）**：`gzip` 解压 + 零宽字符归一化，全字段扫描工具名/描述、正文与 `tool_calls` 参数；硬拦截明确攻击载荷（返回 400 `content_policy_violation`），软告警记录 `request_id`。
- **L2 纯文本同步语义裁判（加固版）**：
  - 针对末尾为新 `user` 纯文本的请求，采用**首尾拼接采样（前 1,000 + 后 500 字）**防长文本尾部绕过，并对 `system`/`instructions` 做哈希缓存抽检；跳过 `tool_result` 循环；
  - 独立按量付费低价模型（关闭 reasoning，仅输出 `ALLOW`/`BLOCK`），10 分钟 SHA-256 缓存 + `3s` 超时 fail-open；
  - **熔断器 + Shadow Mode**：连续失败/超时 N 次自动短时降级直通（防 3s 阻塞雪崩）；支持在看板一键开启 **Shadow Mode（仅记录不拦截）** 灰度校准误杀率。
- **L3 联动防连坐与反蒸馏**：
  - `400 content_policy_violation` / `safety_violations` **严禁切号重试**；
  - 响应侧监听拒答信号与上游安全拒绝；旁路统计单轮占比与 Prompt SimHash 聚簇，生成租户异常风险分并支持一键封禁。

---

## 4. 蜂箱状态机与数据库 Schema

### 4.1 完整状态机
`PROVISIONING` → `NEED_AUTH` → `PROBE_EGRESS` → `READY`  
运行态流转支持：`READY` ↔ `DRAINING`（优雅排水，换机/升级/休眠前等待存量流完成）→ `SLEEPING` / `PAUSED`；异常态区分 `RESTING`（短时过载退避）、`COOLDOWN`（额度窗口冷却）、`EGRESS_ERR`（出口体检失败断网）、`AUTH_EXPIRED`（凭据失效）、`BANNED`（封禁待一键换机）。

### 4.2 核心表设计（SQLite WAL）

| 表名 | 核心字段 | 用途 |
| --- | --- | --- |
| `egress_nodes` | `id`, `name`, `shard_id`, `protocol`, `encrypted_config`, `last_ip`, `country`, `timezone`, `lang`, `latency_ms`, `status`, `tainted_providers_json`, `last_probe_at` | 出口节点管理、分片归属与**IP 污染标记**（防换机复用脏 IP） |
| `hive_accounts` | `id`, `provider`, `label`, `email`, `status`, `egress_node_id`, `runtime_version`, `max_active_concurrency`, `max_parked_slots`, `quota_5h_used_pct`, `quota_7d_used_pct`, `reset_5h_at`, `reset_7d_at`, `family_limits_json`, `cooldown_until`, `warmup_enabled`, `last_warmed_at`, `volume_path` | 蜂箱核心状态机、双配额上限、模型族冷却与统一已用百分比口径 |
| `hive_identities` | `account_id`, `generation`, `hostname`, `container_uuid`, `guest_mac`, `gateway_mac`, `linux_user`, `linux_uid`, `tz`, `lang`, `created_at` | 持久化随机真实化机器身份，换机递增 `generation` |
| `runtime_versions` | `id`, `provider`, `version`, `abi`, `sha256`, `binary_path`, `status` (`STAGED`/`CANARY`/`ACTIVE`/`DEPRECATED`), `created_at` | 官方 CLI 版本托管、灰度测试舱与一键回滚 |
| `auth_sessions` | `id`, `account_id`, `container_id`, `status`, `expires_at`, `created_at` | 跟踪临时 Auth Pod，宿主机重启自动回收孤儿登录容器 |
| `gateway_keys` | `id`, `name`, `key_hash`, `key_prefix`, `allowed_providers`, `rpm_limit`, `concurrency_limit`, `risk_score`, `status` | 下发给 SubRouterAI / 调用方的网关凭证与风控分 |
| `guard_events` | `id`, `request_id`, `gateway_key_id`, `account_id`, `model`, `layer`, `action`, `shadow`, `rule`, `latency_ms`, `created_at` | 安全拦截、Shadow 记录与上游拒答溯源日志 |
| `audit_logs` | `id`, `actor`, `target_type`, `target_id`, `action`, `before_state`, `after_state`, `detail_json`, `created_at` | 全部状态流转、换机、授权与配置变更审计 |
| `usage_rollups` | `bucket_hour`, `account_id`, `gateway_key_id`, `provider`, `model`（**复合唯一索引**）, `requests`, `input_tokens`, `output_tokens`, `cache_creation_tokens`, `cache_read_tokens`, `error_400_safety`, `error_401`, `error_429`, `error_529`, `avg_ttft_ms` | 看板聚合统计、缓存命中率与错误细分 |

---

## 5. 前端运营看板设计（`web/`）

采用 **React 19 + TypeScript + Vite + Bun · Tailwind CSS v4 + shadcn/ui · TanStack Query + Recharts + `@novnc/novnc`**，经 `go:embed` 内嵌进 `apiary-server`：

1. **总览看板（`/overview`）**：可用/排水/休眠/冷却蜂箱分布、总 5h/7d 剩余容量、实时执行并发与挂起槽位、Cache 命中率与 TTFT 曲线、SSE 实时告警流（支持 `Last-Event-ID` 断线补推）。
2. **蜂箱与账号管理（`/hives`）**：
   - 多维筛选 + **批量操作**（批量测活、批量休眠/唤醒、批量滚动切换 CLI 版本）；
   - 单舱详情与操作：**优雅排水（Drain）**、弹窗内嵌 noVNC **按需登录/重新授权**、刷新额度、查看模型族冷却状态、**一键换机（自动过滤 `tainted` 脏 IP）**、查看 `claudetui` 进程池（PID/State/RSS）与实时日志。
3. **出口代理池（`/egress`）**：导入订阅/静态住宅节点、查看分片归属、多号共 IP 告警、`tainted` 污染 IP 标识、一键批量体检与 Fail-Closed 门控状态。
4. **网关接入与调度策略（`/gateway`）**：Gateway Keys 管理（兼容 `Authorization: Bearer` 与 `x-api-key`）、策略切换（`Smart`/`Drain`/`Pace`/`Fastest`）、粘性 TTL、双并发上限、**Window Warm-up 随机抖动区间与活跃时段配置**、Extra Usage 熔断开关。
5. **安全护栏与风控审计（`/guard`）**：
   - L1 规则热更新；L2 语义裁判配置 + **Shadow Mode 开关 + 熔断器状态**；
   - **L3 反蒸馏异常评分榜**（展示高单轮占比/SimHash 高聚簇租户 Key 并支持一键限速/封禁）；
   - 按 `request_id` 检索拦截与上游拒答审计流。
6. **运行时版本管理（`/runtimes`）**：查看宿主机托管的官方二进制（ABI/SHA-256），支持指定测试舱灰度验证 → 优雅排水滚动升级 → 一键回滚。
7. **系统与自愈监控（`/system`）**：宿主机 CPU/内存/磁盘/cgroup 状态、`apiary-netd` 与 Mihomo 分片健康度、**孤儿容器与残留 `proper-lockfile` 锁一键自愈扫描**、数据库备份与告警 Webhook（飞书/TG/企微）。

---

## 6. 修正后的容量模型与 API 契约要点

### 6.1 务实单机容量估算（8C32G Linux x86_64 VPS）
- 宿主机 `apiary-server` + `apiary-netd` + Mihomo 分片池：约 `1.0–1.8 GB`；
- 单个活跃 Hive Pod（无头 `apiary-worker` + 官方 `claude` 原生二进制，每舱 `idleMost = 2–3`）：约 **`600 MB–1.0 GB`**；
- 单个空闲休眠 Hive Pod（回收 `claude` 进程，仅留轻量 Worker）：`< 35 MB`；
- **8C32G 建议承载上限**：
  - 同时活跃并发舱：**`25–35` 个**（预留安全内存余量，杜绝 OOM）；
  - 结合空闲回收机制：单机总托管 **`80–100` 个独立账号**。

### 6.2 数据面 API 契约细节
- 同时兼容 `Authorization: Bearer <key>` 与 `x-api-key: <key>`；
- HTTP SSE 等待响应头和首批有效事件时，在第 3 秒及之后每 5 秒保活。开始转发后，静默时每 15 秒在完整事件之间发送注释心跳（`: keepalive\n\n`）。连续静默 30 分钟后按当前协议发送 `upstream_timeout` 并记录 504。
- 严格传播客户端 499 取消至 Worker 触发 session `branch` 回收执行槽，防止僵尸生成浪费额度。

---

## 7. 研发里程碑

| 阶段 | 核心交付物 | 验收标准 |
| --- | --- | --- |
| **M1 · 隔离与出口底座** | `apiary-netd`（帧 Unix Socket 重连 + `EgressGate`）+ Mihomo 分片与 watchdog + `apiary-init`（建 TAP → 降权 `exec`）+ `identity` + `hive`（Rootless Docker + 一键换机） | `apiary-server` 重启不导致容器断网；断代理 100% Fail-Closed；UDP/IPv6/内网直连全阻断；单机并发稳定拉起 20+ 独立身份舱 |
| **M2 · `claudetui` 双引擎桥接与网关** | `apiary-worker`（`claudetui` 主路径 + `-p` 兜底 + MCP 挂起 + 双并发槽 + `parkLongest`/`supersede`）+ 父目录只读挂载 + `scheduler`（窗口经济学 + 模型族冷却）+ `guard`（L1/L2 熔断与 Shadow Mode） | Cursor / Claude Code 经 `/v1/messages` 无损完成多轮 Tool Calling 与 1h Cache 复用；实测 1× 额度消耗；400 安全拒绝不重试换号；Tool-Call 唤醒不串 Pod |
| **M3 · 按需登录池与前端看板** | `authpool`（屏蔽 Keyring + 卷互斥 + 孤儿回收）+ `web/` 7 大模块（内嵌 noVNC、Drain 排水、Shadow Mode、L3 异常榜、批量操作、孤儿自愈） | 管理员全程在浏览器完成加号 OAuth 授权、灰度升级 CLI、一键换机与安全溯源 |
| **M4 · 多订阅扩展与压测** | 接入 `codex` / `gemini` `ProviderDriver`、Window Warm-up 防风控调度、8C32G 30 活跃舱持续压测 | 多订阅统一调度稳定运行，无进程/内存/锁泄漏，OOM 零发生 |
