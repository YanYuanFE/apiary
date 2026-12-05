# Apiary：大规模防连坐云端多订阅隔离号池架构设计

> **项目名称**：Apiary（每个订阅账号 = 一座独立隔离的“蜂箱” Pod，互不污染、统一对外产出标准 API）  
> **文档性质**：目标架构设计方案（一步到位采用无 KVM 帧级强隔离 + 真官方客户端协议桥接）  
> **更新日期**：2026-12-01  
> **适用范围**：首发支持 **Claude Pro/Max 订阅号池**，底层抽象按多 Provider 扩展设计，后续可平滑接入 Codex、Gemini 及其他订阅制客户端。

---

## 1. 设计目标与核心原则

Apiary 要解决的核心问题是：**如何在云端大规模托管多订阅账号并对外提供标准 API，同时最大限度规避上游的客户端特征检测、网络泄露关联、跨号连坐封禁以及恶意租户牵连。**

系统遵循 5 条硬性设计原则：

1. **真官方客户端驱动，绝不裸重放 OAuth Token**  
   上游不直接拿 OAuth 凭据拼 HTTP 请求，而是运行官方原版二进制（首发为官方 `claude` CLI），完整保留官方 Agent 身份、TLS 特征、Prompt Cache 行为与文件锁协议。
2. **容器无宿主网卡，帧级 Fail-Closed 强隔离**  
   不依赖弱约束的 `HTTP_PROXY`/`HTTPS_PROXY` 环境变量；每个账号容器运行在 `--network=none` 模式下，仅通过进程管道向宿主机 `gvisor-tap-vsock` 用户态协议栈收发以太网帧。所有流量由宿主机 `EgressGate` 强接管至专属代理节点，封死 UDP/IPv6/ICMP/内网直连，代理异常或自检未通过时**绝对断网、无直连回退**。
3. **1 账号 = 1 蜂箱（独立身份 + 独立出口 + 独立凭据卷）**  
   每个订阅账号拥有独立的持久化机器身份（真实化随机 `hostname`、`machine-id`、`MAC`、网关 `MAC`、与出口 IP 同步的 `TZ`/`LANG`）和独立的静态/住宅代理出口，彻底切断跨号关联。
4. **标准 API 无损透传（支持任意 Tool Calling 与 1h Prompt Cache）**  
   通过动态 stdio MCP 挂起桥接将外部调用方的 `tools[]` 无损透传给官方 CLI，并对长驻进程做 1 小时保活与 499 Rewind，对外提供标准 `/v1/messages`、`/v1/chat/completions` 与 `/v1/responses`。
5. **前置安全护栏与防连坐熔断**  
   在流量进入号池前完成规则 + 纯文本同步语义拦截；安全策略拒绝（400）严禁重试换号，避免单个恶意请求轮流污染多个账号。

---

## 2. 总体架构

```text
                外部调用方（SubRouterAI / Cursor / Claude Code / OpenCode / SDK）
                                          │
                  标准 /v1/messages · /v1/chat/completions · /v1/responses
                                          ▼
┌───────────────────────────────────────────────────────────────────────────────────┐
│  Layer 1 · Apiary Gateway & Control Plane（控制面 · Go）                           │
│  ┌──────────────────────┐  ┌──────────────────────────┐  ┌─────────────────────┐  │
│  │ 前置安全护栏 (Guard)  │  │ 号池调度器 (Scheduler)    │  │ 蜂箱编排与生命周期   │  │
│  │ • gzip 解压/归一化   │  │ • 5h/7d 窗口额度感知      │  │ • 蜂箱创建/休眠/唤醒 │  │
│  │ • L1 硬规则/软告警   │  │ • 会话粘性 (Sticky)       │  │ • 一键换机/身份轮换  │  │
│  │ • L2 同步语义裁判    │  │ • 单号并发上限 & 429 冷却 │  │ • 出口健康探针       │  │
│  │ • 400 禁止切号重试   │  │ • 按 Provider 策略轮换    │  │ • 按需浏览器登录池   │  │
│  └──────────────────────┘  └──────────────────────────┘  └─────────────────────┘  │
└─────────────────────────────────────────┬─────────────────────────────────────────┘
                                          │ 宿主机回环 / 内部 Unix Socket 转发
                                          ▼
┌───────────────────────────────────────────────────────────────────────────────────┐
│  Layer 2 · Hive Worker Pods（执行面 · 无 KVM Rootless Docker 容器群）              │
│                                                                                   │
│   ┌───────────────────────────┐   ┌───────────────────────────┐                   │
│   │ Hive Pod #01 (Claude 01)  │   │ Hive Pod #02 (Claude 02)  │   ... (扩展至     │
│   │ • --network=none          │   │ • --network=none          │    Codex/Gemini)  │
│   │ • 独立真实化身份 & TZ      │   │ • 独立真实化身份 & TZ      │                   │
│   │ • 持久化 ~/.claude 卷     │   │ • 持久化 ~/.claude 卷     │                   │
│   │ • 无头 Bridge Worker      │   │ • 无头 Bridge Worker      │                   │
│   │   - 官方原版 claude CLI   │   │   - 官方原版 claude CLI   │                   │
│   │   - 动态 MCP 挂起透传     │   │   - 动态 MCP 挂起透传     │                   │
│   │   - 1h Cache 进程保活     │   │   - 1h Cache 进程保活     │                   │
│   └─────────────┬─────────────┘   └─────────────┬─────────────┘                   │
│                 │ Ethernet Frames (pipe/TAP)    │ Ethernet Frames (pipe/TAP)      │
└─────────────────┼───────────────────────────────┼─────────────────────────────────┘
                  ▼                               ▼
┌───────────────────────────────────────────────────────────────────────────────────┐
│  Layer 3 · Host Network Isolation & Egress Plane（宿主机网络隔离面）               │
│  ┌───────────────────────────────────────┐  ┌──────────────────────────────────┐  │
│  │ gvisor-tap-vsock 用户态协议栈（每舱独立）│  │ 宿主机 Mihomo 核心 & 独立出口池   │  │
│  │ • 独立虚拟子网 & 随机网关 MAC          │─▶│ • 每账号独立 Unix Socket / 端口  │  │
│  │ • EgressGate：仅放行 TCP + DoH        │  │ • 1 账号 = 1 独立静态住宅代理 IP │  │
│  │ • 阻断 UDP / IPv6 / ICMP / 内网直连   │  │ • 节点失效即 Fail-Closed 阻断     │  │
│  │ • 无直连回退（Fail-Closed）           │  │ • 代理凭据永不进入容器            │  │
│  └───────────────────────────────────────┘  └──────────────────────────────────┘  │
└───────────────────────────────────────────────────────────────────────────────────┘
```

---

## 3. 核心子系统详细设计

### 3.1 宿主机帧级网络隔离面（借鉴 Claude-Cage `containerenv` + `account_egress`）

彻底抛弃容易泄露的 `HTTP_PROXY` 环境变量方案，把全部网络策略收口在**容器外部（宿主机侧）**：

1. **无 KVM Rootless 容器引擎**：
   - 宿主机运行独立的 rootless Docker 引擎（私有 socket 与独立 `DOCKER_CONFIG`，不污染系统 Docker），不要求服务器具备 KVM；
   - 容器启动参数严禁 `--privileged`、宿主网络、宿主 PID 或 Docker socket 挂载；强制 `--network=none`。
2. **帧级以太网管道（`gvisor-tap-vsock`）**：
   - 每个 Hive Pod 内部只创建一个虚拟 TAP 网卡，通过标准进程管道（4 字节大端长度 + 以太网帧）与宿主机上专属的 `gvisor-tap-vsock` `VirtualNetwork` 实例通信；
   - 容器内即便拿到 root 权限，也无法看到宿主机物理网卡或修改外层路由。
3. **EgressGate 单号强门控**：
   - 每个账号绑定宿主机 Mihomo 上的一个独立出口节点（参考 `Claude-Cage/internal/cage/account_egress.go` 的 `nodeListeners` 模式，为每个节点建立独立受保护的监听通道）；
   - **协议白名单**：仅放行经绑定代理的 IPv4 TCP；所有 DNS 请求在 `gvisor-tap-vsock` 层拦截并经**同一代理节点转为 DoH**；
   - **默认阻断**：公网 UDP（含 QUIC/WebRTC）、IPv6、ICMP、云厂商元数据地址（`169.254.169.254`）、宿主机回环及内网段直连全部阻断；
   - **Fail-Closed**：出口节点离线、配置变更、或周期性出口体检（IP 归属/纯净度/DNS 一致性）失败时，立即关闭该舱的 `EgressGate` 闸门，**绝不回退到宿主机直连或漂移到其他账号的 IP**。
   - **控制面反向入口**：控制面通过 `VirtualNetwork.DialContextTCP` 主动连接容器内部监听端口（只监听宿主机回环），容器无法反向扫描宿主机。

---

### 3.2 持久化机器身份与「一键换机」（借鉴 Claude-Cage `guest-identity`）

每个 Hive Pod 创建时由 `crypto/rand` 生成一套持久化身份记录（存放在宿主机元数据中，随容器重启保持稳定，防止设备标识漂移触发风控）：

| 身份维度 | 生成与隔离策略 |
| --- | --- |
| **Hostname** | 剔除 `apiary-`/`docker-`/`cage-` 等特征前缀；从真实 PC/主板型号库（联想/戴尔/惠普/华擎）或 `DESKTOP-`/`LAPTOP-` 样式随机生成（最长 15 字符） |
| **`/etc/machine-id`** | 基础镜像中清空 `/etc/machine-id` 与 D-Bus machine-id，容器首次启动由独立随机 `container_uuid` 初始化 |
| **MAC & 网关 MAC** | 每个容器分配独立随机本地单播 MAC 与独立虚拟网关 MAC，不使用固定三字节 OUI 前缀 |
| **Linux 工作用户** | 避免 `root`/`claude`/`app` 等统一特征名，按常见人名 + 两位数字随机生成（如 `alex73`） |
| **时区与语言（TZ/LANG）** | 根据该账号绑定静态出口 IP 的地理位置自动同步 `TZ` 与 `LANG`，避免“美区 IP + 东八区”穿帮 |

**一键换机（Account Reset / Re-provision）**：
- 当某个订阅账号被封禁、弃用或需更换新号时，执行原子换机流程：
  1. 停止旧 Hive Pod，将旧凭据卷归档至只读冷目录（不直接复用旧目录）；
  2. 为新号重新抽取全新机器身份（`hostname`、`container_uuid`、`MAC`、网关 `MAC`、工作用户名）；
  3. 绑定一个未污染的新静态出口节点并同步 `TZ`/`LANG`；
  4. 从干净基础镜像重建新 Pod，验证出口体检通过后再开放接入调度。

---

### 3.3 无头协议桥接 Worker（借鉴 Magpie `claude_subscription` + `claudebridge`）

Hive Pod 内部不装任何 GUI（无 Chromium、无 Claude Desktop、无 code-server、无 VNC），只跑一个极简 Go Worker + 官方原版 CLI：

1. **官方二进制托管与保鲜**（参考 `magpie/internal/claudecode`）：
   - 由宿主机统一从官方发布源下载并校验 SHA-256，以**只读绑定挂载**的方式共享给所有 Hive Pod，避免几十个容器重复下载或版本漂移，并支持灰度升级与秒级回滚。
2. **动态 stdio MCP 挂起桥接**（参考 `magpie/internal/claudebridge/mcp.go`）：
   - 收到外部请求携带的 `tools[]` 后，Worker 动态启动一个轻量 stdio MCP helper 并交给官方 `claude` 进程；
   - `claude` 决定调用工具时，MCP helper 阻塞等待，Worker 立刻将 `tool_use` 以标准 SSE/JSON 返回给调用方；
   - 调用方下一轮请求送回 `tool_result` 时，Worker 唤醒同一个被挂起的 `claude` 进程继续生成。
   - **安全红利**：工具执行全部回调给调用方本地，云端容器内彻底禁用原生 `Bash` / 本地文件读写工具，**从根源上杜绝租户通过 Prompt 注入执行 `cat ~/.claude` 窃取订阅凭据**。
3. **进程保活、缓存对齐与 499 撤回**（参考 `magpie/internal/gateway/claude_subscription.go`）：
   - 对话结束后将 `claude` 进程保留在 Pod 内存 `idle` 池中（最长 1 小时，对齐 Anthropic 1h Prompt Cache TTL），下轮仅投喂新增用户消息，最大化缓存命中率；
   - 客户端中断（HTTP 499）时通知 `claude` 进程 rewind 到本轮之前，保留已缓存前缀；
   - 空闲超过窗口阈值后自动回收 `claude` 进程，仅保留极轻的 Worker 进程与磁盘凭据卷，释放内存。
4. **并发文件锁与签名推理块**（参考 `magpie/internal/claudelock` & `claudeseal`）：
   - 严格兼容 `proper-lockfile` 的 `mkdir` 目录锁与续租机制，避免 OAuth 刷新与设置保存并发写坏凭据；
   - 支持无损透传 Claude 签名 `thinking` / `redacted_thinking` 块。
5. **多订阅 Provider 扩展抽象**：
   - 将桥接层抽象为统一 `ProviderWorker` 接口（`HandleMessages` / `HandleResponses` / `ProbeQuota` / `HealthCheck`）：
     - `claude_code`：官方 `claude` CLI + stdio MCP 挂起桥接（首发）；
     - `codex`：Codex 订阅桥接（复用相同容器隔离与出口体系）；
     - `gemini` / 其他：按需接入对应官方 CLI 或受控代理驱动。

---

### 3.4 独立按需登录池（On-Demand Auth Pool）

账号平时运行在无头 Hive Pod 中不占浏览器内存；仅在**新增账号**或**OAuth 登录态失效**时触发按需登录：

1. 控制面临时拉起一个带 `Xvfb + Chromium + x11vnc/noVNC` 的一次性登录容器；
2. 该登录容器复用目标账号的**专属 `EgressGate` 出口节点**与同步后的 `TZ`/`LANG`（保证授权 IP 与日常调用 IP 完全一致）；
3. 运营人员在管理后台通过带鉴权的 WebSocket noVNC 完成 OAuth 登录；
4. 授权完成、凭据落盘写入该账号的持久化数据卷后，**立即销毁登录容器**，内存归零。

---

### 3.5 号池调度与前置安全护栏（Control Plane）

#### A. 智能调度（衔接 SubRouterAI / sub2api 思路）
- **会话粘性（Sticky Routing）**：同一 `session_id` / `user_id + project` 优先绑定同一健康 Hive Pod，既提升 1h Prompt Cache 命中率，又保持接近真实单人行为模式；
- **多维打分选路**：综合 `5h/7d 剩余额度`、`当前活跃并发数（单号建议上限 2–3）`、`出口健康分` 与 `最后使用时间` 选路；
- **精确故障与冷却分类**：
  - 明确 5h/7d 窗口耗尽（429 / usage exhausted）→ 标记冷却至预计重置时间，平滑切换至池内其他健康号；
  - 上游临时过载（529 / 503）→ 短暂退避，不误判为额度耗尽；
  - 凭据失效（401 / auth revoked）→ 摘除调度并告警，等待按需登录池重新授权。

#### B. 前置内容安全护栏（防恶意用户连累整批订阅号）
1. **L1 极速规则层（同步，`< 5ms`）**：
   - 支持 `Content-Encoding: gzip` 解压检测与零宽字符归一化；
   - 全字段扫描 `tools[].name/description`、`messages`、`input`、`instructions`、`tool_calls` 入参与 `tool_result`；
   - 区分**硬拦截**（反弹 Shell、Webshell、渗透/C2/免杀命令，直接返回 HTTP 400 `content_policy_violation`）与**软告警**（模糊安全词汇仅带 `request_id` 记日志溯源）。
2. **L2 纯文本同步语义裁判（堵住无特征词自然语言攻击）**：
   - 仅当**最后一条消息为新的 `user` 纯文本**（≥ 8 字符，截断前 1,500 字，自动忽略图片与 `tool_result`）时同步调用独立的**按量付费低价小模型**（关闭 reasoning，仅输出 `ALLOW` / `BLOCK`，绝对不走自身订阅号池）；
   - **跳过 Agent 工具循环**（末尾为 `tool` / `function_call_output` 直接 0ms 放行）；
   - **10 分钟 SHA-256 内存缓存 + 超时 fail-open**（如 `3s` 超时放行并记告警，避免外部裁判抖动拖垮业务）。
3. **L3 反连坐联动与反蒸馏旁路**：
   - **禁止安全违规切号重试**：收到 `content_policy_violation` 或上游 `safety_violations` 直接透传 400 给调用方，绝不切换 Hive Pod 重试；
   - **响应侧拒答监测**：监听上游 4xx `safety_violations` 与模型高频拒答信号，按 `request_id` 关联用户，24 小时内累计触发超阈值自动踢出订阅号池；
   - **异步反蒸馏分析**：旁路统计单轮占比、Prompt SimHash 同质化聚簇、请求间隔方差与多 Key 协同并发，识别批量刷题/合成数据蒸馏行为。

---

## 4. 建议代码仓库结构（`Apiary/`）

```text
Apiary/
├── cmd/
│   ├── apiary-server/        # 宿主机控制面（网关、调度、护栏、容器编排、EgressGate）
│   ├── apiary-worker/        # 运行在 Hive Pod 内的极简无头桥接进程
│   └── apiary-mcp-helper/    # 动态 stdio MCP 挂起辅助二进制
├── internal/
│   ├── gateway/              # 标准 /v1/messages、/v1/chat/completions、/v1/responses 入口
│   ├── guard/                # L1 规则引擎 + L2 同步语义裁判 + 响应安全/拒答监测
│   ├── scheduler/            # 5h/7d 额度感知、会话粘性、并发控制与 429 冷却
│   ├── hive/                 # Rootless Docker 生命周期管理、休眠/唤醒、一键换机
│   ├── identity/             # 持久化机器身份生成器（1593 真实 PC 型号库、MAC、UUID、TZ）
│   ├── netstack/             # gvisor-tap-vsock 帧级虚拟网络 + EgressGate（Fail-Closed）
│   ├── egress/               # 宿主机 Mihomo 管控、单号独立出口、出口体检探针
│   ├── provider/             # 多订阅抽象（claude_code / codex / gemini）
│   │   └── claudecode/       # 官方二进制管理、claudelock、MCP 挂起桥接、1h Cache 保活
│   ├── authpool/             # 按需拉起的 Xvfb + Chromium + noVNC 一次性登录容器管理
│   └── store/                # PostgreSQL / SQLite 元数据（账号、蜂箱身份、出口绑定、风控分）
├── deploy/
│   ├── Dockerfile.hive       # 极简无头 Debian 13 + apiary-worker 镜像
│   ├── Dockerfile.auth       # 按需登录池 Chromium + noVNC 镜像
│   └── systemd/              # 独立 rootless Docker 与 apiary-server 用户服务单元
└── docs/
    └── claude-subscription-pool-cloud-research-2026-12-01.md
```

---

## 5. 宿主机前提与资源测算

### 5.1 服务器基础设施要求
- **必须部署在普通 Linux x86_64 VPS**（不适用于 Railway 等受限 PaaS，因为需要 rootless 用户命名空间、cgroup v2 与 `/dev/net/tun`）：
  - Linux x86_64、cgroup v2、systemd 用户服务（`Delegate=cpu memory pids`）；
  - 普通用户具备至少 65,536 个 subordinate UID/GID（`newuidmap`/`newgidmap`）以及 `/dev/fuse`、`/dev/net/tun`；
  - **无需 KVM**。

### 5.2 单机资源容量（以 8C32G 服务器为例）
- **宿主机控制面 + Mihomo + `gvisor-tap-vsock` 协议栈**：约 `0.8–1.5 GB` 内存；
- **单个活跃 Hive Pod（无头 `apiary-worker` + 1–2 个活跃 `claude` CLI 进程）**：约 `250–400 MB` 内存，CPU 以等待上游流式响应为主（IO 密集型）；
- **单个空闲休眠 Hive Pod（仅保留轻量 Worker / 停止 `claude` 进程）**：`< 30 MB` 内存；
- **8C32G 综合承载**：
  - 同时活跃并发：**`50–80` 个独立隔离账号舱**；
  - 结合空闲回收机制：单机可托管 **`150+` 个独立账号**（按需秒级唤醒）；
  - 按需登录容器：平时 `0 MB`，登录瞬间峰值约 `500–800 MB`，完成即销毁。

---

## 6. 核心数据模型与状态机

每个账号蜂箱（`HiveAccount`）维护严格状态机，所有状态流转带审计日志：

```text
PROVISIONING ──▶ NEED_AUTH ──▶ PROBE_EGRESS ──▶ READY (可调度)
                                  │                │
                            体检失败(断网)     ┌────┼────┬──────────┐
                                  ▼            ▼    ▼    ▼          ▼
                              EGRESS_ERR    COOLDOWN AUTH_EXPIRED BANNED
                                                        │          │
                                                  按需登录池    一键换机
                                                  重新授权     (重建身份+新IP)
```

关键持久化字段（存宿主机加密库，**代理凭据与控制密钥绝不进入容器**）：
- `account_id`、`provider`（`claude_code` / `codex` / ...）、`status`
- `identity`（`hostname`、`container_uuid`、`mac`、`gateway_mac`、`linux_user`、`tz`、`lang`）
- `egress_node_id`（绑定的 Mihomo 静态住宅出口节点 ID）& `last_probe_at` / `last_egress_ip`
- `quota_5h_remaining`、`quota_7d_remaining`、`cooldown_until`、`max_concurrency`

---

## 7. 风险边界与运维注意点

1. **隔离不等于绝对免封**：帧级网络隔离 + 真实化机器身份 + 真官方 CLI 能消除绝大多数客户端特征检测与连坐风险，但**无法替代高质量静态住宅 IP**，也无法消除账号本身注册/支付风控或极端多租户并发带来的行为异常——必须严格执行**单号低并发（2–3）+ 会话粘性 + 独立干净 IP**。
2. **官方 CLI 升级兼容性**：官方 `claude` CLI 更新可能改变内部协议或锁路径，宿主机统一托管二进制时须采用**灰度测试舱先行验证 → 批量切换 → 保留旧版回滚**机制。
3. **凭据与安全边界**：
   - 容器内严禁暴露原生 Bash/文件读取工具给外部 API 租户；
   - 宿主机 `apiary-server` 与容器间的内部通信严格限定本机回环或私有 Unix Socket；
   - 外部代理节点密码、OpenRouter 语义裁判 Key 仅存宿主机 `.env`（权限 `0600`），不写入镜像或容器环境变量。
