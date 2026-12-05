# Apiary

**Apiary** 是一个面向单机高密度部署的**云端多订阅隔离号池与协议桥接系统**（首发支持 Claude Pro/Max，架构抽象支持扩展 Codex、Gemini 等订阅）。

每个订阅账号运行在一座独立隔离的“蜂箱（Hive Pod）”中：
- **真官方客户端驱动**：对标 `magpie` 采用 `claudetui` 交互模式为主（1× 额度消耗）+ `-p` 边缘场景自动降级兜底，通过动态 stdio MCP 挂起无损透传外部 `tools[]`。
- **帧级 Fail-Closed 强隔离**：独立网络守护进程 `apiary-netd` 通过 `gvisor-tap-vsock` 接管 `--network=none` 容器流量，宿主机 Mihomo 分片提供单号独立静态出口，断代理无直连回退。
- **窗口经济学调度与前置护栏**：支持 `Smart`（临期优先 + `Pace`）、`Drain`、模型族级细粒度冷却、防风控随机抖动预热，以及 L1 硬规则 + L2 同步语义裁判 + 400 禁止切号重试。
- **一体化运营看板**：React 19 + TypeScript 前端通过 `go:embed` 内嵌单二进制，支持弹窗内嵌 noVNC 按需浏览器授权与实时 SSE 监控。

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
