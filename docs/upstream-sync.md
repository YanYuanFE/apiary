# 上游同步水位线与巡检手册（Magpie / Plugins）

本文件记录 Apiary 对应上游参考仓库的**已核对水位线（Watermark）**，避免每次同步都靠“线上出报错后再凭记忆翻文件”，改为按 commit diff 增量过筛。

## 1. 当前同步水位线

| 上游仓库 | 参考路径 | 已核对版本 / Commit | 核对日期 | 对应 Apiary 模块 | 对应 Apiary Commit |
| --- | --- | --- | --- | --- | --- |
| `yetone/magpie` | `internal/provider/codex*`<br>`internal/gateway/codex*`<br>`internal/gateway/gemini*`<br>`internal/gateway/gateway.go`（optionalFields） | `v0.1.4799` · `c49181507` | 2026-12-25 | `internal/codexbridge/`<br>`internal/gateway/gemini.go` | `0fc45e6` |
| `magpie-community/plugins` | `packages/agy-tui/` | `agy-tui 0.1.112` · `5aa3721`（仓库 `52d1dd9`） | 2026-12-25 | `internal/agybridge/` | `25307ea` |

### 已知刻意暂缓 / 不对齐项（下次过筛可直接跳过）

- **`agy-tui`**：
  - `0.1.101` 等待工具结果超过 5 秒 `SIGSTOP` 暂停 `agy` 进程（按实际 CPU 占用决定优先级，暂未合入）。
  - `0.1.102` 独立 `tui-helper` 进程（Apiary 保留 Go 直接管理 `creack/pty` 架构）。
  - `0.1.109` 跨账号裸 429 全局熔断（上游默认也关闭）。
  - `0.1.112` 旧会话 `noticeNote` 标记（暂缓，避免升级后损失一次 prompt prefix cache）。
  - `0.1.99` 过旧 CLI 自动升级（保留 Apiary 独立运行时版本管理）。
- **`codex` / 公共清洗层（Apiary 相对 Magpie 的额外防御）**：
  - SubRouter 中转流量会直接将 Gemini/Protobuf 风格的大写 schema 类型（`STRING`/`INTEGER`）、字符串化数值约束（`maxItems: "12"`）、空对象 `tool_choice: {}` 与大写 `reasoning.effort` 透传到各上游，已抽取到公共层 `internal/provider/schema.go` 与 `internal/provider/request_norm.go`，供 `codexbridge`、`grokbridge`、`agybridge`、`claudebridge` 与 `gateway/gemini.go` 统一复用（Magpie `codex_request.go` 原仓未覆盖这部分直通脏数据）。

---

## 2. 增量同步标准流程

### A. 检查 `yetone/magpie` 增量提交

```sh
cd /Users/yanyuan/Documents/Develop/Dev/magpie
git fetch origin main

# 1) Codex 请求构造、清洗、严格 schema、错误恢复
git log c49181507..origin/main --oneline -- \
  'internal/provider/codex*' \
  'internal/gateway/codex*' \
  'internal/gateway/responses.go'

# 2) Gemini / 公共 schema 与协议转换
git log c49181507..origin/main --oneline -- \
  'internal/gateway/gemini*' \
  'internal/gateway/ir.go' \
  'internal/gateway/gateway.go'
```

### B. 检查 `magpie-community/plugins` (`agy-tui`) 增量提交

```sh
# 若本地有克隆可直接 git fetch；否则用 GitHub API 查 5aa3721 之后的提交
git log 5aa3721..origin/main --oneline -- packages/agy-tui/
```

每次增量同步完成后：
1. 把本页表格中的 **已核对 Commit / 日期 / 对应 Apiary Commit** 更新为最新值；
2. 若有刻意跳过的 upstream commit，在「已知刻意暂缓 / 不对齐项」补一行原因，避免下一轮重复讨论。

---

## 3. 线上 24h 报错聚合巡检（发现上游未覆盖的特有脏流量）

仅靠同步 Magpie 无法覆盖 SubRouter 多级中转特有的客户端非法入参，发版后或每周可用只读模式跑一次 Top 报错聚合（以 `apiary.db` 为例）：

```sql
SELECT provider, status_code, error_code,
       substr(error_message, 1, 160) AS msg,
       COUNT(*) AS cnt,
       COUNT(DISTINCT gateway_key_id) AS keys,
       MAX(created_at) AS last_at
FROM request_logs
WHERE created_at >= strftime('%Y-%m-%dT%H:%M:%SZ', 'now', '-24 hours')
  AND status_code IN (400, 500, 502, 503)
GROUP BY provider, status_code, error_code, msg
ORDER BY cnt DESC
LIMIT 25;
```
