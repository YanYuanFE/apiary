import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { createPortal } from "react-dom";
import { Toaster, toast } from "sonner";
import {
  Activity,
  AlertCircle,
  BarChart3,
  Box,
  Check,
  Copy,
  Cpu,
  ExternalLink,
  Eye,
  EyeOff,
  Globe,
  KeyRound,
  Lock,
  LogIn,
  LogOut,
  Menu,
  Pencil,
  Plus,
  RefreshCw,
  RotateCcw,
  Server,
  ShieldAlert,
  Trash2,
  X,
} from "lucide-react";
import { Badge } from "./components/ui/badge";
import { Button } from "./components/ui/button";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
  DialogTrigger,
} from "./components/ui/dialog";
import { Input } from "./components/ui/input";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "./components/ui/select";
import { Separator } from "./components/ui/separator";
import { Switch } from "./components/ui/switch";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "./components/ui/table";
import { Tabs, TabsList, TabsTrigger } from "./components/ui/tabs";
import { useCodexQuality } from "./components/CodexQuality";
import { UsageView } from "./components/UsageView";

type Section =
  | "overview"
  | "hives"
  | "usage"
  | "egress"
  | "gateway"
  | "guard"
  | "runtimes"
  | "system";

interface OverviewData {
  node_mode: string;
  hives_total: number;
  hives_ready: number;
  hives_available: number;
  hives_cooldown: number;
  active_concurrent: number;
  max_concurrency: number;
  queued_requests?: number;
  parked_slots: number;
  max_parked_slots: number;
  rpm: number;
  tpm_total: number;
  tpm_uncached: number;
  guard_blocks_24h: number;
  netd_connected: boolean;
}

function formatInt(n: number | undefined): string {
  return (n ?? 0).toLocaleString("en-US");
}

function formatCountWan(n: number | undefined): string {
  const val = n ?? 0;
  if (val >= 100_000_000) {
    return `${(val / 100_000_000).toFixed(2)}亿`;
  }
  if (val >= 10_000) {
    return `${(val / 10_000).toFixed(1)}万`;
  }
  return val.toLocaleString("en-US");
}

interface HiveAccount {
  id: string;
  provider: string;
  label: string;
  email: string;
  status: string;
  egress_node_id: string;
  allowed_models?: string[];
  discovered_models?: string[];
  quota_5h_used_pct: number;
  quota_7d_used_pct: number;
  max_active_concurrency: number;
  max_parked_slots: number;
  container_running?: boolean;
  active_requests?: number;
  parked_requests?: number;
  auth_mode?: string;
  plan_type?: string;
  alert_code?: string;
  alert_message?: string;
}

interface ModelOption {
  id: string;
  name: string;
  family?: string;
  gated?: boolean;
}

interface ModelCatalogData {
  providers: { id: string; name: string; supported: boolean }[];
  models: Record<string, ModelOption[]>;
}

const FALLBACK_CLAUDE_MODELS: ModelOption[] = [
  { id: "claude-fable-5-2", name: "Claude Fable 5.2", family: "fable" },
  { id: "claude-opus-5-5", name: "Claude Opus 5.5", family: "opus" },
  { id: "claude-sonnet-5-5", name: "Claude Sonnet 5.5", family: "sonnet" },
  { id: "claude-haiku-5-5", name: "Claude Haiku 5.5", family: "haiku" },
  { id: "claude-fable-5-1", name: "Claude Fable 5.1", family: "fable" },
  { id: "claude-opus-5", name: "Claude Opus 5", family: "opus" },
  { id: "claude-sonnet-5", name: "Claude Sonnet 5", family: "sonnet" },
  { id: "claude-fable-5", name: "Claude Fable 5", family: "fable" },
  { id: "claude-opus-4-8", name: "Claude Opus 4.8", family: "opus" },
  { id: "claude-opus-4-7", name: "Claude Opus 4.7", family: "opus" },
  { id: "claude-opus-4-6", name: "Claude Opus 4.6", family: "opus" },
  { id: "claude-sonnet-4-6", name: "Claude Sonnet 4.6", family: "sonnet" },
  { id: "claude-opus-4-5", name: "Claude Opus 4.5", family: "opus" },
  { id: "claude-sonnet-4-5", name: "Claude Sonnet 4.5", family: "sonnet" },
  { id: "claude-haiku-4-5", name: "Claude Haiku 4.5", family: "haiku" },
];

function providerLabel(provider: string): string {
  switch (provider) {
    case "claude_code":
      return "Claude Code";
    case "codex":
      return "OpenAI Codex";
    case "grok":
      return "Grok Build";
    case "agy":
      return "Antigravity TUI";
    case "gemini":
      return "Google Gemini";
    default:
      return provider;
  }
}

function planBadgeMeta(planType?: string): { label: string; className: string } | null {
  const raw = (planType || "").trim().toLowerCase();
  if (!raw) return null;
  if (raw === "pro") {
    return {
      label: "Pro",
      className: "border-violet-500/30 bg-violet-500/10 text-violet-700",
    };
  }
  if (raw === "prolite") {
    return {
      label: "Pro Lite",
      className: "border-indigo-500/30 bg-indigo-500/10 text-indigo-700",
    };
  }
  if (raw === "promax") {
    return {
      label: "Pro Max",
      className: "border-fuchsia-500/30 bg-fuchsia-500/10 text-fuchsia-700",
    };
  }
  if (raw === "plus") {
    return {
      label: "Plus",
      className: "border-emerald-500/30 bg-emerald-500/10 text-emerald-700",
    };
  }
  if (raw === "free") {
    return {
      label: "Free",
      className: "border-[var(--border)] bg-[var(--muted)]/60 text-[var(--muted-foreground)]",
    };
  }
  if (raw === "go") {
    return {
      label: "Go",
      className: "border-sky-500/30 bg-sky-500/10 text-sky-700",
    };
  }
  if (raw === "team" || raw === "business" || raw.includes("business")) {
    return {
      label: raw === "team" ? "Team" : "Business",
      className: "border-blue-500/30 bg-blue-500/10 text-blue-700",
    };
  }
  if (raw.startsWith("enterprise") || raw === "ent26") {
    return {
      label: "Enterprise",
      className: "border-blue-500/30 bg-blue-500/10 text-blue-700",
    };
  }
  if (raw.startsWith("edu")) {
    return {
      label: "Edu",
      className: "border-cyan-500/30 bg-cyan-500/10 text-cyan-700",
    };
  }
  return {
    label: planType!.trim(),
    className: "border-[var(--border)] bg-[var(--muted)]/60 text-[var(--muted-foreground)]",
  };
}

function normalizeModelIdClient(raw: string): string {
  let v = raw.trim().toLowerCase();
  for (const prefix of ["anthropic/", "openai/", "google/"]) {
    if (v.startsWith(prefix)) {
      v = v.slice(prefix.length).trim();
      break;
    }
  }
  while (true) {
    const openIdx = v.indexOf("[");
    if (openIdx <= 0) break;
    const closeRel = v.slice(openIdx).indexOf("]");
    if (closeRel <= 0) break;
    v = (v.slice(0, openIdx) + v.slice(openIdx + closeRel + 1)).trim();
  }
  const colonIdx = v.indexOf(":");
  if (colonIdx > 0) {
    v = v.slice(0, colonIdx).trim();
  }
  return v;
}

function parseCustomModelTokens(raw: string): { ids: string[]; error?: string } {
  const parts = raw
    .split(/[\s,，]+/)
    .map((x) => x.trim())
    .filter(Boolean);
  if (parts.length === 0) {
    return { ids: [] };
  }
  const ids: string[] = [];
  for (const p of parts) {
    if (p === "*") {
      return {
        ids: [],
        error: "若需接入全部模型，请直接选择「全部可用模型」，不要输入 *",
      };
    }
    const clean = normalizeModelIdClient(p);
    if (!clean || clean.length > 96 || /[\s/"'\\,]/.test(clean)) {
      return { ids: [], error: `无效的模型标识：${p}` };
    }
    if (clean.includes("*")) {
      const prefix = clean.endsWith("*") ? clean.slice(0, -1) : "";
      if (prefix.length < 3 || prefix.includes("*")) {
        return {
          ids: [],
          error: `通配规则仅支持前缀匹配（如 claude-sonnet-*）：${p}`,
        };
      }
    }
    if (!ids.includes(clean)) {
      ids.push(clean);
    }
  }
  return { ids };
}

function isProPresetModel(m: ModelOption): boolean {
  if (m.gated) return false;
  return (
    m.family === "sonnet" ||
    m.family === "haiku" ||
    m.id.includes("sonnet") ||
    m.id.includes("haiku")
  );
}

function formatAuditStateDisplay(
  action: string,
  val: string
): { short: string; full: string } {
  if (action === "update_concurrency" && val === "0") {
    return { short: "不限 (0)", full: "不限 (0)" };
  }
  if (action === "update_models") {
    if (!val || val === "ALL") {
      return { short: "全部可用模型", full: "全部可用模型" };
    }
    const items = val.split(",").filter(Boolean);
    const full = items.join(", ");
    if (items.length <= 2) {
      return { short: full, full };
    }
    return {
      short: `限定 ${items.length} 个 (${items.slice(0, 2).join(", ")} 等)`,
      full,
    };
  }
  const lbl = statusLabel(val);
  return { short: lbl, full: lbl };
}

interface EgressNode {
  id: string;
  name: string;
  shard_id: string;
  protocol: string;
  last_ip: string;
  country: string;
  timezone: string;
  lang?: string;
  latency_ms: number;
  status: string;
  bound_accounts: number;
  tainted_providers: string[];
}

interface GatewayKey {
  id: string;
  name: string;
  key_prefix: string;
  rpm_limit: number;
  concurrency_limit: number;
  risk_score: number;
  status: string;
}

interface GuardEvent {
  request_id: string;
  gateway_key_id: string;
  model: string;
  layer: string;
  action: string;
  shadow: boolean;
  rule: string;
  latency_ms: number;
}

interface GuardConfigData {
  mode: "off" | "shadow" | "block";
  api_url: string;
  resolved_endpoint: string;
  model: string;
  has_api_key: boolean;
  api_key_masked: string;
  circuit_open: boolean;
  cache_entries: number;
}

interface StagedRuntime {
  tool?: string;
  version: string;
  abi: string;
  sha256?: string;
  binary_path: string;
  container_path: string;
  size_bytes: number;
  modified_at: string;
  active: boolean;
}

interface RuntimeToolSummary {
  tool: string;
  staged_count: number;
  active_version: string;
  host_bin: string;
}

interface RuntimeUpdateInfo {
  tool: string;
  current_version: string;
  latest_version: string;
  has_update: boolean;
  error?: string;
}

interface RuntimesData {
  runtimes_dir: string;
  active_claude_bin: string;
  default_abi: string;
  tools?: RuntimeToolSummary[];
  items: StagedRuntime[];
}

interface AuditEntry {
  id: number;
  actor: string;
  target_type: string;
  target_id: string;
  action: string;
  before_state: string;
  after_state: string;
  created_at: string;
}

interface SystemStatusData {
  host: {
    hostname: string;
    os_name: string;
    arch: string;
    cpu_cores: number;
    load_1m: number;
    load_5m: number;
    load_15m: number;
    mem_total_bytes: number;
    mem_avail_bytes: number;
    mem_used_pct: number;
    estimated_extra_pods: number;
    disk_total_bytes: number;
    disk_free_bytes: number;
    disk_used_pct: number;
    db_size_bytes: number;
    uptime_seconds: number;
  };
  netd_healthy: boolean;
  docker_ok: boolean;
  docker_version: string;
  running_containers: number;
  mihomo_ok: boolean;
  mihomo_version: string;
  claude_ok: boolean;
  claude_version: string;
  staged_runtimes: number;
  audit_logs: AuditEntry[];
}

function formatBytes(bytes: number): string {
  if (!bytes || bytes <= 0) return "0 B";
  const gb = bytes / (1024 * 1024 * 1024);
  if (gb >= 1) return `${gb.toFixed(1)} GB`;
  const mb = bytes / (1024 * 1024);
  if (mb >= 1) return `${mb.toFixed(1)} MB`;
  return `${(bytes / 1024).toFixed(0)} KB`;
}

function formatUptime(sec: number): string {
  if (!sec || sec < 60) return `${Math.max(1, sec || 0)} 秒`;
  const days = Math.floor(sec / 86400);
  const hours = Math.floor((sec % 86400) / 3600);
  const mins = Math.floor((sec % 3600) / 60);
  if (days > 0) return `${days} 天 ${hours} 小时`;
  if (hours > 0) return `${hours} 小时 ${mins} 分`;
  return `${mins} 分钟`;
}

function auditActionLabel(targetType: string, action: string): string {
  const key = `${targetType}:${action}`.toLowerCase();
  switch (key) {
    case "hive_account:create":
      return "接入新订阅";
    case "hive_account:transition":
      return "实例状态变更";
    case "hive_account:update_egress":
      return "绑定 / 切换出口代理";
    case "hive_account:update_concurrency":
      return "调整单号并发上限";
    case "hive_account:update_models":
      return "调整接入模型范围";
    case "hive_account:reset_identity":
      return "一键换机重置指纹";
    case "hive_account:delete":
      return "移除订阅";
    case "egress_node:upsert":
      return "录入 / 更新代理节点";
    case "egress_node:delete":
      return "删除代理节点";
    case "egress_node:taint":
      return "自动标记污染代理";
    case "gateway_key:revoke":
      return "吊销网关访问密钥";
    case "system_setting:upsert":
      return "更新安全护栏配置";
    default:
      return action;
  }
}

const NAV_ITEMS: { id: Section; label: string; icon: typeof Activity }[] = [
  { id: "overview", label: "总览", icon: Activity },
  { id: "hives", label: "已接入订阅", icon: Box },
  { id: "usage", label: "用量统计", icon: BarChart3 },
  { id: "egress", label: "出口代理池", icon: Globe },
  { id: "gateway", label: "网关与密钥", icon: KeyRound },
  { id: "guard", label: "安全护栏", icon: ShieldAlert },
  { id: "runtimes", label: "CLI 运行时", icon: Cpu },
  { id: "system", label: "宿主机状态", icon: Server },
];

function statusLabel(status: string): string {
  switch (status) {
    case "READY":
      return "就绪";
    case "NEED_AUTH":
      return "待授权";
    case "PROBE_EGRESS":
      return "待启用";
    case "DRAINING":
      return "已暂停调度";
    case "SLEEPING":
      return "已休眠";
    case "PAUSED":
      return "已暂停";
    case "COOLDOWN":
      return "冷却中";
    case "RESTING":
      return "休息中";
    case "BANNED":
      return "已封禁";
    case "AUTH_EXPIRED":
      return "授权过期";
    case "EGRESS_ERR":
      return "出口异常";
    case "HEALTHY":
      return "正常";
    case "UNPROBED":
      return "未检测";
    case "DEGRADED":
      return "不稳定";
    case "OFFLINE":
      return "离线";
    case "ACTIVE":
      return "启用中";
    case "REVOKED":
      return "已吊销";
    case "BLOCK":
      return "已拦截";
    case "SOFT_ALERT":
      return "告警";
    case "DELETED":
      return "已删除";
    default:
      return status;
  }
}

function statusVariant(status: string): "success" | "warning" | "danger" | "neutral" {
  switch (status) {
    case "READY":
    case "HEALTHY":
    case "ACTIVE":
      return "success";
    case "NEED_AUTH":
    case "PROBE_EGRESS":
    case "DRAINING":
    case "COOLDOWN":
    case "RESTING":
    case "DEGRADED":
      return "warning";
    case "BANNED":
    case "EGRESS_ERR":
    case "AUTH_EXPIRED":
    case "OFFLINE":
    case "REVOKED":
    case "BLOCK":
      return "danger";
    default:
      return "neutral";
  }
}

function alertLabel(code?: string): string {
  switch ((code ?? "").trim().toLowerCase()) {
    case "agy_not_eligible":
      return "账号或地区无资格";
    case "agy_account_disabled":
      return "账号已封禁";
    case "agy_license_invalid":
      return "授权许可无效";
    case "agy_verification_required":
      return "需要人工验证";
    case "deactivated_workspace":
      return "工作区已停用";
    case "subscription_sharing_user_not_eligible":
    case "subscription_sharing_v2_user_not_eligible":
      return "账号无共享资格";
    case "grok_free_usage_exhausted":
      return "免费额度已耗尽";
    case "duplicate_account":
      return "重复接入账号";
    case "account_busy":
      return "活跃请求占用中";
    case "account_restricted":
      return "账号受限";
    default:
      return "上游异常";
  }
}

function AccountAlertIcon({
  code,
  message,
  paused,
}: {
  code?: string;
  message?: string;
  paused?: boolean;
}) {
  const triggerRef = useRef<HTMLSpanElement | null>(null);
  const [pos, setPos] = useState<{ left: number; top: number; above: boolean } | null>(null);
  const hasAlert = Boolean((code ?? "").trim() || (message ?? "").trim());
  if (!hasAlert) return null;

  const isWarn = (code ?? "").trim().toLowerCase() === "agy_verification_required";
  const title = alertLabel(code);
  const detail = (message ?? "").trim() || title;

  const show = () => {
    const el = triggerRef.current;
    if (!el) return;
    const rect = el.getBoundingClientRect();
    const width = 320;
    const left = Math.min(Math.max(12, rect.left), Math.max(12, window.innerWidth - width - 12));
    const above = window.innerHeight - rect.bottom < 180 && rect.top > 180;
    setPos({
      left,
      top: above ? rect.top - 8 : rect.bottom + 8,
      above,
    });
  };

  return (
    <>
      <span
        ref={triggerRef}
        tabIndex={0}
        role="button"
        aria-label={`${title}: ${detail}`}
        onMouseEnter={show}
        onMouseLeave={() => setPos(null)}
        onFocus={show}
        onBlur={() => setPos(null)}
        className={`inline-flex h-5 w-5 shrink-0 cursor-help items-center justify-center rounded-full transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-[var(--ring)] ${
          isWarn
            ? "text-amber-600 hover:bg-amber-50"
            : "text-red-600 hover:bg-red-50"
        }`}
      >
        <AlertCircle className="h-3.5 w-3.5" />
      </span>
      {pos &&
        createPortal(
          <div
            role="tooltip"
            style={{
              left: pos.left,
              top: pos.top,
              transform: pos.above ? "translateY(-100%)" : undefined,
            }}
            className="pointer-events-none fixed z-50 w-80 rounded-lg border border-[var(--border)] bg-[var(--card)] p-3 text-left shadow-lg"
          >
            <div className="flex items-center justify-between gap-2">
              <span
                className={`inline-flex items-center gap-1.5 text-xs font-semibold ${
                  isWarn ? "text-amber-700" : "text-red-700"
                }`}
              >
                <AlertCircle className="h-3.5 w-3.5 shrink-0" />
                {title}
              </span>
              {code && (
                <span className="truncate rounded bg-[var(--muted)] px-1.5 py-0.5 font-mono text-[10px] text-[var(--muted-foreground)]">
                  {code}
                </span>
              )}
            </div>
            <p className="mt-1.5 whitespace-pre-wrap break-words text-xs leading-relaxed text-[var(--foreground)]">
              {detail}
            </p>
            {paused && (
              <p className="mt-1.5 border-t border-[var(--border)] pt-1.5 text-[11px] text-[var(--muted-foreground)]">
                已自动暂停；修复原因或切换出口代理后可重新开启
              </p>
            )}
          </div>,
          document.body,
        )}
    </>
  );
}

export function App() {
  const [section, setSection] = useState<Section>("overview");
  const [mobileMenuOpen, setMobileMenuOpen] = useState(false);
  const [overview, setOverview] = useState<OverviewData | null>(null);
  const [hives, setHives] = useState<HiveAccount[]>([]);
  const [egressNodes, setEgressNodes] = useState<EgressNode[]>([]);
  const [gatewayKeys, setGatewayKeys] = useState<GatewayKey[]>([]);
  const [guardEvents, setGuardEvents] = useState<GuardEvent[]>([]);
  const [guardConfig, setGuardConfig] = useState<GuardConfigData | null>(null);
  const [runtimes, setRuntimes] = useState<RuntimesData | null>(null);
  const [systemStatus, setSystemStatus] = useState<SystemStatusData | null>(null);
  const [sseConnected, setSseConnected] = useState(false);
  const [refreshing, setRefreshing] = useState(false);
  const [sessionState, setSessionState] = useState<"checking" | "locked" | "unlocked">("checking");
  const [authRequired, setAuthRequired] = useState(true);
  const [loginCode, setLoginCode] = useState("");
  const [showLoginCode, setShowLoginCode] = useState(false);
  const [loginBusy, setLoginBusy] = useState(false);
  const [loginError, setLoginError] = useState("");

  // Dialog states
  const [hiveDialogOpen, setHiveDialogOpen] = useState(false);
  const [egressDialogOpen, setEgressDialogOpen] = useState(false);
  const [keyDialogOpen, setKeyDialogOpen] = useState(false);
  const [guardDialogOpen, setGuardDialogOpen] = useState(false);
  const [guardFormMode, setGuardFormMode] = useState<"off" | "shadow" | "block">("off");
  const [guardFormUrl, setGuardFormUrl] = useState("");
  const [guardFormModel, setGuardFormModel] = useState("deepseek-chat");
  const [guardFormKey, setGuardFormKey] = useState("");
  const [guardTesting, setGuardTesting] = useState(false);
  const [runtimeDialogOpen, setRuntimeDialogOpen] = useState(false);
  const [newRuntimeTool, setNewRuntimeTool] = useState("claude");
  const [newRuntimeVersion, setNewRuntimeVersion] = useState("latest");
  const [newRuntimeAbi, setNewRuntimeAbi] = useState("auto");
  const [resetTarget, setResetTarget] = useState<HiveAccount | null>(null);
  const [resetNewEgress, setResetNewEgress] = useState("");
  const [submitting, setSubmitting] = useState(false);
  const [pendingActionId, setPendingActionId] = useState<string | null>(null);
  const [refreshingUsageId, setRefreshingUsageId] = useState<string | null>(null);
  const [refreshingAllUsage, setRefreshingAllUsage] = useState(false);
  const refreshSeqRef = useRef(0);
  const refreshInFlightRef = useRef(false);
  const refreshQueuedRef = useRef(false);
  const hotInFlightRef = useRef(false);
  const hotQueuedRef = useRef(false);
  const consecutiveBgFailRef = useRef(0);
  const sectionRef = useRef(section);
  sectionRef.current = section;
  const loadedSectionRef = useRef<Section | null>(null);
  const [authTargetId, setAuthTargetId] = useState<string | null>(null);
  const [authTargetProviderOverride, setAuthTargetProviderOverride] = useState<string | null>(null);
  const [authTab, setAuthTab] = useState<"oauth" | "import">("oauth");
  const [authUrl, setAuthUrl] = useState("");
  const [authUserCode, setAuthUserCode] = useState("");
  const [authCode, setAuthCode] = useState("");
  const [authCredJson, setAuthCredJson] = useState("");
  const [authBusy, setAuthBusy] = useState(false);
  const [authError, setAuthError] = useState("");
  const [copiedAuthUrl, setCopiedAuthUrl] = useState(false);

  // Form states
  const [modelCatalog, setModelCatalog] = useState<ModelCatalogData | null>(null);
  const [newHiveLabel, setNewHiveLabel] = useState("");
  const [newHiveProvider, setNewHiveProvider] = useState("claude_code");
  const [newHiveEgress, setNewHiveEgress] = useState("");
  const [newHiveConcurrency, setNewHiveConcurrency] = useState("2");
  const [newHiveModelMode, setNewHiveModelMode] = useState<"all" | "custom">("all");
  const [newHiveModels, setNewHiveModels] = useState<string[]>([]);
  const [newHiveCustomInput, setNewHiveCustomInput] = useState("");
  const [newHiveCustomTouched, setNewHiveCustomTouched] = useState(false);
  const [draftHiveId, setDraftHiveId] = useState<string | null>(null);
  const [createAuthTab, setCreateAuthTab] = useState<"oauth" | "import">("oauth");
  const [createAuthUrl, setCreateAuthUrl] = useState("");
  const [createAuthUserCode, setCreateAuthUserCode] = useState("");
  const [createAuthCode, setCreateAuthCode] = useState("");
  const [createAuthCredJson, setCreateAuthCredJson] = useState("");
  const [createAuthBusy, setCreateAuthBusy] = useState(false);
  const [createAuthError, setCreateAuthError] = useState("");
  const [copiedCreateAuthUrl, setCopiedCreateAuthUrl] = useState(false);
  const [createAuthDone, setCreateAuthDone] = useState(false);
  const [authDialogDone, setAuthDialogDone] = useState(false);
  const [createLiveModels, setCreateLiveModels] = useState<ModelOption[]>([]);
  const [createModelsLoading, setCreateModelsLoading] = useState(false);
  const [createModelsSource, setCreateModelsSource] = useState<"" | "live" | "fallback">("");
  const [createModelsError, setCreateModelsError] = useState("");
  const [editLiveModels, setEditLiveModels] = useState<ModelOption[]>([]);
  const [editModelsLoading, setEditModelsLoading] = useState(false);
  const [editModelsSource, setEditModelsSource] = useState<"" | "live" | "fallback">("");
  const [editModelsError, setEditModelsError] = useState("");
  const [concurrencyTarget, setConcurrencyTarget] = useState<HiveAccount | null>(null);
  const [concurrencyValue, setConcurrencyValue] = useState("2");
  const [modelsTarget, setModelsTarget] = useState<HiveAccount | null>(null);
  const [modelsEditMode, setModelsEditMode] = useState<"all" | "custom">("all");
  const [modelsEditChosen, setModelsEditChosen] = useState<string[]>([]);
  const [modelsEditCustomInput, setModelsEditCustomInput] = useState("");
  const [modelsEditCustomTouched, setModelsEditCustomTouched] = useState(false);
  const [deleteTarget, setDeleteTarget] = useState<HiveAccount | null>(null);
  const [deleteForce, setDeleteForce] = useState(false);
  const [egressMode, setEgressMode] = useState<"yaml" | "uri">("yaml");
  const [newEgressId, setNewEgressId] = useState("");
  const [newEgressUri, setNewEgressUri] = useState("");
  const [newEgressYaml, setNewEgressYaml] = useState("");
  const [egressBindTarget, setEgressBindTarget] = useState<HiveAccount | null>(null);
  const [egressBindValue, setEgressBindValue] = useState("");
  const [newKeyName, setNewKeyName] = useState("");
  const [mintedSecret, setMintedSecret] = useState("");
  const [copiedSecret, setCopiedSecret] = useState(false);
  const [runtimeUpdates, setRuntimeUpdates] = useState<Record<string, RuntimeUpdateInfo>>({});
  const [checkingUpdates, setCheckingUpdates] = useState(false);
  const [stagingTool, setStagingTool] = useState<string | null>(null);

  // Filter states
  const [hiveProviderTab, setHiveProviderTab] = useState<string>("all");
  const [guardFilter, setGuardFilter] = useState<"ALL" | "L1" | "L2">("ALL");
  const [guardSearch, setGuardSearch] = useState("");

  const quality = useCodexQuality(
    sessionState === "unlocked" && section === "hives",
    hives,
    modelCatalog?.models?.codex,
  );
  const refreshAll = useCallback(async (opts?: { silent?: boolean }) => {
    if (refreshInFlightRef.current) {
      refreshQueuedRef.current = true;
      return;
    }
    refreshInFlightRef.current = true;
    const seq = ++refreshSeqRef.current;
    if (!opts?.silent) setRefreshing(true);
    try {
      const [ovRes, hvRes, egRes, gkRes, geRes, gcRes, rtRes, sysRes, mcRes] = await Promise.all([
        fetch("/api/v1/overview"),
        fetch("/api/v1/hives"),
        fetch("/api/v1/egress/nodes"),
        fetch("/api/v1/gateway-keys"),
        fetch("/api/v1/guard/events"),
        fetch("/api/v1/guard/config"),
        fetch("/api/v1/runtimes"),
        fetch("/api/v1/system"),
        fetch("/api/v1/models/catalog"),
      ]);
      if (seq !== refreshSeqRef.current) return;
      const allRes = [ovRes, hvRes, egRes, gkRes, geRes, gcRes, rtRes, sysRes];
      if (allRes.some((r) => r.status === 401) || mcRes.status === 401) {
        setSessionState("locked");
        return;
      }
      const failed = allRes.find((r) => !r.ok);
      if (failed && !opts?.silent) {
        toast.error(`控制面接口返回 HTTP ${failed.status}，已保留上次加载的数据。`);
      }
      consecutiveBgFailRef.current = 0;
      if (ovRes.ok) setOverview((await ovRes.json()) as OverviewData);
      if (hvRes.ok) setHives(((await hvRes.json()) as { items?: HiveAccount[] }).items ?? []);
      if (egRes.ok) setEgressNodes(((await egRes.json()) as { items?: EgressNode[] }).items ?? []);
      if (gkRes.ok) setGatewayKeys(((await gkRes.json()) as { items?: GatewayKey[] }).items ?? []);
      if (geRes.ok) setGuardEvents(((await geRes.json()) as { items?: GuardEvent[] }).items ?? []);
      if (gcRes.ok) setGuardConfig((await gcRes.json()) as GuardConfigData);
      if (rtRes.ok) setRuntimes((await rtRes.json()) as RuntimesData);
      if (sysRes.ok) setSystemStatus((await sysRes.json()) as SystemStatusData);
      if (mcRes.ok) setModelCatalog((await mcRes.json()) as ModelCatalogData);
    } catch {
      if (seq === refreshSeqRef.current) {
        if (!opts?.silent) {
          toast.error("无法连接控制面接口，请检查 apiary-server 运行状态。");
        }
      }
    } finally {
      refreshInFlightRef.current = false;
      hotQueuedRef.current = false;
      if (seq === refreshSeqRef.current) {
        setRefreshing(false);
      }
      if (refreshQueuedRef.current) {
        refreshQueuedRef.current = false;
        void refreshAll({ silent: true });
      }
    }
  }, []);

  useEffect(() => {
    let canceled = false;
    fetch("/api/v1/auth/session")
      .then(async (r) => {
        if (!r.ok) {
          if (!canceled) setSessionState("locked");
          return;
        }
        const d = (await r.json()) as { authenticated?: boolean; auth_required?: boolean };
        if (canceled) return;
        setAuthRequired(d.auth_required !== false);
        setSessionState(d.authenticated ? "unlocked" : "locked");
      })
      .catch(() => {
        if (!canceled) setSessionState("locked");
      });
    return () => {
      canceled = true;
    };
  }, []);

  // Lightweight hot-data refresh for SSE notifications, tab switches, and background polling:
  // fetches only overview + hives plus the active section's own endpoint instead of fanning out
  // all 9 endpoints on every inference quota/alert tick.
  const refreshHot = useCallback(async (targetSection?: Section) => {
    if (document.hidden) return;
    if (hotInFlightRef.current || refreshInFlightRef.current) {
      hotQueuedRef.current = true;
      return;
    }
    hotInFlightRef.current = true;
    const activeSec = targetSection ?? sectionRef.current;
    try {
      const reqs: Promise<Response>[] = [fetch("/api/v1/overview"), fetch("/api/v1/hives")];
      let extraKind: "egress" | "gateway" | "guard" | "runtimes" | "system" | null = null;
      if (activeSec === "egress") {
        extraKind = "egress";
        reqs.push(fetch("/api/v1/egress/nodes"));
      } else if (activeSec === "gateway") {
        extraKind = "gateway";
        reqs.push(fetch("/api/v1/gateway-keys"));
      } else if (activeSec === "guard") {
        extraKind = "guard";
        reqs.push(fetch("/api/v1/guard/events"));
      } else if (activeSec === "runtimes") {
        extraKind = "runtimes";
        reqs.push(fetch("/api/v1/runtimes"));
      } else if (activeSec === "system") {
        extraKind = "system";
        reqs.push(fetch("/api/v1/system"));
      }
      const [ovRes, hvRes, extraRes] = await Promise.all(reqs);
      if (ovRes.status === 401 || hvRes.status === 401 || extraRes?.status === 401) {
        setSessionState("locked");
        return;
      }
      consecutiveBgFailRef.current = 0;
      if (ovRes.ok) setOverview((await ovRes.json()) as OverviewData);
      if (hvRes.ok) setHives(((await hvRes.json()) as { items?: HiveAccount[] }).items ?? []);
      if (extraRes && extraRes.ok) {
        if (extraKind === "egress") {
          setEgressNodes(((await extraRes.json()) as { items?: EgressNode[] }).items ?? []);
        } else if (extraKind === "gateway") {
          setGatewayKeys(((await extraRes.json()) as { items?: GatewayKey[] }).items ?? []);
        } else if (extraKind === "guard") {
          setGuardEvents(((await extraRes.json()) as { items?: GuardEvent[] }).items ?? []);
        } else if (extraKind === "runtimes") {
          setRuntimes((await extraRes.json()) as RuntimesData);
        } else if (extraKind === "system") {
          setSystemStatus((await extraRes.json()) as SystemStatusData);
        }
      }
    } catch {
      consecutiveBgFailRef.current += 1;
      if (consecutiveBgFailRef.current === 3) {
        toast.error("控制面连接持续异常，请检查 apiary-server 运行状态。");
      }
    } finally {
      hotInFlightRef.current = false;
      if (hotQueuedRef.current) {
        hotQueuedRef.current = false;
        if (!document.hidden) {
          void refreshHot();
        }
      }
    }
  }, []);

  // Initial full load + persistent SSE subscription (independent of tab switches).
  useEffect(() => {
    if (sessionState !== "unlocked") {
      loadedSectionRef.current = null;
      return;
    }
    loadedSectionRef.current = sectionRef.current;
    void refreshAll();
    let sseDebounce: number | undefined;
    const es = new EventSource("/api/v1/events");
    es.addEventListener("ready", () => setSseConnected(true));
    es.addEventListener("refresh", () => {
      if (document.hidden) return;
      if (sseDebounce !== undefined) return;
      sseDebounce = window.setTimeout(() => {
        sseDebounce = undefined;
        void refreshHot();
      }, 2000);
    });
    es.onerror = () => setSseConnected(false);
    const onVisible = () => {
      if (!document.hidden) {
        void refreshHot();
      }
    };
    document.addEventListener("visibilitychange", onVisible);
    return () => {
      es.close();
      if (sseDebounce !== undefined) window.clearTimeout(sseDebounce);
      document.removeEventListener("visibilitychange", onVisible);
    };
  }, [sessionState, refreshAll, refreshHot]);

  // Lightweight per-section background poll + single refresh on tab change.
  useEffect(() => {
    if (sessionState !== "unlocked") return;
    if (loadedSectionRef.current !== section) {
      loadedSectionRef.current = section;
      void refreshHot(section);
    }
    const intervalMs = section === "overview" ? 10000 : 30000;
    const poll = window.setInterval(() => {
      void refreshHot(section);
    }, intervalMs);
    return () => {
      window.clearInterval(poll);
    };
  }, [sessionState, section, refreshHot]);

  async function handleAdminLogin(e: React.FormEvent) {
    e.preventDefault();
    if (!loginCode.trim() || loginBusy) return;
    setLoginBusy(true);
    setLoginError("");
    try {
      const res = await fetch("/api/v1/auth/login", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ code: loginCode.trim() }),
      });
      const data = (await res.json().catch(() => ({}))) as { authenticated?: boolean; error?: string };
      if (res.ok && data.authenticated) {
        setLoginCode("");
        setLoginError("");
        setSessionState("unlocked");
        toast.success("验证通过，欢迎进入 Apiary 控制台");
      } else {
        setLoginError(data.error ?? "授权码验证未通过");
      }
    } catch {
      setLoginError("无法连接服务器，请检查网络或服务状态");
    } finally {
      setLoginBusy(false);
    }
  }

  async function handleAdminLogout() {
    try {
      await fetch("/api/v1/auth/logout", { method: "POST" });
    } catch {
      // ignore network error on logout
    }
    setSseConnected(false);
    setSessionState("locked");
    toast.success("已退出控制台登录会话");
  }

  const filteredHives = useMemo(() => {
    if (hiveProviderTab === "all") return hives;
    return hives.filter((h) => h.provider === hiveProviderTab);
  }, [hives, hiveProviderTab]);

  const filteredGuardEvents = useMemo(() => {
    return guardEvents.filter((ev) => {
      if (guardFilter !== "ALL" && ev.layer !== guardFilter) return false;
      if (guardSearch.trim() !== "") {
        const q = guardSearch.trim().toLowerCase();
        return (
          ev.request_id.toLowerCase().includes(q) ||
          ev.rule.toLowerCase().includes(q) ||
          ev.model.toLowerCase().includes(q)
        );
      }
      return true;
    });
  }, [guardEvents, guardFilter, guardSearch]);

  function modelsForProvider(prov: string): ModelOption[] {
    const list = modelCatalog?.models?.[prov];
    if (list && list.length > 0) return list;
    return prov === "claude_code" ? FALLBACK_CLAUDE_MODELS : [];
  }

  const liveDeleteTarget = useMemo<HiveAccount | null>(() => {
    if (!deleteTarget) return null;
    return hives.find((h) => h.id === deleteTarget.id) ?? deleteTarget;
  }, [deleteTarget, hives]);

  function resetCreateHiveForm() {
    setNewHiveLabel("");
    setNewHiveProvider("claude_code");
    setNewHiveEgress("");
    setNewHiveConcurrency("2");
    setNewHiveModelMode("all");
    setNewHiveModels([]);
    setNewHiveCustomInput("");
    setNewHiveCustomTouched(false);
    setDraftHiveId(null);
    setCreateAuthTab("oauth");
    setCreateAuthUrl("");
    setCreateAuthUserCode("");
    setCreateAuthCode("");
    setCreateAuthCredJson("");
    setCreateAuthBusy(false);
    setCreateAuthError("");
    setCopiedCreateAuthUrl(false);
    setCreateAuthDone(false);
    setCreateLiveModels([]);
    setCreateModelsLoading(false);
    setCreateModelsSource("");
    setCreateModelsError("");
  }

  const fetchLiveModelsForHive = useCallback(
    async (accountId: string, refresh: boolean, target: "create" | "edit") => {
      if (target === "create") {
        setCreateModelsLoading(true);
        setCreateModelsError("");
      } else {
        setEditModelsLoading(true);
        setEditModelsError("");
      }
      try {
        const res = await fetch(
          `/api/v1/hives/${encodeURIComponent(accountId)}/models${refresh ? "?refresh=1" : ""}`,
        );
        const data = (await res.json().catch(() => ({}))) as {
          models?: ModelOption[];
          source?: "live" | "fallback";
          error?: string;
        };
        const list = Array.isArray(data.models) ? data.models : [];
        const src = data.source ?? (list.length > 0 ? "live" : "fallback");
        const errText = data.error ?? "";
        if (res.status === 403) {
          void refreshHot();
        }
        if (target === "create") {
          setCreateLiveModels(list);
          setCreateModelsSource(src);
          setCreateModelsError(errText);
        } else {
          setEditLiveModels(list);
          setEditModelsSource(src);
          setEditModelsError(errText);
        }
      } catch {
        if (target === "create") {
          setCreateModelsSource("fallback");
          setCreateModelsError("网络请求失败，无法从接口拉取模型列表");
        } else {
          setEditModelsSource("fallback");
          setEditModelsError("网络请求失败，无法从接口拉取模型列表");
        }
      } finally {
        if (target === "create") {
          setCreateModelsLoading(false);
        } else {
          setEditModelsLoading(false);
        }
      }
    },
    [refreshHot],
  );

  const draftHive = useMemo<HiveAccount | null>(() => {
    if (!draftHiveId) return null;
    return hives.find((h) => h.id === draftHiveId) ?? null;
  }, [draftHiveId, hives]);

  const authTargetHive = useMemo<HiveAccount | null>(() => {
    if (!authTargetId) return null;
    return hives.find((h) => h.id === authTargetId) ?? null;
  }, [authTargetId, hives]);

  // Reactively mark create-dialog auth complete as soon as SSE/polling observes READY,
  // and immediately fetch the account's live model list from upstream (matching Magpie).
  useEffect(() => {
    if (draftHiveId && draftHive?.status === "READY" && !createAuthDone) {
      setCreateAuthDone(true);
      setCreateAuthError("");
      toast.success(
        `实例 ${draftHiveId}${draftHive.email ? ` (${draftHive.email})` : ""} 授权成功！正在从接口拉取可用模型列表...`,
      );
      void fetchLiveModelsForHive(draftHiveId, true, "create");
    }
  }, [draftHiveId, draftHive?.status, draftHive?.email, createAuthDone, fetchLiveModelsForHive]);

  // Reactively mark standalone auth dialog complete as soon as SSE/polling observes READY.
  useEffect(() => {
    if (authTargetId && authUrl && authTargetHive?.status === "READY" && !authDialogDone) {
      setAuthDialogDone(true);
      setAuthError("");
      toast.success(
        `实例 ${authTargetId}${authTargetHive.email ? ` (${authTargetHive.email})` : ""} 授权成功。`,
      );
    }
  }, [authTargetId, authUrl, authTargetHive?.status, authTargetHive?.email, authDialogDone]);

  // Fallback 2s polling while waiting for background Codex/Grok device-auth in either dialog.
  useEffect(() => {
    const createWaiting =
      hiveDialogOpen &&
      Boolean(draftHiveId) &&
      Boolean(createAuthUrl) &&
      !createAuthDone &&
      (newHiveProvider === "codex" || newHiveProvider === "grok");
    const standaloneWaiting =
      Boolean(authTargetId) &&
      Boolean(authUrl) &&
      !authDialogDone &&
      (authTargetProviderOverride === "codex" ||
        authTargetProviderOverride === "grok" ||
        authTargetHive?.provider === "codex" ||
        authTargetHive?.provider === "grok");
    if (!createWaiting && !standaloneWaiting) return;
    const timer = window.setInterval(() => {
      void refreshHot("hives");
    }, 3000);
    return () => window.clearInterval(timer);
  }, [
    hiveDialogOpen,
    draftHiveId,
    createAuthUrl,
    createAuthDone,
    newHiveProvider,
    authTargetId,
    authUrl,
    authDialogDone,
    authTargetProviderOverride,
    authTargetHive?.provider,
    refreshHot,
  ]);

  function resolveCreateAllowedModels(): { models: string[]; error?: string } {
    if (newHiveModelMode !== "custom") {
      return { models: [] };
    }
    const merged = [...newHiveModels];
    if (newHiveCustomInput.trim()) {
      const parsed = parseCustomModelTokens(newHiveCustomInput);
      if (parsed.error) {
        return { models: [], error: parsed.error };
      }
      for (const id of parsed.ids) {
        if (!merged.includes(id)) merged.push(id);
      }
    }
    if (merged.length === 0) {
      return {
        models: [],
        error: "选择「仅接入指定模型」时请至少勾选一个模型，或切回「全部可用模型」。",
      };
    }
    return { models: merged };
  }

  async function ensureDraftHiveCreated(): Promise<string | null> {
    if (draftHiveId) return draftHiveId;
    const rawConc = newHiveConcurrency.trim() || "2";
    const parsedConc = /^\d+$/.test(rawConc) ? Number(rawConc) : Number.NaN;
    if (!Number.isInteger(parsedConc) || parsedConc < 0 || parsedConc > 20) {
      setCreateAuthError("单号并发上限需填写 0（不限）至 20 之间的整数。");
      return null;
    }
    const boundNode = egressNodes.find((n) => n.id === newHiveEgress.trim());
    const res = await fetch("/api/v1/hives", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        label: newHiveLabel.trim(),
        egress_node_id: newHiveEgress.trim(),
        tz: boundNode?.timezone || "",
        lang: boundNode?.lang || "",
        provider: newHiveProvider,
        max_active_concurrency: parsedConc,
        allowed_models: [],
      }),
    });
    const data = (await res.json().catch(() => ({}))) as {
      account?: { id?: string };
      error?: string;
    };
    if (!res.ok || !data.account?.id) {
      setCreateAuthError(data.error ?? "创建订阅失败。");
      return null;
    }
    setDraftHiveId(data.account.id);
    await refreshAll();
    return data.account.id;
  }

  async function handleStartCreateOAuth() {
    if (createAuthBusy) return;
    setCreateAuthBusy(true);
    setCreateAuthError("");
    try {
      const id = await ensureDraftHiveCreated();
      if (!id) return;
      const isClaude = newHiveProvider === "claude_code";
      const endpoint = isClaude
        ? `/api/v1/hives/${encodeURIComponent(id)}/auth/start`
        : `/api/v1/hives/${encodeURIComponent(id)}/device-auth`;
      const res = await fetch(endpoint, { method: "POST" });
      const data = (await res.json().catch(() => ({}))) as {
        auth_url?: string;
        verification_url?: string;
        user_code?: string;
        error?: string;
      };
      const url = data.auth_url ?? data.verification_url;
      if (!res.ok || !url) {
        setCreateAuthError(data.error ?? "获取授权链接失败。");
      } else {
        setCreateAuthUrl(url);
        setCreateAuthUserCode(data.user_code ?? "");
        setCopiedCreateAuthUrl(false);
      }
    } catch {
      setCreateAuthError("网络请求失败，无法获取授权链接。");
    } finally {
      setCreateAuthBusy(false);
    }
  }

  async function handleCompleteCreateOAuth() {
    if (!draftHiveId || !createAuthCode.trim() || createAuthBusy) return;
    setCreateAuthBusy(true);
    setCreateAuthError("");
    try {
      const endpoint =
        newHiveProvider === "claude_code"
          ? `/api/v1/hives/${encodeURIComponent(draftHiveId)}/auth/complete`
          : `/api/v1/hives/${encodeURIComponent(draftHiveId)}/device-auth-complete`;
      const res = await fetch(endpoint, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ code: createAuthCode.trim() }),
      });
      const data = (await res.json().catch(() => ({}))) as { error?: string };
      if (!res.ok) {
        setCreateAuthError(data.error ?? "提交授权码失败。");
      } else {
        setCreateAuthDone(true);
        setCreateAuthCode("");
        toast.success(`实例 ${draftHiveId} 授权成功，正在从接口拉取可用模型列表...`);
        await refreshAll();
        void fetchLiveModelsForHive(draftHiveId, true, "create");
      }
    } catch {
      setCreateAuthError("网络请求失败，无法提交授权码。");
    } finally {
      setCreateAuthBusy(false);
    }
  }

  async function handleImportCreateCredentials() {
    if (!createAuthCredJson.trim() || createAuthBusy) return;
    setCreateAuthBusy(true);
    setCreateAuthError("");
    try {
      const id = await ensureDraftHiveCreated();
      if (!id) return;
      const isClaude = newHiveProvider === "claude_code";
      const res = await fetch(
        isClaude
          ? `/api/v1/hives/${encodeURIComponent(id)}/auth/import`
          : `/api/v1/hives/${encodeURIComponent(id)}/credentials-import`,
        {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: isClaude
            ? JSON.stringify({ credentials_json: createAuthCredJson.trim() })
            : createAuthCredJson.trim(),
        },
      );
      const data = (await res.json().catch(() => ({}))) as { error?: string };
      if (!res.ok) {
        setCreateAuthError(data.error ?? "导入凭据失败。");
      } else {
        setCreateAuthDone(true);
        toast.success(`实例 ${id} 凭据导入成功，正在从接口拉取可用模型列表...`);
        await refreshAll();
        void fetchLiveModelsForHive(id, true, "create");
      }
    } catch {
      setCreateAuthError("网络请求失败，无法导入凭据。");
    } finally {
      setCreateAuthBusy(false);
    }
  }

  async function handleCreateHive() {
    if (submitting) return;
    const { models: finalModels, error: modelErr } = resolveCreateAllowedModels();
    if (modelErr) {
      toast.error(modelErr);
      return;
    }
    const rawConc = newHiveConcurrency.trim() || "2";
    const parsedConc = /^\d+$/.test(rawConc) ? Number(rawConc) : Number.NaN;
    if (!Number.isInteger(parsedConc) || parsedConc < 0 || parsedConc > 20) {
      toast.error("单号并发上限需填写 0（不限）至 20 之间的整数。");
      return;
    }
    setSubmitting(true);
    try {
      if (draftHiveId) {
        if (finalModels.length > 0) {
          const mRes = await fetch(`/api/v1/hives/${encodeURIComponent(draftHiveId)}/models`, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ allowed_models: finalModels }),
          });
          if (!mRes.ok) {
            const err = (await mRes.json().catch(() => ({}))) as { error?: string };
            toast.error(err.error ?? "保存模型范围失败。");
            return;
          }
        }
        toast.success(
          createAuthDone || draftHive?.status === "READY"
            ? `实例 ${draftHiveId} 已完成授权与配置。`
            : `实例 ${draftHiveId} 已保存，后台将继续等待授权完成。`,
        );
        resetCreateHiveForm();
        setHiveDialogOpen(false);
        await refreshAll();
        return;
      }

      const boundNode = egressNodes.find((n) => n.id === newHiveEgress.trim());
      const res = await fetch("/api/v1/hives", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          label: newHiveLabel.trim(),
          egress_node_id: newHiveEgress.trim(),
          tz: boundNode?.timezone || "",
          lang: boundNode?.lang || "",
          provider: newHiveProvider,
          max_active_concurrency: parsedConc,
          allowed_models: finalModels,
        }),
      });
      if (res.ok) {
        const created = (await res.json().catch(() => ({}))) as {
          account?: { id?: string; provider?: string };
        };
        const createdId = created.account?.id ?? "";
        resetCreateHiveForm();
        setHiveDialogOpen(false);
        toast.success(`已保存订阅 ${createdId}，后续可在列表中点击授权登录。`);
        await refreshAll();
      } else {
        const err = (await res.json().catch(() => ({}))) as { error?: string };
        toast.error(err.error ?? "接入订阅失败。");
      }
    } catch {
      toast.error("网络请求失败，无法保存订阅。");
    } finally {
      setSubmitting(false);
    }
  }

  function openEditHiveDialog(acc: HiveAccount) {
    const cur = acc.allowed_models ?? [];
    setModelsTarget(acc);
    setConcurrencyValue(String(acc.max_active_concurrency ?? 2));
    setEgressBindValue(acc.egress_node_id || "");
    setModelsEditMode(cur.length > 0 ? "custom" : "all");
    setModelsEditChosen([...cur]);
    setModelsEditCustomInput("");
    setModelsEditCustomTouched(cur.length > 0);
    setEditLiveModels([]);
    setEditModelsSource("");
    setEditModelsError("");
    void fetchLiveModelsForHive(acc.id, false, "edit");
  }

  async function handleSaveHiveModels() {
    if (!modelsTarget || submitting) return;
    const rawConc = concurrencyValue.trim();
    const parsedConc = /^\d+$/.test(rawConc) ? Number(rawConc) : Number.NaN;
    if (!Number.isInteger(parsedConc) || parsedConc < 0 || parsedConc > 20) {
      toast.error("单号并发上限需填写 0（不限）至 20 之间的整数。");
      return;
    }

    let modelsPayload: string[] = [];
    if (modelsEditMode === "custom") {
      const merged = [...modelsEditChosen];
      if (modelsEditCustomInput.trim()) {
        const parsed = parseCustomModelTokens(modelsEditCustomInput);
        if (parsed.error) {
          toast.error(parsed.error);
          return;
        }
        for (const id of parsed.ids) {
          if (!merged.includes(id)) merged.push(id);
        }
      }
      if (merged.length === 0) {
        toast.error("选择「仅接入指定模型」时请至少勾选一个模型，或切回「全部可用模型」。");
        return;
      }
      modelsPayload = merged;
    }

    const concChanged = parsedConc !== modelsTarget.max_active_concurrency;
    const nextEgress = egressBindValue.trim();
    const egressChanged = nextEgress !== (modelsTarget.egress_node_id || "");
    const prevModels = modelsTarget.allowed_models ?? [];
    const modelsChanged =
      prevModels.length !== modelsPayload.length ||
      !modelsPayload.every((id) => prevModels.includes(id));

    if (!concChanged && !egressChanged && !modelsChanged) {
      setModelsTarget(null);
      setModelsEditCustomInput("");
      return;
    }

    setSubmitting(true);
    try {
      if (concChanged) {
        const res = await fetch(
          `/api/v1/hives/${encodeURIComponent(modelsTarget.id)}/concurrency`,
          {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ max_active_concurrency: parsedConc }),
          },
        );
        const data = (await res.json().catch(() => ({}))) as { error?: string };
        if (!res.ok) {
          toast.error(data.error ?? "更新单号并发上限失败。");
          return;
        }
      }
      if (egressChanged) {
        const res = await fetch(`/api/v1/hives/${encodeURIComponent(modelsTarget.id)}/egress`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ egress_node_id: nextEgress }),
        });
        const data = (await res.json().catch(() => ({}))) as { error?: string };
        if (!res.ok) {
          toast.error(data.error ?? "更新出口节点失败。");
          return;
        }
      }
      if (modelsChanged) {
        const res = await fetch(`/api/v1/hives/${encodeURIComponent(modelsTarget.id)}/models`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ allowed_models: modelsPayload }),
        });
        const data = (await res.json().catch(() => ({}))) as { error?: string };
        if (!res.ok) {
          toast.error(data.error ?? "保存账号接入模型失败。");
          return;
        }
      }
      toast.success(`订阅 ${modelsTarget.id} 配置已保存并实时生效。`);
      setModelsTarget(null);
      setModelsEditCustomInput("");
      await refreshAll();
    } catch {
      toast.error("网络请求失败，无法保存订阅配置。");
    } finally {
      setSubmitting(false);
    }
  }

  async function handleDeleteHive() {
    if (!deleteTarget || submitting) return;
    setSubmitting(true);
    try {
      const qs = deleteForce ? "?force=true" : "";
      const res = await fetch(
        `/api/v1/hives/${encodeURIComponent(deleteTarget.id)}${qs}`,
        { method: "DELETE" }
      );
      const data = (await res.json().catch(() => ({}))) as {
        error?: string;
        active_requests?: number;
        parked_requests?: number;
      };
      if (!res.ok) {
        if (res.status === 409) {
          setDeleteTarget((prev) =>
            prev
              ? {
                  ...prev,
                  active_requests: data.active_requests ?? Math.max(1, prev.active_requests ?? 0),
                  parked_requests: data.parked_requests ?? prev.parked_requests ?? 0,
                }
              : null
          );
          toast.error(data.error ?? "实例仍有进行中的请求，如确认放弃可勾选强制删除。");
          await refreshAll();
        } else if (res.status === 404) {
          setDeleteTarget(null);
          setDeleteForce(false);
          toast.info("该实例已被移除。");
          await refreshAll();
        } else {
          toast.error(data.error ?? "移除订阅失败。");
        }
        return;
      }
      const deletedId = deleteTarget.id;
      setDeleteTarget(null);
      setDeleteForce(false);
      toast.success(`已彻底移除订阅 ${deletedId} 并清理本地运行时与凭据目录。`);
      await refreshAll();
    } catch {
      toast.error("网络请求失败，无法移除订阅。");
    } finally {
      setSubmitting(false);
    }
  }

  async function handleUpdateHiveConcurrency(e?: React.FormEvent) {
    e?.preventDefault();
    if (!concurrencyTarget || submitting) return;
    const rawConc = concurrencyValue.trim();
    const parsed = /^\d+$/.test(rawConc) ? Number(rawConc) : Number.NaN;
    if (!Number.isInteger(parsed) || parsed < 0 || parsed > 20) {
      toast.error("请输入 0（不限）至 20 之间的整数。");
      return;
    }
    setSubmitting(true);
    try {
      const res = await fetch(`/api/v1/hives/${encodeURIComponent(concurrencyTarget.id)}/concurrency`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ max_active_concurrency: parsed }),
      });
      const data = (await res.json().catch(() => ({}))) as { error?: string };
      if (!res.ok) {
        toast.error(data.error ?? "更新单号并发上限失败。");
      } else {
        toast.success(
          `实例 ${concurrencyTarget.id} 单号并发已更新为 ${parsed === 0 ? "不限" : parsed}（立即生效）。`
        );
        setConcurrencyTarget(null);
        await refreshAll();
      }
    } catch {
      toast.error("网络请求失败，无法更新单号并发上限。");
    } finally {
      setSubmitting(false);
    }
  }

  const authTargetProvider =
    authTargetProviderOverride ??
    hives.find((h) => h.id === authTargetId)?.provider ??
    "claude_code";

  function openAuthDialog(id: string, explicitProvider?: string) {
    setAuthTargetId(id);
    setAuthTargetProviderOverride(explicitProvider ?? null);
    setAuthTab("oauth");
    setAuthUrl("");
    setAuthUserCode("");
    setAuthCode("");
    setAuthCredJson("");
    setAuthError("");
    setCopiedAuthUrl(false);
    setAuthDialogDone(false);
  }

  async function handleStartCLIOAuth() {
    if (!authTargetId || authBusy) return;
    setAuthBusy(true);
    setAuthError("");
    try {
      const isClaude = authTargetProvider === "claude_code";
      const endpoint = isClaude
        ? `/api/v1/hives/${encodeURIComponent(authTargetId)}/auth/start`
        : `/api/v1/hives/${encodeURIComponent(authTargetId)}/device-auth`;
      const res = await fetch(endpoint, { method: "POST" });
      const data = (await res.json().catch(() => ({}))) as {
        auth_url?: string;
        verification_url?: string;
        user_code?: string;
        error?: string;
      };
      const url = data.auth_url ?? data.verification_url;
      if (!res.ok || !url) {
        setAuthError(data.error ?? "获取授权链接失败。");
      } else {
        setAuthUrl(url);
        setAuthUserCode(data.user_code ?? "");
        setCopiedAuthUrl(false);
      }
    } catch {
      setAuthError("网络请求失败，无法获取授权链接。");
    } finally {
      setAuthBusy(false);
    }
  }

  async function handleCompleteCLIOAuth() {
    if (!authTargetId || !authCode.trim() || authBusy) return;
    setAuthBusy(true);
    setAuthError("");
    try {
      const endpoint =
        authTargetProvider === "claude_code"
          ? `/api/v1/hives/${encodeURIComponent(authTargetId)}/auth/complete`
          : `/api/v1/hives/${encodeURIComponent(authTargetId)}/device-auth-complete`;
      const res = await fetch(endpoint, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ code: authCode.trim() }),
      });
      const data = (await res.json().catch(() => ({}))) as { error?: string };
      if (!res.ok) {
        setAuthError(data.error ?? "提交授权码失败。");
      } else {
        toast.success(`实例 ${authTargetId} 授权成功。`);
        setAuthTargetId(null);
        await refreshAll();
      }
    } catch {
      setAuthError("网络请求失败，无法提交授权码。");
    } finally {
      setAuthBusy(false);
    }
  }

  async function handleImportCredentials() {
    if (!authTargetId || !authCredJson.trim() || authBusy) return;
    setAuthBusy(true);
    setAuthError("");
    try {
      const isClaude = authTargetProvider === "claude_code";
      const res = await fetch(
        isClaude
          ? `/api/v1/hives/${encodeURIComponent(authTargetId)}/auth/import`
          : `/api/v1/hives/${encodeURIComponent(authTargetId)}/credentials-import`,
        {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: isClaude
            ? JSON.stringify({ credentials_json: authCredJson.trim() })
            : authCredJson.trim(),
        },
      );
      const data = (await res.json().catch(() => ({}))) as { error?: string };
      if (!res.ok) {
        setAuthError(data.error ?? "导入凭据失败。");
      } else {
        toast.success(`实例 ${authTargetId} 凭据已安全导入。`);
        setAuthTargetId(null);
        await refreshAll();
      }
    } catch {
      setAuthError("网络请求失败，无法导入凭据。");
    } finally {
      setAuthBusy(false);
    }
  }

  async function handleRefreshHiveUsage(id: string) {
    if (refreshingUsageId === id) return;
    setRefreshingUsageId(id);
    try {
      const res = await fetch(`/api/v1/hives/${encodeURIComponent(id)}/usage`, {
        method: "POST",
      });
      const data = (await res.json().catch(() => ({}))) as {
        quota_5h_used_pct?: number;
        quota_7d_used_pct?: number;
        error?: string;
      };
      if (res.ok) {
        const p5 = Number((data.quota_5h_used_pct ?? 0).toFixed(1));
        const p7 = Number((data.quota_7d_used_pct ?? 0).toFixed(1));
        toast.success(`实例 ${id} 配额已更新：5h ${p5}% / 7d ${p7}%`);
        await refreshAll();
      } else {
        toast.error(data.error ?? "刷新用量失败。");
      }
    } catch {
      toast.error("网络请求失败，无法刷新用量。");
    } finally {
      setRefreshingUsageId(null);
    }
  }

  async function handleRefreshAllHiveUsage() {
    if (refreshingAllUsage) return;
    const targets = filteredHives.filter((h) => h.status === "READY");
    if (targets.length === 0) {
      toast.info("当前列表中没有处于 READY 状态的实例。");
      return;
    }
    setRefreshingAllUsage(true);
    let okCount = 0;
    let failCount = 0;
    try {
      await Promise.all(
        targets.map(async (h) => {
          try {
            const res = await fetch(`/api/v1/hives/${encodeURIComponent(h.id)}/usage`, {
              method: "POST",
            });
            if (res.ok) okCount++;
            else failCount++;
          } catch {
            failCount++;
          }
        }),
      );
      await refreshAll();
      if (failCount === 0) {
        toast.success(`已刷新 ${okCount} 个实例的实时用量`);
      } else {
        toast.warning(`已刷新 ${okCount} 个实例，${failCount} 个刷新失败`);
      }
    } finally {
      setRefreshingAllUsage(false);
    }
  }

  async function handleRestartHivePod(id: string) {
    if (submitting) return;
    setSubmitting(true);
    try {
      const res = await fetch(`/api/v1/hives/${encodeURIComponent(id)}/start`, {
        method: "POST",
      });
      const data = (await res.json().catch(() => ({}))) as { container?: string; error?: string };
      if (res.ok) {
        toast.success(
          String(data.container ?? "").startsWith("local:")
            ? `实例 ${id} 已启动进程内运行时`
            : `实例 ${id} 已重新拉起隔离容器 ${data.container ?? ""}`,
        );
        await refreshAll();
      } else {
        toast.error(data.error ?? "重新拉起实例失败。");
      }
    } catch {
      toast.error("网络请求失败，无法重新拉起实例。");
    } finally {
      setSubmitting(false);
    }
  }

  async function handleProbeEgress(id: string) {
    if (submitting) return;
    setSubmitting(true);
    try {
      const res = await fetch(`/api/v1/egress/nodes/${encodeURIComponent(id)}/probe`, {
        method: "POST",
      });
      const data = (await res.json().catch(() => ({}))) as {
        probe?: { ip: string; country: string; latency_ms: number };
        error?: string;
      };
      if (res.ok && data.probe) {
        toast.success(
          `节点 ${id} 体检通过：出口 IP ${data.probe.ip} (${data.probe.country || "未知"})，延迟 ${data.probe.latency_ms} ms。`
        );
        await refreshAll();
      } else {
        toast.error(`节点 ${id} 体检失败：${data.error ?? "代理不可达"}`);
        await refreshAll();
      }
    } catch {
      toast.error("网络请求失败，无法执行出口节点体检。");
    } finally {
      setSubmitting(false);
    }
  }

  function closeAuthDialog() {
    if (authTargetId && authUrl) {
      void fetch(`/api/v1/hives/${encodeURIComponent(authTargetId)}/auth/cancel`, {
        method: "POST",
      }).catch(() => undefined);
    }
    setAuthTargetId(null);
  }

  async function handleTransitionHive(id: string, to: string) {
    if (pendingActionId === id) return;
    setPendingActionId(id);
    try {
      const res = await fetch(`/api/v1/hives/${encodeURIComponent(id)}/transition`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ to }),
      });
      if (res.ok) {
        toast.success(`实例 ${id} 已切换至「${statusLabel(to)}」。`);
        await refreshAll();
      } else {
        const err = (await res.json().catch(() => ({}))) as { error?: string };
        toast.error(err.error ?? "状态流转被状态机拒绝。");
      }
    } catch {
      toast.error("网络请求失败，无法切换实例状态。");
    } finally {
      setPendingActionId(null);
    }
  }

  async function handleResetIdentity(id: string) {
    if (submitting) return;
    setSubmitting(true);
    try {
      const chosenNode = egressNodes.find((n) => n.id === resetNewEgress);
      const res = await fetch(`/api/v1/hives/${encodeURIComponent(id)}/reset-identity`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          new_egress_node_id: resetNewEgress,
          tz: chosenNode?.timezone || "",
          lang: chosenNode?.lang || "",
        }),
      });
      if (res.ok) {
        setResetTarget(null);
        setResetNewEgress("");
        toast.success(`实例 ${id} 已完成一键换机并归档旧数据卷，请重新登录授权。`);
        await refreshAll();
      } else {
        const err = (await res.json().catch(() => ({}))) as { error?: string };
        toast.error(err.error ?? "一键换机失败。");
      }
    } catch {
      toast.error("网络请求失败，无法执行一键换机。");
    } finally {
      setSubmitting(false);
    }
  }

  async function handleCreateEgress() {
    if (!newEgressId.trim() || submitting) return;
    if (egressMode === "yaml" && !newEgressYaml.trim()) return;
    if (egressMode === "uri" && !newEgressUri.trim()) return;
    setSubmitting(true);
    try {
      const payload =
        egressMode === "yaml"
          ? {
              id: newEgressId.trim(),
              name: newEgressId.trim(),
              raw_yaml: newEgressYaml.replace(/^(?:\r?\n)+|\s+$/g, ""),
            }
          : {
              id: newEgressId.trim(),
              name: newEgressId.trim(),
              proxy_uri: newEgressUri.trim(),
            };
      const res = await fetch("/api/v1/egress/nodes", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(payload),
      });
      if (res.ok) {
        setNewEgressId("");
        setNewEgressUri("");
        setNewEgressYaml("");
        setEgressDialogOpen(false);
        toast.success("已加密保存出口节点。");
        await refreshAll();
      } else {
        const err = (await res.json().catch(() => ({}))) as { error?: string };
        toast.error(err.error ?? "录入出口节点失败。");
      }
    } catch {
      toast.error("网络请求失败，无法录入出口节点。");
    } finally {
      setSubmitting(false);
    }
  }

  async function handleDeleteEgress(id: string) {
    if (submitting) return;
    setSubmitting(true);
    try {
      const res = await fetch(`/api/v1/egress/nodes/${encodeURIComponent(id)}`, {
        method: "DELETE",
      });
      if (res.ok) {
        toast.success(`已删除出口节点 ${id}。`);
        await refreshAll();
      } else {
        const err = (await res.json().catch(() => ({}))) as { error?: string };
        toast.error(err.error ?? "删除出口节点失败。");
      }
    } catch {
      toast.error("网络请求失败，无法删除出口节点。");
    } finally {
      setSubmitting(false);
    }
  }

  async function handleUpdateHiveEgress() {
    if (!egressBindTarget || submitting) return;
    setSubmitting(true);
    try {
      const res = await fetch(
        `/api/v1/hives/${encodeURIComponent(egressBindTarget.id)}/egress`,
        {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ egress_node_id: egressBindValue }),
        }
      );
      const data = (await res.json().catch(() => ({}))) as {
        restarted?: boolean;
        error?: string;
      };
      if (res.ok) {
        toast.success(
          egressBindValue
            ? `实例 ${egressBindTarget.id} 已绑定出口 ${egressBindValue}${data.restarted ? "（已热重启容器生效）" : ""}。`
            : `实例 ${egressBindTarget.id} 已解除出口绑定。`
        );
        setEgressBindTarget(null);
        await refreshAll();
      } else {
        toast.error(data.error ?? "更新绑定出口失败。");
      }
    } catch {
      toast.error("网络请求失败，无法更新绑定出口。");
    } finally {
      setSubmitting(false);
    }
  }

  async function handleCreateKey() {
    if (!newKeyName.trim() || submitting) return;
    setSubmitting(true);
    try {
      const id = "gk-" + Date.now().toString(36);
      const res = await fetch("/api/v1/gateway-keys", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          id,
          name: newKeyName.trim(),
          allowed_providers: ["claude_code", "codex", "grok", "agy"],
          rpm_limit: 120,
          concurrency_limit: 20,
        }),
      });
      if (res.ok) {
        const data = (await res.json()) as { secret: string };
        setMintedSecret(data.secret);
        setCopiedSecret(false);
        setNewKeyName("");
        await refreshAll();
      } else {
        const err = (await res.json().catch(() => ({}))) as { error?: string };
        toast.error(err.error ?? "签发访问密钥失败。");
      }
    } catch {
      toast.error("网络请求失败，无法签发访问密钥。");
    } finally {
      setSubmitting(false);
    }
  }

  async function handleRevokeKey(id: string, name: string) {
    if (pendingActionId === id) return;
    setPendingActionId(id);
    try {
      const res = await fetch(`/api/v1/gateway-keys/${encodeURIComponent(id)}`, {
        method: "DELETE",
      });
      if (res.ok) {
        toast.success(`访问密钥 ${name} 已吊销。`);
        await refreshAll();
      } else {
        const err = (await res.json().catch(() => ({}))) as { error?: string };
        toast.error(err.error ?? "吊销密钥失败。");
      }
    } catch {
      toast.error("网络请求失败，无法吊销密钥。");
    } finally {
      setPendingActionId(null);
    }
  }

  async function handleCheckRuntimeUpdates() {
    if (checkingUpdates) return;
    setCheckingUpdates(true);
    try {
      const res = await fetch("/api/v1/runtimes/check-updates");
      const data = (await res.json().catch(() => ({}))) as {
        tools?: RuntimeUpdateInfo[];
        error?: string;
      };
      if (!res.ok) {
        toast.error(data.error ?? "检查更新失败。");
        return;
      }
      const next: Record<string, RuntimeUpdateInfo> = {};
      let updateCount = 0;
      let errCount = 0;
      for (const item of data.tools ?? []) {
        next[item.tool] = item;
        if (item.has_update) updateCount++;
        if (item.error) errCount++;
      }
      setRuntimeUpdates(next);
      if (updateCount > 0) {
        toast.success(`检查完成：发现 ${updateCount} 个 CLI 有可用更新。`);
      } else if (errCount > 0) {
        toast.warning(`检查完成，但有 ${errCount} 个工具查询最新版本失败。`);
      } else {
        toast.success("检查完成：已安装的 CLI 均为最新版本。");
      }
    } catch {
      toast.error("网络请求失败，无法检查更新。");
    } finally {
      setCheckingUpdates(false);
    }
  }

  async function handleStageRuntime(overrideTool?: string, overrideVersion?: string) {
    if (submitting) return;
    const tool = overrideTool ?? newRuntimeTool;
    const version = overrideVersion ?? (newRuntimeVersion.trim() || "latest");
    setSubmitting(true);
    setStagingTool(tool);
    try {
      const res = await fetch("/api/v1/runtimes/stage", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          tool,
          version,
          abi: newRuntimeAbi,
          activate: true,
        }),
      });
      const data = (await res.json().catch(() => ({}))) as {
        staged?: StagedRuntime;
        error?: string;
      };
      if (res.ok && data.staged) {
        setRuntimeDialogOpen(false);
        setRuntimeUpdates((prev) => {
          const cur = prev[tool];
          if (!cur) return prev;
          return {
            ...prev,
            [tool]: {
              ...cur,
              current_version: data.staged!.version,
              has_update: Boolean(cur.latest_version && cur.latest_version !== data.staged!.version),
            },
          };
        });
        toast.success(
          `已安装并设为默认：${data.staged.tool ?? tool} v${data.staged.version} (${data.staged.abi})`,
        );
        await refreshAll();
      } else {
        toast.error(data.error ?? "安装或拉取官方运行时失败。");
      }
    } catch {
      toast.error("网络请求失败，无法拉取官方运行时。");
    } finally {
      setSubmitting(false);
      setStagingTool(null);
    }
  }

  async function handleActivateRuntime(tool: string, version: string, rollingRestart: boolean) {
    if (submitting) return;
    setSubmitting(true);
    try {
      const res = await fetch("/api/v1/runtimes/activate", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          tool: tool || "claude",
          version,
          rolling_restart: rollingRestart,
        }),
      });
      const data = (await res.json().catch(() => ({}))) as {
        restarted_ids?: string[];
        failed?: Record<string, string>;
        error?: string;
      };
      if (res.ok) {
        if (rollingRestart) {
          const okCount = data.restarted_ids?.length ?? 0;
          const failCount = Object.keys(data.failed ?? {}).length;
          toast.success(
            `已切换默认版本为 ${tool || "claude"} ${version}（已滚动重启 ${okCount} 个实例${failCount > 0 ? `，失败 ${failCount} 个` : ""}）。`,
          );
        } else {
          toast.success(`已将 ${tool || "claude"} ${version} 设为默认生效版本（重启或新建实例生效）。`);
        }
        await refreshAll();
      } else {
        toast.error(data.error ?? "切换默认版本失败。");
      }
    } catch {
      toast.error("网络请求失败，无法切换默认版本。");
    } finally {
      setSubmitting(false);
    }
  }

  function openGuardConfigDialog() {
    setGuardFormMode(guardConfig?.mode ?? "off");
    setGuardFormUrl(guardConfig?.api_url ?? "");
    setGuardFormModel(guardConfig?.model || "deepseek-chat");
    setGuardFormKey("");
    setGuardDialogOpen(true);
  }

  async function handleTestGuardConfig() {
    if (guardTesting) return;
    setGuardTesting(true);
    try {
      const res = await fetch("/api/v1/guard/test", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          api_url: guardFormUrl.trim(),
          model: guardFormModel.trim(),
          api_key: guardFormKey.trim(),
        }),
      });
      const data = (await res.json().catch(() => ({}))) as {
        ok?: boolean;
        verdict?: string;
        latency_ms?: number;
        error?: string;
      };
      if (res.ok && data.ok) {
        toast.success(`L2 语义模型连通正常（判定 ${data.verdict}，耗时 ${data.latency_ms ?? 0} ms）`);
      } else {
        toast.error(data.error ?? "L2 语义模型连通测试失败。");
      }
    } catch {
      toast.error("网络请求失败，无法测试 L2 语义模型。");
    } finally {
      setGuardTesting(false);
    }
  }

  async function handleSaveGuardConfig() {
    if (submitting) return;
    setSubmitting(true);
    try {
      const res = await fetch("/api/v1/guard/config", {
        method: "PUT",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          mode: guardFormMode,
          api_url: guardFormUrl.trim(),
          model: guardFormModel.trim(),
          api_key: guardFormKey.trim(),
        }),
      });
      const data = (await res.json().catch(() => ({}))) as GuardConfigData & { error?: string };
      if (res.ok) {
        setGuardConfig(data);
        setGuardFormKey("");
        setGuardDialogOpen(false);
        toast.success(
          data.mode === "off"
            ? "已关闭 L2 语义裁判（仅运行 L1 本地规则）。"
            : `L2 语义裁判已热更新生效（${data.mode === "shadow" ? "影子观察模式" : "正式拦截模式"}）。`
        );
        await refreshAll();
      } else {
        toast.error(data.error ?? "保存安全护栏配置失败。");
      }
    } catch {
      toast.error("网络请求失败，无法保存安全护栏配置。");
    } finally {
      setSubmitting(false);
    }
  }

  async function copyText(text: string, onSuccess: () => void) {
    if (!text) return;
    try {
      await navigator.clipboard.writeText(text);
      onSuccess();
    } catch {
      toast.error("无法写入剪贴板，请手动复制。");
    }
  }

  async function copySecret() {
    await copyText(mintedSecret, () => setCopiedSecret(true));
  }

  const currentNav = NAV_ITEMS.find((n) => n.id === section)!;

  useEffect(() => {
    if (!mobileMenuOpen) return;
    const prevOverflow = document.body.style.overflow;
    document.body.style.overflow = "hidden";

    const handleKeyDown = (e: KeyboardEvent) => {
      if (e.key === "Escape") {
        setMobileMenuOpen(false);
      }
    };
    const mq = window.matchMedia("(min-width: 768px)");
    const handleBreakpoint = (e: MediaQueryListEvent) => {
      if (e.matches) {
        setMobileMenuOpen(false);
      }
    };

    window.addEventListener("keydown", handleKeyDown);
    mq.addEventListener("change", handleBreakpoint);
    return () => {
      document.body.style.overflow = prevOverflow;
      window.removeEventListener("keydown", handleKeyDown);
      mq.removeEventListener("change", handleBreakpoint);
    };
  }, [mobileMenuOpen]);

  if (sessionState === "checking") {
    return (
      <div className="flex min-h-screen items-center justify-center bg-[var(--background)] text-[var(--muted-foreground)]">
        <Toaster position="top-right" richColors closeButton />
        <div className="flex items-center gap-2.5 text-sm">
          <img src="/favicon.svg" alt="Apiary" className="h-6 w-6 animate-pulse" />
          <span>正在校验会话...</span>
        </div>
      </div>
    );
  }

  if (sessionState === "locked") {
    return (
      <div className="relative flex min-h-screen flex-col items-center justify-center overflow-hidden bg-[var(--background)] px-4 py-12 text-[var(--foreground)]">
        <Toaster position="top-right" richColors closeButton />

        {/* Crisp architectural drafting grid with cobalt highlight */}
        <div
          aria-hidden="true"
          className="pointer-events-none absolute inset-0 opacity-[0.45]"
          style={{
            backgroundImage:
              "radial-gradient(circle at 50% 38%, rgba(37,99,235,0.10) 0%, transparent 55%), linear-gradient(to right, rgba(15,23,42,0.04) 1px, transparent 1px), linear-gradient(to bottom, rgba(15,23,42,0.04) 1px, transparent 1px)",
            backgroundSize: "100% 100%, 40px 40px, 40px 40px",
          }}
        />

        <div className="relative z-10 w-full max-w-[400px]">
          <div className="rounded-2xl border border-[var(--border)] bg-[var(--card)] p-8 shadow-[0_20px_50px_-20px_rgba(15,23,42,0.14)]">
            <div className="flex flex-col items-center text-center">
              <div className="flex h-14 w-14 items-center justify-center rounded-2xl border border-[var(--border)] bg-[var(--background)] p-2.5 shadow-2xs">
                <img src="/favicon.svg" alt="Apiary Logo" className="h-full w-full" />
              </div>
              <h1 className="mt-4 text-2xl font-bold tracking-[-0.03em] text-[var(--foreground)]">
                Apiary
              </h1>
              <p className="mt-1 text-[13px] text-[var(--muted-foreground)]">
                订阅隔离池与多协议桥接控制台
              </p>
            </div>

            <form className="mt-7 space-y-4" onSubmit={(e) => void handleAdminLogin(e)}>
              <div className="space-y-1.5">
                <label htmlFor="apiary-access-code" className="flex items-center gap-1.5 text-[13px] font-medium">
                  <Lock className="h-3.5 w-3.5 text-[var(--accent)]" />
                  访问授权码
                </label>
                <div className="relative">
                  <Input
                    id="apiary-access-code"
                    type={showLoginCode ? "text" : "password"}
                    autoFocus
                    autoComplete="current-password"
                    value={loginCode}
                    onChange={(e) => {
                      setLoginCode(e.target.value);
                      if (loginError) setLoginError("");
                    }}
                    placeholder="输入授权码解锁控制台"
                    className="h-10 pr-10 font-mono text-[13px]"
                  />
                  <button
                    type="button"
                    tabIndex={-1}
                    onClick={() => setShowLoginCode((v) => !v)}
                    className="absolute right-2.5 top-1/2 -translate-y-1/2 rounded p-1 text-[var(--muted-foreground)] transition-colors hover:text-[var(--foreground)]"
                    aria-label={showLoginCode ? "隐藏授权码" : "显示授权码"}
                  >
                    {showLoginCode ? <EyeOff className="h-4 w-4" /> : <Eye className="h-4 w-4" />}
                  </button>
                </div>
              </div>

              {loginError && (
                <div className="rounded-lg border border-red-200 bg-red-50 px-3 py-2 text-[13px] text-red-800">
                  {loginError}
                </div>
              )}

              <Button
                type="submit"
                variant="accent"
                className="h-10 w-full text-sm font-medium"
                disabled={loginBusy || !loginCode.trim()}
              >
                {loginBusy ? "正在验证..." : "解锁进入"}
              </Button>
            </form>

            <div className="mt-6 border-t border-[var(--border)] pt-4 text-center text-xs leading-relaxed text-[var(--muted-foreground)]">
              无需账号名，输入宿主机配置的授权码即可登录（会话保持 30 天，亦支持 <code className="rounded bg-[var(--muted)] px-1 py-0.5 font-mono">/?k=授权码</code> 一键免输跳转）
            </div>
          </div>
        </div>
      </div>
    );
  }

  return (
    <div className="flex min-h-screen flex-col bg-[var(--background)] text-[var(--foreground)] md:flex-row">
      <Toaster position="top-right" richColors closeButton />
      {/* Desktop Sidebar: dark architectural slate navigation */}
      <aside className="hidden w-60 shrink-0 flex-col overflow-hidden border-r border-[var(--sidebar-border)] bg-[var(--sidebar-bg)] text-[var(--sidebar-foreground)] md:sticky md:top-0 md:flex md:h-screen md:max-h-screen">
        <div className="flex h-16 shrink-0 items-center gap-3 px-5">
          <div className="flex h-9 w-9 shrink-0 items-center justify-center rounded-xl bg-white/[0.06] p-1.5 ring-1 ring-white/10">
            <img src="/favicon.svg" alt="Apiary Logo" className="h-full w-full" />
          </div>
          <div className="min-w-0">
            <div className="font-display text-base font-bold tracking-[-0.03em] text-white">
              Apiary
            </div>
            <div className="text-xs text-[var(--sidebar-muted)]">
              Control Plane
            </div>
          </div>
        </div>
        <div className="h-px w-full bg-[var(--sidebar-border)]" />
        <nav className="min-h-0 flex-1 space-y-1 overflow-y-auto p-3">
          {NAV_ITEMS.map((item) => {
            const Icon = item.icon;
            const active = section === item.id;
            return (
              <button
                key={item.id}
                onClick={() => setSection(item.id)}
                className={`group relative flex w-full items-center gap-2.5 rounded-lg px-3 py-2 text-sm transition-[background-color,color] duration-150 ${
                  active
                    ? "bg-[var(--sidebar-active-bg)] font-semibold text-white"
                    : "text-[var(--sidebar-muted)] hover:bg-white/[0.05] hover:text-[var(--sidebar-foreground)]"
                }`}
              >
                {active && (
                  <span className="absolute left-0 top-1/2 h-4 w-[3px] -translate-y-1/2 rounded-r-full bg-[#3b82f6]" />
                )}
                <Icon
                  className={`h-4 w-4 shrink-0 ${
                    active ? "text-[#60a5fa]" : "text-[var(--sidebar-muted)] group-hover:text-[var(--sidebar-foreground)]"
                  }`}
                />
                <span>{item.label}</span>
              </button>
            );
          })}
        </nav>
        <div className="h-px w-full bg-[var(--sidebar-border)]" />
        <div className="shrink-0 space-y-2.5 bg-[var(--sidebar-surface)]/70 px-5 py-3.5 text-xs text-[var(--sidebar-muted)]">
          <div className="space-y-1.5">
            <div className="flex items-center justify-between">
              <span>事件通道</span>
              <span className="inline-flex items-center gap-1.5 font-medium text-[var(--sidebar-foreground)]">
                <span
                  className={`h-1.5 w-1.5 rounded-full ${
                    sseConnected ? "bg-emerald-400" : "bg-amber-400"
                  }`}
                />
                {sseConnected ? "已连接" : "重连中"}
              </span>
            </div>
            <div className="flex items-center justify-between">
              <span>网络平面</span>
              <span className="inline-flex items-center gap-1.5 font-medium text-[var(--sidebar-foreground)]">
                <span
                  className={`h-1.5 w-1.5 rounded-full ${
                    overview?.netd_connected ? "bg-emerald-400" : "bg-slate-500"
                  }`}
                />
                {overview?.netd_connected ? "在线" : "离线"}
              </span>
            </div>
          </div>
          {authRequired && (
            <button
              type="button"
              onClick={() => void handleAdminLogout()}
              className="inline-flex items-center gap-1.5 pt-1 text-xs font-medium text-[var(--sidebar-muted)] transition-colors hover:text-white"
            >
              <LogOut className="h-3.5 w-3.5" />
              退出登录
            </button>
          )}
        </div>
      </aside>

      {/* Mobile Sticky Top Bar */}
      <header className="sticky top-0 z-30 flex h-14 items-center justify-between gap-2 border-b border-[var(--sidebar-border)] bg-[var(--sidebar-bg)]/95 px-3 text-[var(--sidebar-foreground)] backdrop-blur-md md:hidden">
        <div className="flex min-w-0 items-center gap-2">
          <button
            type="button"
            onClick={() => setMobileMenuOpen(true)}
            aria-label="打开导航菜单"
            aria-expanded={mobileMenuOpen}
            aria-controls="mobile-nav-drawer"
            className="inline-flex h-10 w-10 shrink-0 items-center justify-center rounded-lg text-[var(--sidebar-foreground)] transition-colors hover:bg-white/[0.08] active:bg-white/[0.12] focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-[#60a5fa]"
          >
            <Menu className="h-5 w-5" />
          </button>
          <div className="flex h-7 w-7 shrink-0 items-center justify-center rounded-lg bg-white/[0.08] p-1 ring-1 ring-white/10">
            <img src="/favicon.svg" alt="Apiary Logo" className="h-full w-full" />
          </div>
          <div className="flex min-w-0 items-center gap-1.5">
            <span className="font-display shrink-0 text-[15px] font-bold tracking-[-0.03em] text-white">
              Apiary
            </span>
            <span className="text-[var(--sidebar-muted)]/60">/</span>
            <span className="truncate text-[13px] font-medium text-[var(--sidebar-foreground)]">
              {currentNav.label}
            </span>
          </div>
        </div>
        <Button
          variant="ghost"
          size="sm"
          className="h-9 shrink-0 border border-white/15 bg-white/[0.06] px-2.5 text-white hover:bg-white/[0.12] hover:text-white"
          onClick={() => void refreshAll()}
          aria-label="刷新数据"
        >
          <RefreshCw className={`h-3.5 w-3.5 ${refreshing ? "animate-spin" : ""}`} />
          <span className="text-xs">刷新</span>
        </Button>
      </header>

      {/* Mobile Slide-Over Navigation Drawer */}
      {mobileMenuOpen && (
        <div className="fixed inset-0 z-50 flex md:hidden">
          <div
            aria-hidden="true"
            onClick={() => setMobileMenuOpen(false)}
            className="animate-mobile-backdrop-in fixed inset-0 bg-[#020617]/60 backdrop-blur-[2px]"
          />
          <aside
            id="mobile-nav-drawer"
            role="dialog"
            aria-modal="true"
            aria-label="导航菜单"
            className="animate-mobile-drawer-in relative z-10 flex h-full w-72 max-w-[82vw] flex-col overflow-hidden border-r border-[var(--sidebar-border)] bg-[var(--sidebar-bg)] text-[var(--sidebar-foreground)] shadow-2xl"
          >
            <div className="flex h-14 shrink-0 items-center justify-between gap-2 px-4">
              <div className="flex min-w-0 items-center gap-2.5">
                <div className="flex h-8 w-8 shrink-0 items-center justify-center rounded-xl bg-white/[0.06] p-1.5 ring-1 ring-white/10">
                  <img src="/favicon.svg" alt="Apiary Logo" className="h-full w-full" />
                </div>
                <div className="min-w-0">
                  <div className="font-display text-base font-bold leading-tight tracking-[-0.03em] text-white">
                    Apiary
                  </div>
                  <div className="text-[11px] text-[var(--sidebar-muted)]">
                    Control Plane
                  </div>
                </div>
              </div>
              <button
                type="button"
                onClick={() => setMobileMenuOpen(false)}
                aria-label="关闭导航菜单"
                className="inline-flex h-9 w-9 shrink-0 items-center justify-center rounded-lg text-[var(--sidebar-muted)] transition-colors hover:bg-white/[0.08] hover:text-white focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-[#60a5fa]"
              >
                <X className="h-5 w-5" />
              </button>
            </div>
            <div className="h-px w-full bg-[var(--sidebar-border)]" />
            <nav className="min-h-0 flex-1 space-y-1 overflow-y-auto p-3">
              {NAV_ITEMS.map((item) => {
                const Icon = item.icon;
                const active = section === item.id;
                return (
                  <button
                    key={item.id}
                    type="button"
                    onClick={() => {
                      setSection(item.id);
                      setMobileMenuOpen(false);
                    }}
                    className={`group relative flex w-full items-center gap-3 rounded-lg px-3 py-2.5 text-sm transition-[background-color,color] duration-150 ${
                      active
                        ? "bg-[var(--sidebar-active-bg)] font-semibold text-white"
                        : "text-[var(--sidebar-muted)] hover:bg-white/[0.05] hover:text-[var(--sidebar-foreground)]"
                    }`}
                  >
                    {active && (
                      <span className="absolute left-0 top-1/2 h-5 w-[3px] -translate-y-1/2 rounded-r-full bg-[#3b82f6]" />
                    )}
                    <Icon
                      className={`h-4 w-4 shrink-0 ${
                        active
                          ? "text-[#60a5fa]"
                          : "text-[var(--sidebar-muted)] group-hover:text-[var(--sidebar-foreground)]"
                      }`}
                    />
                    <span>{item.label}</span>
                  </button>
                );
              })}
            </nav>
            <div className="h-px w-full bg-[var(--sidebar-border)]" />
            <div className="shrink-0 space-y-2.5 bg-[var(--sidebar-surface)]/70 px-5 py-4 text-xs text-[var(--sidebar-muted)]">
              <div className="space-y-1.5">
                <div className="flex items-center justify-between">
                  <span>事件通道</span>
                  <span className="inline-flex items-center gap-1.5 font-medium text-[var(--sidebar-foreground)]">
                    <span
                      className={`h-1.5 w-1.5 rounded-full ${
                        sseConnected ? "bg-emerald-400" : "bg-amber-400"
                      }`}
                    />
                    {sseConnected ? "已连接" : "重连中"}
                  </span>
                </div>
                <div className="flex items-center justify-between">
                  <span>网络平面</span>
                  <span className="inline-flex items-center gap-1.5 font-medium text-[var(--sidebar-foreground)]">
                    <span
                      className={`h-1.5 w-1.5 rounded-full ${
                        overview?.netd_connected ? "bg-emerald-400" : "bg-slate-500"
                      }`}
                    />
                    {overview?.netd_connected ? "在线" : "离线"}
                  </span>
                </div>
              </div>
              {authRequired && (
                <button
                  type="button"
                  onClick={() => {
                    setMobileMenuOpen(false);
                    void handleAdminLogout();
                  }}
                  className="inline-flex items-center gap-1.5 pt-1 text-xs font-medium text-[var(--sidebar-muted)] transition-colors hover:text-white"
                >
                  <LogOut className="h-3.5 w-3.5" />
                  退出登录
                </button>
              )}
            </div>
          </aside>
        </div>
      )}

      {/* Main Workspace */}
      <main className="min-w-0 flex-1 px-4 py-4 sm:px-6 sm:py-6 md:px-8 md:py-8 lg:px-10">
        <div className="w-full max-w-[1600px]">
          {/* Page Header */}
          <header className="mb-5 flex flex-wrap items-center justify-between gap-3 sm:mb-6 sm:gap-4">
            <h1 className="text-xl font-semibold leading-tight tracking-[-0.03em] text-[var(--foreground)] sm:text-2xl md:text-[28px]">
              {currentNav.label}
            </h1>
            <div className="flex flex-wrap items-center gap-2 sm:gap-2.5">
              {section === "hives" && (
                <Dialog
                  open={hiveDialogOpen}
                  onOpenChange={(open) => {
                    if (!open && submitting) return;
                    setHiveDialogOpen(open);
                    if (open && !draftHiveId && hiveProviderTab !== "all") {
                      setNewHiveProvider(hiveProviderTab);
                    }
                    if (!open) resetCreateHiveForm();
                  }}
                >
                  <DialogTrigger asChild>
                    <Button variant="accent">
                      <Plus className="h-4 w-4" />
                      接入订阅
                    </Button>
                  </DialogTrigger>
                  <DialogContent className="max-h-[90vh] max-w-2xl overflow-y-auto">
                    <DialogHeader>
                      <DialogTitle>接入新订阅</DialogTitle>
                      <DialogDescription>
                        在一个页面完成平台选择、账号登录授权与模型范围配置。
                      </DialogDescription>
                    </DialogHeader>
                    <div className="space-y-4 py-1">
                      {/* 1. 选择平台与基本配置 */}
                      <div className="space-y-3 rounded-lg border border-[var(--border)] bg-[var(--muted)]/20 p-3.5">
                        <div className="space-y-2">
                          <label className="text-[13px] font-medium">选择平台</label>
                          <div
                            className="grid grid-cols-2 gap-2 sm:grid-cols-4"
                            role="radiogroup"
                            aria-label="选择平台"
                          >
                            {[
                              {
                                value: "claude_code",
                                label: "Claude Code",
                                sub: "Anthropic 订阅",
                                badge: "C",
                                badgeClass: "bg-amber-500/15 text-amber-800 border-amber-500/30",
                              },
                              {
                                value: "codex",
                                label: "OpenAI Codex",
                                sub: "ChatGPT 订阅",
                                badge: "O",
                                badgeClass: "bg-emerald-500/15 text-emerald-800 border-emerald-500/30",
                              },
                              {
                                value: "grok",
                                label: "Grok Build",
                                sub: "SuperGrok",
                                badge: "G",
                                badgeClass: "bg-zinc-500/15 text-zinc-800 border-zinc-500/30",
                              },
                              {
                                value: "agy",
                                label: "Antigravity",
                                sub: "Google agy",
                                badge: "A",
                                badgeClass: "bg-blue-500/15 text-blue-800 border-blue-500/30",
                              },
                            ].map((opt) => {
                              const selected = newHiveProvider === opt.value;
                              const locked = Boolean(draftHiveId);
                              return (
                                <button
                                  key={opt.value}
                                  type="button"
                                  role="radio"
                                  aria-checked={selected}
                                  disabled={locked}
                                  onClick={() => {
                                    setNewHiveProvider(opt.value);
                                    setNewHiveModelMode("all");
                                    setNewHiveModels([]);
                                    setNewHiveCustomInput("");
                                    setNewHiveCustomTouched(false);
                                    setCreateAuthError("");
                                  }}
                                  className={`relative flex min-h-[82px] min-w-0 flex-col items-center justify-center gap-1.5 rounded-lg border px-2 py-2.5 text-center transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-[var(--ring)] ${
                                    selected
                                      ? "border-[var(--accent)] bg-[var(--accent-soft)]/55 shadow-xs"
                                      : "border-[var(--border)] bg-[var(--card)] hover:border-[var(--accent)]/40 hover:bg-[var(--muted)]/40"
                                  } ${locked && !selected ? "opacity-50" : ""}`}
                                >
                                  <span
                                    className={`absolute right-2 top-2 flex h-3.5 w-3.5 items-center justify-center rounded-full border ${
                                      selected
                                        ? "border-[var(--accent)] bg-[var(--accent)]"
                                        : "border-[var(--muted-foreground)]/35"
                                    }`}
                                  >
                                    {selected && (
                                      <span className="h-1.5 w-1.5 rounded-full bg-white" />
                                    )}
                                  </span>
                                  <span
                                    className={`flex h-7 w-7 items-center justify-center rounded-md border text-xs font-bold ${opt.badgeClass}`}
                                  >
                                    {opt.badge}
                                  </span>
                                  <span className="min-w-0 max-w-full">
                                    <span className="block truncate text-xs font-semibold text-[var(--foreground)]">
                                      {opt.label}
                                    </span>
                                    <span className="mt-0.5 block truncate text-[10px] text-[var(--muted-foreground)]">
                                      {opt.sub}
                                    </span>
                                  </span>
                                </button>
                              );
                            })}
                          </div>
                        </div>

                        <div className="space-y-1.5">
                          <label className="text-[13px] font-medium">备注名称（可选）</label>
                          <Input
                            value={newHiveLabel}
                            disabled={Boolean(draftHiveId)}
                            onChange={(e) => setNewHiveLabel(e.target.value)}
                            placeholder="留空自动生成，邮箱授权后自动识别"
                          />
                        </div>

                        <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
                          <div className="space-y-1.5">
                            <label className="text-[13px] font-medium">单号并发上限</label>
                            <Input
                              type="number"
                              min={0}
                              max={20}
                              disabled={Boolean(draftHiveId)}
                              value={newHiveConcurrency}
                              onChange={(e) => setNewHiveConcurrency(e.target.value)}
                              placeholder="默认 2（填 0 表示不限）"
                            />
                          </div>
                          <div className="space-y-1.5">
                            <label className="text-[13px] font-medium">
                              绑定出口节点{newHiveProvider === "claude_code" ? "" : "（可选，默认直连）"}
                            </label>
                            <Select
                              value={newHiveEgress || "__none__"}
                              disabled={Boolean(draftHiveId)}
                              onValueChange={(v) => setNewHiveEgress(v === "__none__" ? "" : v)}
                            >
                              <SelectTrigger>
                                <SelectValue placeholder="暂不绑定（直连 / 稍后配置）" />
                              </SelectTrigger>
                              <SelectContent>
                                <SelectItem value="__none__">
                                  {newHiveProvider === "claude_code"
                                    ? "暂不绑定（稍后配置）"
                                    : "不绑定代理（本机直连）"}
                                </SelectItem>
                                {egressNodes.map((node) => {
                                  const tainted = node.tainted_providers.includes(newHiveProvider);
                                  const suffix = [
                                    node.protocol,
                                    node.country || node.last_ip || "未体检",
                                    node.bound_accounts > 0 ? `已绑 ${node.bound_accounts} 号` : "空闲",
                                    tainted ? "已污染" : "",
                                  ]
                                    .filter(Boolean)
                                    .join(" · ");
                                  return (
                                    <SelectItem key={node.id} value={node.id} disabled={tainted}>
                                      {node.id} ({suffix})
                                    </SelectItem>
                                  );
                                })}
                              </SelectContent>
                            </Select>
                          </div>
                        </div>
                      </div>

                      {/* 2. 账号授权（同页完成） */}
                      <div className="space-y-3 rounded-lg border border-[var(--border)] bg-[var(--card)] p-3.5">
                        <div className="flex items-center justify-between gap-2">
                          <span className="text-[13px] font-semibold">账号登录授权</span>
                          {createAuthDone || draftHive?.status === "READY" ? (
                            <Badge variant="success">已授权就绪</Badge>
                          ) : createAuthUrl ? (
                            <Badge variant="warning">等待授权完成</Badge>
                          ) : (
                            <Badge variant="neutral">待授权</Badge>
                          )}
                        </div>

                        {createAuthDone || draftHive?.status === "READY" ? (
                          <div className="flex items-center justify-between gap-3 rounded-md border border-emerald-200 bg-emerald-50 px-3 py-2.5 text-[13px] text-emerald-900">
                            <div className="flex items-center gap-2">
                              <Check className="h-4 w-4 shrink-0 text-emerald-700" />
                              <span>
                                授权成功
                                {draftHive?.email ? `（${draftHive.email}）` : ""}
                                {draftHiveId ? ` · 实例 ${draftHiveId}` : ""}
                              </span>
                            </div>
                            <span className="text-xs text-emerald-700">可在下方确认模型范围后保存</span>
                          </div>
                        ) : (
                          <>
                            <Tabs
                              value={createAuthTab}
                              onValueChange={(v) => {
                                setCreateAuthTab(v as "oauth" | "import");
                                setCreateAuthError("");
                              }}
                            >
                              <TabsList className="w-full">
                                <TabsTrigger value="oauth" className="flex-1">
                                  官方 OAuth 登录
                                </TabsTrigger>
                                <TabsTrigger value="import" className="flex-1">
                                  导入凭据 JSON
                                </TabsTrigger>
                              </TabsList>
                            </Tabs>

                            {createAuthError && (
                              <div className="rounded-md border border-red-200 bg-red-50 px-3 py-2 text-[13px] text-red-800">
                                {createAuthError}
                              </div>
                            )}

                            {createAuthTab === "oauth" ? (
                              !createAuthUrl ? (
                                <div className="flex flex-wrap items-center justify-between gap-3 rounded-md border border-[var(--border)] bg-[var(--muted)]/40 px-3 py-2.5 text-[13px] text-[var(--muted-foreground)]">
                                  <span>
                                    点击生成 {providerLabel(newHiveProvider)} 官方授权链接，完成登录后将自动更新状态。
                                  </span>
                                  <Button
                                    variant="accent"
                                    size="sm"
                                    disabled={createAuthBusy}
                                    onClick={() => void handleStartCreateOAuth()}
                                  >
                                    {createAuthBusy ? "正在生成..." : "获取官方授权链接"}
                                  </Button>
                                </div>
                              ) : (
                                <div className="min-w-0 space-y-2.5">
                                  <div className="flex min-w-0 items-center gap-2 overflow-hidden rounded-md border border-[var(--border)] bg-[var(--muted)]/50 p-2.5">
                                    <span className="min-w-0 flex-1 truncate font-mono text-[13px] text-[var(--foreground)]">
                                      {createAuthUrl}
                                    </span>
                                    <Button
                                      variant="outline"
                                      size="sm"
                                      className="shrink-0"
                                      onClick={() =>
                                        void copyText(createAuthUrl, () => setCopiedCreateAuthUrl(true))
                                      }
                                    >
                                      {copiedCreateAuthUrl ? (
                                        <Check className="h-3.5 w-3.5" />
                                      ) : (
                                        <Copy className="h-3.5 w-3.5" />
                                      )}
                                      {copiedCreateAuthUrl ? "已复制" : "复制"}
                                    </Button>
                                    {createAuthUrl.startsWith("https://") && (
                                      <Button asChild variant="accent" size="sm" className="shrink-0">
                                        <a href={createAuthUrl} target="_blank" rel="noopener noreferrer">
                                          <ExternalLink className="h-3.5 w-3.5" />
                                          打开登录
                                        </a>
                                      </Button>
                                    )}
                                  </div>
                                  {createAuthUserCode && (
                                    <div className="flex items-center justify-between rounded-md border border-[var(--border)] bg-[var(--muted)]/50 px-3 py-2 text-[13px]">
                                      <span className="text-[var(--muted-foreground)]">
                                        设备验证码（User Code）
                                      </span>
                                      <span className="font-mono text-[15px] font-semibold tracking-wider text-[var(--foreground)]">
                                        {createAuthUserCode}
                                      </span>
                                    </div>
                                  )}
                                  {newHiveProvider === "codex" || newHiveProvider === "grok" ? (
                                    <div className="flex items-center gap-2 text-xs text-[var(--muted-foreground)]">
                                      <RefreshCw className="h-3.5 w-3.5 animate-spin text-[var(--accent)]" />
                                      <span>
                                        请在浏览器打开上方链接完成登录，系统正在自动轮询授权状态，成功后此处会立即更新。
                                      </span>
                                    </div>
                                  ) : (
                                    <div className="flex items-center gap-2">
                                      <Input
                                        value={createAuthCode}
                                        onChange={(e) => setCreateAuthCode(e.target.value)}
                                        placeholder={
                                          newHiveProvider === "agy"
                                            ? "粘贴 Google 页面显示的授权码"
                                            : "粘贴 Anthropic 页面显示的授权码或 http://localhost:... 回调链接"
                                        }
                                      />
                                      <Button
                                        variant="accent"
                                        size="sm"
                                        className="shrink-0"
                                        disabled={createAuthBusy || !createAuthCode.trim()}
                                        onClick={() => void handleCompleteCreateOAuth()}
                                      >
                                        {createAuthBusy ? "提交中..." : "提交授权码"}
                                      </Button>
                                    </div>
                                  )}
                                </div>
                              )
                            ) : (
                              <div className="space-y-2">
                                <textarea
                                  rows={4}
                                  value={createAuthCredJson}
                                  onChange={(e) => setCreateAuthCredJson(e.target.value)}
                                  placeholder={
                                    newHiveProvider === "codex"
                                      ? "粘贴 ~/.codex/auth.json 内容"
                                      : newHiveProvider === "grok"
                                        ? "粘贴 ~/.grok/auth.json 内容"
                                        : newHiveProvider === "agy"
                                          ? "粘贴 antigravity-oauth-token 凭据内容"
                                          : '粘贴 ~/.claude/.credentials.json 内容'
                                  }
                                  className="w-full rounded-md border border-[var(--input)] bg-[var(--card)] p-2.5 font-mono text-xs text-[var(--foreground)] focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-[var(--ring)]"
                                />
                                <div className="flex justify-end">
                                  <Button
                                    variant="accent"
                                    size="sm"
                                    disabled={createAuthBusy || !createAuthCredJson.trim()}
                                    onClick={() => void handleImportCreateCredentials()}
                                  >
                                    {createAuthBusy ? "导入中..." : "导入并验证凭据"}
                                  </Button>
                                </div>
                              </div>
                            )}
                          </>
                        )}
                      </div>

                      {/* 3. 接入模型范围（仅授权完成后展示，并自动从上游接口拉取真实模型列表） */}
                      {(createAuthDone || draftHive?.status === "READY") && (
                        <div className="space-y-2">
                          <div className="flex flex-wrap items-center justify-between gap-2">
                            <div className="flex items-center gap-2">
                              <label className="text-[13px] font-semibold">接入模型范围</label>
                              {createModelsLoading ? (
                                <Badge variant="neutral">正在从接口拉取模型...</Badge>
                              ) : createModelsSource === "live" && createLiveModels.length > 0 ? (
                                <Badge variant="success">
                                  已从接口获取 {createLiveModels.length} 个模型
                                </Badge>
                              ) : (
                                <Badge variant="warning">使用默认模型目录</Badge>
                              )}
                            </div>
                            {draftHiveId && (
                              <Button
                                variant="outline"
                                size="sm"
                                disabled={createModelsLoading}
                                onClick={() => void fetchLiveModelsForHive(draftHiveId, true, "create")}
                              >
                                <RefreshCw
                                  className={`h-3.5 w-3.5 ${createModelsLoading ? "animate-spin" : ""}`}
                                />
                                从接口刷新模型
                              </Button>
                            )}
                          </div>
                          {createModelsError && (
                            <div className="text-xs text-amber-700">
                              接口拉取提示：{createModelsError}（已回退默认模型列表）
                            </div>
                          )}
                          {(() => {
                            const createCatalog =
                              createLiveModels.length > 0
                                ? createLiveModels
                                : modelsForProvider(newHiveProvider);
                            return (
                              <ModelScopePicker
                                provider={newHiveProvider}
                                mode={newHiveModelMode}
                                onModeChange={(nextMode) => {
                                  setNewHiveModelMode(nextMode);
                                  if (
                                    nextMode === "custom" &&
                                    !newHiveCustomTouched &&
                                    newHiveModels.length === 0
                                  ) {
                                    setNewHiveModels(createCatalog.map((m) => m.id));
                                  }
                                }}
                                chosen={newHiveModels}
                                onChosenChange={(next) => {
                                  setNewHiveCustomTouched(true);
                                  setNewHiveModels(next);
                                }}
                                pendingInput={newHiveCustomInput}
                                onPendingInputChange={setNewHiveCustomInput}
                                catalog={createCatalog}
                                discoveredExtra={draftHive?.discovered_models}
                              />
                            );
                          })()}
                        </div>
                      )}
                    </div>
                    <DialogFooter>
                      <Button
                        variant="outline"
                        disabled={submitting}
                        onClick={() => {
                          setHiveDialogOpen(false);
                          resetCreateHiveForm();
                        }}
                      >
                        {draftHiveId ? "关闭" : "取消"}
                      </Button>
                      <Button
                        variant="accent"
                        disabled={submitting}
                        onClick={() => void handleCreateHive()}
                      >
                        {submitting
                          ? "保存中..."
                          : createAuthDone || draftHive?.status === "READY"
                            ? "保存并完成"
                            : draftHiveId
                              ? "后台等待并保存"
                              : "先保存（稍后授权）"}
                      </Button>
                    </DialogFooter>
                  </DialogContent>
                </Dialog>
              )}

              {section === "egress" && (
                <Dialog open={egressDialogOpen} onOpenChange={setEgressDialogOpen}>
                  <DialogTrigger asChild>
                    <Button variant="accent">
                      <Plus className="h-4 w-4" />
                      添加出口节点
                    </Button>
                  </DialogTrigger>
                  <DialogContent className="max-w-lg">
                    <DialogHeader>
                      <DialogTitle>添加出口代理节点</DialogTitle>
                      <DialogDescription>
                        支持 Clash / Mihomo 节点 YAML（vless、vmess、hysteria2、tuic、anytls 等）或标准 SOCKS5 / HTTP URI，凭据将以 AES-256-GCM 加密保存在宿主机。
                      </DialogDescription>
                    </DialogHeader>
                    <div className="space-y-3 py-2">
                      <div className="space-y-1.5">
                        <label className="text-[13px] font-medium">节点 ID</label>
                        <Input
                          value={newEgressId}
                          onChange={(e) => setNewEgressId(e.target.value)}
                          placeholder="例如 us-vless-01"
                        />
                      </div>
                      <Tabs
                        value={egressMode}
                        onValueChange={(v) => setEgressMode(v as "yaml" | "uri")}
                      >
                        <TabsList className="w-full">
                          <TabsTrigger value="yaml" className="flex-1">
                            Clash / Mihomo 节点 YAML
                          </TabsTrigger>
                          <TabsTrigger value="uri" className="flex-1">
                            标准 SOCKS5 / HTTP URI
                          </TabsTrigger>
                        </TabsList>
                      </Tabs>
                      {egressMode === "yaml" ? (
                        <div className="space-y-1.5">
                          <label className="text-[13px] font-medium">
                            粘贴单条 Clash Verge / Mihomo 节点配置
                          </label>
                          <textarea
                            rows={6}
                            value={newEgressYaml}
                            onChange={(e) => setNewEgressYaml(e.target.value)}
                            placeholder={`- { name: US-01, type: vless, server: 1.2.3.4, port: 443, uuid: ..., tls: true, network: tcp }`}
                            className="w-full rounded-md border border-[var(--input)] bg-[var(--card)] p-3 font-mono text-[13px] text-[var(--foreground)] focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-[var(--ring)]"
                          />
                        </div>
                      ) : (
                        <div className="space-y-1.5">
                          <label className="text-[13px] font-medium">代理 URI</label>
                          <Input
                            value={newEgressUri}
                            onChange={(e) => setNewEgressUri(e.target.value)}
                            placeholder="socks5://user:pass@ip:port 或 http://user:pass@ip:port"
                          />
                        </div>
                      )}
                    </div>
                    <DialogFooter>
                      <Button variant="outline" onClick={() => setEgressDialogOpen(false)}>
                        取消
                      </Button>
                      <Button variant="accent" disabled={submitting} onClick={() => void handleCreateEgress()}>
                        {submitting ? "保存中..." : "加密保存"}
                      </Button>
                    </DialogFooter>
                  </DialogContent>
                </Dialog>
              )}

              {section === "gateway" && (
                <Dialog
                  open={keyDialogOpen}
                  onOpenChange={(open) => {
                    setKeyDialogOpen(open);
                    if (!open) setMintedSecret("");
                  }}
                >
                  <DialogTrigger asChild>
                    <Button variant="accent">
                      <Plus className="h-4 w-4" />
                      签发访问密钥
                    </Button>
                  </DialogTrigger>
                  <DialogContent
                    onInteractOutside={(e) => {
                      if (mintedSecret) e.preventDefault();
                    }}
                    onEscapeKeyDown={(e) => {
                      if (mintedSecret) e.preventDefault();
                    }}
                  >
                    <DialogHeader>
                      <DialogTitle>签发 Gateway Key</DialogTitle>
                      <DialogDescription>
                        用于 SubRouterAI 或外部客户端接入数据面 /v1/messages。明文仅展示一次。
                      </DialogDescription>
                    </DialogHeader>
                    {mintedSecret ? (
                      <div className="space-y-3 py-2">
                        <div className="rounded-md border border-emerald-200 bg-emerald-50 p-3 font-mono text-[13px] break-all text-emerald-900">
                          {mintedSecret}
                        </div>
                        <Button variant="outline" className="w-full" onClick={() => void copySecret()}>
                          {copiedSecret ? <Check className="h-4 w-4" /> : <Copy className="h-4 w-4" />}
                          {copiedSecret ? "已复制到剪贴板" : "复制完整密钥"}
                        </Button>
                      </div>
                    ) : (
                      <div className="space-y-3 py-2">
                        <div className="space-y-1.5">
                          <label className="text-[13px] font-medium">密钥名称</label>
                          <Input
                            value={newKeyName}
                            onChange={(e) => setNewKeyName(e.target.value)}
                            placeholder="例如 SubRouterAI-Prod"
                          />
                        </div>
                      </div>
                    )}
                    <DialogFooter>
                      <Button variant="outline" onClick={() => setKeyDialogOpen(false)}>
                        关闭
                      </Button>
                      {!mintedSecret && (
                        <Button variant="accent" disabled={submitting} onClick={() => void handleCreateKey()}>
                          {submitting ? "生成中..." : "生成密钥"}
                        </Button>
                      )}
                    </DialogFooter>
                  </DialogContent>
                </Dialog>
              )}

              {section === "guard" && (
                <Dialog open={guardDialogOpen} onOpenChange={setGuardDialogOpen}>
                  <Button variant="accent" onClick={openGuardConfigDialog}>
                    <ShieldAlert className="h-4 w-4" />
                    配置 L2 语义裁判
                  </Button>
                  <DialogContent className="max-w-lg">
                    <DialogHeader>
                      <DialogTitle>配置 L2 语义裁判模型</DialogTitle>
                      <DialogDescription>
                        使用外部低成本小模型对请求意图进行二次分类（仅输出 ALLOW / BLOCK）。API Key 使用宿主机 AES-256-GCM 加密存储，保存后零重启实时生效。
                      </DialogDescription>
                    </DialogHeader>
                    <div className="space-y-3 py-2">
                      <div className="space-y-1.5">
                        <label className="text-[13px] font-medium">L2 运行模式</label>
                        <Select
                          value={guardFormMode}
                          onValueChange={(v) => setGuardFormMode(v as "off" | "shadow" | "block")}
                        >
                          <SelectTrigger>
                            <SelectValue />
                          </SelectTrigger>
                          <SelectContent>
                            <SelectItem value="off">关闭（仅启用 L1 本地确定性规则）</SelectItem>
                            <SelectItem value="shadow">影子模式（命中仅记日志观察，不拦截请求）</SelectItem>
                            <SelectItem value="block">正式拦截（命中高危恶意意图直接返回 400）</SelectItem>
                          </SelectContent>
                        </Select>
                      </div>
                      <div className="space-y-1.5">
                        <label className="text-[13px] font-medium">接口地址（Base URL 或完整端点）</label>
                        <Input
                          value={guardFormUrl}
                          onChange={(e) => setGuardFormUrl(e.target.value)}
                          placeholder="例如 https://api.deepseek.com 或 https://.../v1"
                        />
                        <p className="text-xs text-[var(--muted-foreground)]">
                          支持填 Base URL（自动补全 /v1/chat/completions），也支持显式 /chat/completions 或 /responses。
                        </p>
                      </div>
                      <div className="space-y-1.5">
                        <label className="text-[13px] font-medium">分类模型名称</label>
                        <Input
                          value={guardFormModel}
                          onChange={(e) => setGuardFormModel(e.target.value)}
                          placeholder="例如 deepseek-chat、gpt-4.1-nano、gemini-2.5-flash-lite"
                        />
                      </div>
                      <div className="space-y-1.5">
                        <label className="text-[13px] font-medium">API Key</label>
                        <Input
                          type="password"
                          value={guardFormKey}
                          onChange={(e) => setGuardFormKey(e.target.value)}
                          placeholder={
                            guardConfig?.has_api_key
                              ? `已加密保存 (${guardConfig.api_key_masked})，留空保持不变`
                              : "输入外部模型服务商 API Key"
                          }
                        />
                      </div>
                    </div>
                    <DialogFooter>
                      <Button variant="outline" onClick={() => setGuardDialogOpen(false)}>
                        取消
                      </Button>
                      <Button
                        variant="outline"
                        disabled={guardTesting || submitting}
                        onClick={() => void handleTestGuardConfig()}
                      >
                        {guardTesting ? "测试中..." : "测试连通性"}
                      </Button>
                      <Button
                        variant="accent"
                        disabled={submitting || guardTesting}
                        onClick={() => void handleSaveGuardConfig()}
                      >
                        {submitting ? "保存中..." : "加密保存"}
                      </Button>
                    </DialogFooter>
                  </DialogContent>
                </Dialog>
              )}

              {section === "runtimes" && (
                <Dialog open={runtimeDialogOpen} onOpenChange={setRuntimeDialogOpen}>
                  <DialogTrigger asChild>
                    <Button variant="accent">
                      <Plus className="h-4 w-4" />
                      拉取官方版本
                    </Button>
                  </DialogTrigger>
                  <DialogContent>
                    <DialogHeader>
                      <DialogTitle>拉取官方 CLI 运行时二进制</DialogTitle>
                      <DialogDescription>
                        从官方发布通道下载并校验后原子落盘至只读挂载父目录，并自动设为默认版本。
                      </DialogDescription>
                    </DialogHeader>
                    <div className="space-y-3 py-2">
                      <div className="space-y-1.5">
                        <label className="text-[13px] font-medium">CLI 工具</label>
                        <Select value={newRuntimeTool} onValueChange={setNewRuntimeTool}>
                          <SelectTrigger>
                            <SelectValue placeholder="选择 CLI 工具" />
                          </SelectTrigger>
                          <SelectContent>
                            <SelectItem value="claude">Claude Code (claude)</SelectItem>
                            <SelectItem value="codex">OpenAI Codex (codex 协议版本)</SelectItem>
                            <SelectItem value="grok">Grok Build Native (grok)</SelectItem>
                            <SelectItem value="agy">Antigravity CLI (agy)</SelectItem>
                          </SelectContent>
                        </Select>
                      </div>
                      <div className="space-y-1.5">
                        <label className="text-[13px] font-medium">版本号</label>
                        <Input
                          value={newRuntimeVersion}
                          onChange={(e) => setNewRuntimeVersion(e.target.value)}
                          placeholder="latest 或指定版本号如 2.1.333"
                          disabled={newRuntimeTool === "grok"}
                        />
                      </div>
                      <div className="rounded-md border border-[var(--border)] bg-[var(--muted)]/40 px-3 py-2 text-[12px] text-[var(--muted-foreground)]">
                        将自动匹配当前服务器容器架构：
                        <span className="ml-1 font-mono font-medium text-[var(--foreground)]">
                          {newRuntimeAbi === "auto"
                            ? runtimes?.default_abi || "linux-x64"
                            : newRuntimeAbi}
                        </span>
                        <details className="mt-2">
                          <summary className="cursor-pointer select-none text-[12px] text-[var(--muted-foreground)] hover:text-[var(--foreground)]">
                            高级选项：手动指定架构
                          </summary>
                          <div className="mt-2">
                            <Select value={newRuntimeAbi} onValueChange={setNewRuntimeAbi}>
                              <SelectTrigger>
                                <SelectValue placeholder="自动匹配当前服务器架构" />
                              </SelectTrigger>
                              <SelectContent>
                                <SelectItem value="auto">
                                  自动匹配（{runtimes?.default_abi || "linux-x64"}）
                                </SelectItem>
                                <SelectItem value="linux-x64">linux-x64 (x86_64 / AMD64)</SelectItem>
                                <SelectItem value="linux-arm64">linux-arm64 (ARM64)</SelectItem>
                              </SelectContent>
                            </Select>
                          </div>
                        </details>
                      </div>
                    </div>
                    <DialogFooter>
                      <Button variant="outline" onClick={() => setRuntimeDialogOpen(false)}>
                        取消
                      </Button>
                      <Button variant="accent" disabled={submitting} onClick={() => void handleStageRuntime()}>
                        {submitting ? "下载并校验中..." : "开始拉取"}
                      </Button>
                    </DialogFooter>
                  </DialogContent>
                </Dialog>
              )}

              <Button
                variant="outline"
                className="hidden md:inline-flex"
                onClick={() => void refreshAll()}
              >
                <RefreshCw className={`h-4 w-4 ${refreshing ? "animate-spin" : ""}`} />
                刷新
              </Button>
            </div>
          </header>

          {/* OVERVIEW */}
          {section === "overview" && (
            <div className="space-y-8">
              <div className="overflow-hidden rounded-xl border border-[var(--border)] bg-[var(--card)]">
                <div className="flex flex-wrap items-center justify-between gap-3 border-b border-[var(--border)] bg-[var(--muted)]/45 px-5 py-3">
                  <div className="flex items-center gap-2.5">
                    <span className="h-2 w-2 rounded-full bg-emerald-600" />
                    <span className="text-sm font-semibold tracking-tight">账号总览（全平台）</span>
                    <span className="text-xs text-[var(--muted-foreground)]">
                      近 60 秒实时滑动窗口
                    </span>
                  </div>
                  <div className="flex flex-wrap items-center gap-3 text-xs text-[var(--muted-foreground)]">
                    <span>
                      近 24h 安全拦截：{" "}
                      <strong className="tabular-nums font-semibold text-[var(--foreground)]">
                        {formatInt(overview?.guard_blocks_24h)}
                      </strong>
                    </span>
                    <span>·</span>
                    <span>
                      隔离网络：{" "}
                      <strong
                        className={
                          overview?.netd_connected
                            ? "font-semibold text-emerald-700"
                            : "font-semibold text-red-700"
                        }
                      >
                        {overview?.netd_connected ? "在线" : "离线"}
                      </strong>
                    </span>
                  </div>
                </div>

                <div className="grid grid-cols-2 divide-y divide-[var(--border)] sm:grid-cols-3 sm:divide-x xl:grid-cols-6 xl:divide-y-0">
                  <StatBlock
                    label="可用账号数"
                    value={formatInt(overview?.hives_available)}
                    sub={`共 ${formatInt(overview?.hives_total)} 个 · 就绪 ${formatInt(overview?.hives_ready)}`}
                  />
                  <StatBlock
                    label="冷却账号数"
                    value={formatInt(overview?.hives_cooldown)}
                    sub="429 限流或窗口冷却中"
                  />
                  <StatBlock
                    label="实时并发"
                    value={`${formatInt(overview?.active_concurrent)} / ${formatInt(overview?.max_concurrency)}`}
                    sub={`排队 ${formatInt(overview?.queued_requests)} · 挂起回调 ${formatInt(overview?.parked_slots)}`}
                  />
                  <StatBlock
                    label="RPM"
                    value={formatInt(overview?.rpm)}
                    sub="每分钟请求速率"
                  />
                  <StatBlock
                    label="TPM"
                    value={formatCountWan(overview?.tpm_total)}
                    sub="含缓存总 Token / 分钟"
                  />
                  <StatBlock
                    label="TPM（不含缓存）"
                    value={formatCountWan(overview?.tpm_uncached)}
                    sub="纯输入 + 输出 Token / 分钟"
                  />
                </div>
              </div>

              <div className="grid grid-cols-1 gap-8 lg:grid-cols-2">
                <section className="space-y-3">
                  <div className="flex items-center justify-between">
                    <h2 className="text-xl font-semibold tracking-[-0.02em]">已接入订阅概览</h2>
                    <button
                      onClick={() => setSection("hives")}
                      className="text-[13px] font-medium text-[var(--accent)] hover:underline"
                    >
                      管理全部
                    </button>
                  </div>
                  <div className="overflow-hidden rounded-xl border border-[var(--border)] bg-[var(--card)]">
                    <Table>
                      <TableHeader>
                        <TableRow>
                          <TableHead>实例 ID</TableHead>
                          <TableHead>状态</TableHead>
                          <TableHead>5h / 7d 已用</TableHead>
                        </TableRow>
                      </TableHeader>
                      <TableBody>
                        {hives.slice(0, 6).map((h) => (
                          <TableRow key={h.id}>
                            <TableCell className="font-mono text-[13px]">{h.id}</TableCell>
                            <TableCell>
                              <Badge variant={statusVariant(h.status)}>{statusLabel(h.status)}</Badge>
                            </TableCell>
                            <TableCell className="tabular-nums text-[var(--muted-foreground)]">
                              {h.quota_5h_used_pct}% / {h.quota_7d_used_pct}%
                            </TableCell>
                          </TableRow>
                        ))}
                        {hives.length === 0 && (
                          <TableRow>
                            <TableCell colSpan={3} className="py-8 text-center text-[var(--muted-foreground)]">
                              尚未接入任何订阅。
                            </TableCell>
                          </TableRow>
                        )}
                      </TableBody>
                    </Table>
                  </div>
                </section>

                <section className="space-y-3">
                  <div className="flex items-center justify-between">
                    <h2 className="text-xl font-semibold tracking-[-0.02em]">近期安全拦截</h2>
                    <button
                      onClick={() => setSection("guard")}
                      className="text-[13px] font-medium text-[var(--accent)] hover:underline"
                    >
                      查看审计
                    </button>
                  </div>
                  <div className="overflow-hidden rounded-xl border border-[var(--border)] bg-[var(--card)]">
                    <Table>
                      <TableHeader>
                        <TableRow>
                          <TableHead>层级</TableHead>
                          <TableHead>规则</TableHead>
                          <TableHead>动作</TableHead>
                        </TableRow>
                      </TableHeader>
                      <TableBody>
                        {guardEvents.slice(0, 6).map((ev, i) => (
                          <TableRow key={`${ev.request_id}-${i}`}>
                            <TableCell className="font-medium">{ev.layer}</TableCell>
                            <TableCell className="font-mono text-[13px] text-[var(--muted-foreground)]">
                              {ev.rule}
                            </TableCell>
                            <TableCell>
                              <Badge variant={statusVariant(ev.action)}>
                                {statusLabel(ev.action)}
                                {ev.shadow ? " (影子模式)" : ""}
                              </Badge>
                            </TableCell>
                          </TableRow>
                        ))}
                        {guardEvents.length === 0 && (
                          <TableRow>
                            <TableCell colSpan={3} className="py-8 text-center text-[var(--muted-foreground)]">
                              近 24 小时无安全拦截事件。
                            </TableCell>
                          </TableRow>
                        )}
                      </TableBody>
                    </Table>
                  </div>
                </section>
              </div>
            </div>
          )}

          {/* HIVES */}
          {section === "hives" && (
            <div className="space-y-3">
              <div className="flex flex-wrap items-center justify-between gap-3">
                <Tabs value={hiveProviderTab} onValueChange={setHiveProviderTab}>
                  <TabsList>
                    {[
                      { id: "all", label: "全部" },
                      { id: "claude_code", label: "Claude Code" },
                      { id: "codex", label: "OpenAI Codex" },
                      { id: "grok", label: "Grok Build" },
                      { id: "agy", label: "Antigravity" },
                    ].map((tab) => {
                      const count =
                        tab.id === "all"
                          ? hives.length
                          : hives.filter((h) => h.provider === tab.id).length;
                      return (
                        <TabsTrigger key={tab.id} value={tab.id} className="gap-1.5">
                          <span>{tab.label}</span>
                          <span className="rounded-full bg-[var(--muted)] px-1.5 py-0.2 text-[11px] tabular-nums text-[var(--muted-foreground)]">
                            {count}
                          </span>
                        </TabsTrigger>
                      );
                    })}
                  </TabsList>
                </Tabs>
                {quality.dialog}
                <div className="flex flex-wrap gap-2">
                  {quality.button}
                  <Button
                    variant="outline"
                    size="sm"
                    disabled={refreshingAllUsage}
                    onClick={() => void handleRefreshAllHiveUsage()}
                    title="向当前列表中的所有 READY 实例实时拉取最新 5h / 7d 配额用量"
                  >
                    <RefreshCw className={`h-3.5 w-3.5 ${refreshingAllUsage ? "animate-spin" : ""}`} />
                    {refreshingAllUsage ? "刷新中..." : "刷新全部用量"}
                  </Button>
                </div>
              </div>
              <div className="overflow-hidden rounded-xl border border-[var(--border)] bg-[var(--card)]">
                <Table>
                  <TableHeader>
                    <TableRow>
                      <TableHead>实例 / 平台</TableHead>
                      <TableHead title="默认接入订阅支持的全部模型；点击可按账号限定仅服务的模型（其余自动分流）">
                        接入模型
                      </TableHead>
                      <TableHead>账号邮箱</TableHead>
                      <TableHead>绑定出口</TableHead>
                      <TableHead>状态</TableHead>
                      <TableHead>5h / 7d 窗口用量</TableHead>
                      <TableHead title="当前活跃请求数 / 单号并发上限（点击可实时调整）">
                        单号并发
                      </TableHead>
                      <TableHead className="text-right md:sticky md:right-0 md:bg-[var(--card)]">
                        操作
                      </TableHead>
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {filteredHives.map((h) => (
                    <TableRow key={h.id}>
                      <TableCell>
                        <div className="font-mono text-[13px] font-medium">{h.id}</div>
                        <div className="mt-0.5 flex items-center gap-1.5 text-[11px] text-[var(--muted-foreground)]">
                          <span>{providerLabel(h.provider)}</span>
                          {h.provider === "codex" && h.auth_mode === "siwc" && (
                            <span
                              className="inline-flex items-center rounded border border-sky-200 bg-sky-50 px-1.5 py-0 text-[10px] font-medium leading-4 text-sky-700"
                              title="Sign in with ChatGPT (SIWC) 订阅共享通道"
                            >
                              SIWC
                            </span>
                          )}
                          {(() => {
                            const meta = planBadgeMeta(h.plan_type);
                            if (!meta) return null;
                            return (
                              <span
                                className={`inline-flex items-center rounded border px-1.5 py-0 text-[10px] font-medium leading-4 ${meta.className}`}
                                title={`订阅套餐: ${h.plan_type}`}
                              >
                                {meta.label}
                              </span>
                            );
                          })()}
                        </div>
                        {h.provider === "codex" && quality.badge(h.id)}
                      </TableCell>
                      <TableCell>
                        {(() => {
                          const own = h.allowed_models ?? [];
                          const extra = h.discovered_models ?? [];
                          return (
                            <button
                              type="button"
                              onClick={() => openEditHiveDialog(h)}
                              className={`inline-flex items-center gap-1.5 whitespace-nowrap rounded-md border px-2 py-0.5 text-xs font-medium transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-[var(--ring)] ${
                                own.length > 0
                                  ? "border-[var(--accent)]/40 bg-[var(--accent-soft)] text-[var(--accent-foreground)] hover:border-[var(--accent)]"
                                  : "border-[var(--border)] bg-[var(--muted)]/45 text-[var(--foreground)] hover:border-[var(--accent)]/50 hover:text-[var(--accent)]"
                              }`}
                              title={
                                own.length > 0
                                  ? `仅接入：${own.join(", ")}（点击修改）`
                                  : extra.length > 0
                                    ? `全部可用模型（含本号自动识别专属模型：${extra.join(", ")}；点击可限定模型范围）`
                                    : "默认接入订阅支持的全部模型（点击可按账号限定模型范围）"
                              }
                            >
                              <span>
                                {own.length > 0 ? `已限定 ${own.length} 个` : "全部模型"}
                              </span>
                              {own.length === 0 && extra.length > 0 && (
                                <span className="rounded bg-amber-500/15 px-1 text-[10px] text-amber-800">
                                  +{extra.length} 专属
                                </span>
                              )}
                            </button>
                          );
                        })()}
                      </TableCell>
                      <TableCell
                        className="max-w-[180px] truncate text-[var(--muted-foreground)]"
                        title={h.email || "未绑定"}
                      >
                        {h.email || "未绑定"}
                      </TableCell>
                      <TableCell>
                        <button
                          onClick={() => openEditHiveDialog(h)}
                          className="whitespace-nowrap text-left font-mono text-[13px] text-[var(--accent)] hover:underline"
                          title="点击编辑订阅配置（并发、出口代理、接入模型）"
                        >
                          {h.egress_node_id || "未绑定（点击设置）"}
                        </button>
                      </TableCell>
                      <TableCell>
                        <div className="flex flex-col items-start gap-1 whitespace-nowrap">
                          <div className="inline-flex items-center gap-1">
                            <Badge variant={statusVariant(h.status)}>{statusLabel(h.status)}</Badge>
                            <AccountAlertIcon
                              code={h.alert_code}
                              message={h.alert_message}
                              paused={h.status === "PAUSED"}
                            />
                          </div>
                          {h.container_running ? (
                            <span className="inline-flex shrink-0 items-center gap-1 whitespace-nowrap text-xs text-emerald-700">
                              <span className="h-1.5 w-1.5 shrink-0 rounded-full bg-emerald-600" />
                              {h.provider === "claude_code" ? "容器运行中" : "进程运行中"}
                            </span>
                          ) : (
                            h.status === "READY" && (
                              <span className="inline-flex shrink-0 items-center gap-1 whitespace-nowrap text-xs text-amber-700">
                                <span className="h-1.5 w-1.5 shrink-0 rounded-full bg-amber-500" />
                                {h.provider === "claude_code" ? "容器离线" : "未运行"}
                              </span>
                            )
                          )}
                        </div>
                      </TableCell>
                      <TableCell className="tabular-nums">
                        {(() => {
                          const p5 = Math.min(100, Math.max(0, Number(h.quota_5h_used_pct) || 0));
                          const p7 = Math.min(100, Math.max(0, Number(h.quota_7d_used_pct) || 0));
                          if (h.provider === "codex" && h.auth_mode === "siwc" && p5 === 0 && p7 === 0) {
                            return (
                              <div className="text-xs text-[var(--muted-foreground)]">
                                <div className="font-medium text-[var(--foreground)]">SIWC 通道</div>
                                <div className="text-[11px]">不提供主动额度查询，触顶自动冷却</div>
                              </div>
                            );
                          }
                          const fmtPct = (v: number) => `${Number(v.toFixed(1))}%`;
                          return (
                            <div className="flex items-center gap-2">
                              <div className="flex min-w-[144px] flex-col gap-1.5">
                                <div className="flex items-center gap-2 text-xs">
                                  <span className="w-5 shrink-0 font-medium text-[var(--muted-foreground)]">5h</span>
                                  <div className="h-1.5 w-16 shrink-0 overflow-hidden rounded-full bg-[var(--muted)]">
                                    <div
                                      className="h-full rounded-full bg-[var(--accent)]"
                                      style={{ width: `${p5}%` }}
                                    />
                                  </div>
                                  <span className="whitespace-nowrap font-mono text-[var(--foreground)]">
                                    {fmtPct(p5)}
                                  </span>
                                </div>
                                <div className="flex items-center gap-2 text-xs">
                                  <span className="w-5 shrink-0 font-medium text-[var(--muted-foreground)]">7d</span>
                                  <div className="h-1.5 w-16 shrink-0 overflow-hidden rounded-full bg-[var(--muted)]">
                                    <div
                                      className="h-full rounded-full bg-[#0d9488]"
                                      style={{ width: `${p7}%` }}
                                    />
                                  </div>
                                  <span className="whitespace-nowrap font-mono text-[var(--muted-foreground)]">
                                    {fmtPct(p7)}
                                  </span>
                                </div>
                              </div>
                              {h.status !== "NEED_AUTH" && h.status !== "BANNED" && (
                                <button
                                  type="button"
                                  disabled={refreshingUsageId === h.id || refreshingAllUsage}
                                  onClick={() => void handleRefreshHiveUsage(h.id)}
                                  title="刷新实时配额用量"
                                  aria-label={`刷新 ${h.id} 用量`}
                                  className="inline-flex h-6 w-6 shrink-0 items-center justify-center rounded-md text-[var(--muted-foreground)] transition-colors hover:bg-[var(--muted)] hover:text-[var(--foreground)] disabled:opacity-40"
                                >
                                  <RefreshCw
                                    className={`h-3.5 w-3.5 ${
                                      refreshingUsageId === h.id ? "animate-spin text-[var(--accent)]" : ""
                                    }`}
                                  />
                                </button>
                              )}
                            </div>
                          );
                        })()}
                      </TableCell>
                      <TableCell className="tabular-nums">
                        <button
                          type="button"
                          onClick={() => openEditHiveDialog(h)}
                          className="inline-flex items-center gap-1.5 whitespace-nowrap rounded-md px-2 py-1 text-[13px] font-medium text-[var(--foreground)] transition-colors hover:bg-[var(--muted)] hover:text-[var(--accent)]"
                          title="点击编辑订阅配置（并发、出口代理、接入模型）"
                        >
                          <span>
                            {h.active_requests ?? 0} /{" "}
                            {h.max_active_concurrency === 0 ? "不限" : h.max_active_concurrency}
                          </span>
                          {(h.parked_requests ?? 0) > 0 && (
                            <span className="text-xs text-[var(--muted-foreground)]">
                              · 挂起 {h.parked_requests}
                            </span>
                          )}
                        </button>
                      </TableCell>
                      <TableCell className="text-right md:sticky md:right-0 md:bg-[var(--card)] md:shadow-[-6px_0_12px_-8px_rgba(20,20,19,0.08)]">
                        <div className="inline-flex items-center gap-2">
                          {(h.status === "NEED_AUTH" || h.status === "AUTH_EXPIRED") && (
                            <Button
                              variant="accent"
                              size="sm"
                              onClick={() => openAuthDialog(h.id)}
                            >
                              <LogIn className="h-3.5 w-3.5" />
                              登录授权
                            </Button>
                          )}
                          {h.provider === "claude_code" ? (
                            <>
                              {h.status === "PROBE_EGRESS" && (
                                <Button
                                  variant="accent"
                                  size="sm"
                                  disabled={submitting}
                                  onClick={() => void handleTransitionHive(h.id, "READY")}
                                >
                                  启用
                                </Button>
                              )}
                              {h.status === "READY" && (
                                <>
                                  {!h.container_running && (
                                    <Button
                                      variant="outline"
                                      size="sm"
                                      disabled={submitting}
                                      onClick={() => void handleRestartHivePod(h.id)}
                                    >
                                      重新拉起
                                    </Button>
                                  )}
                                  <Button
                                    variant="outline"
                                    size="sm"
                                    title="暂停接入新请求，等待进行中的请求自然结束"
                                    onClick={() => void handleTransitionHive(h.id, "DRAINING")}
                                  >
                                    暂停调度
                                  </Button>
                                </>
                              )}
                              {h.status === "DRAINING" && (
                                <>
                                  <Button
                                    variant="outline"
                                    size="sm"
                                    onClick={() => void handleTransitionHive(h.id, "READY")}
                                  >
                                    恢复
                                  </Button>
                                  <Button
                                    variant="outline"
                                    size="sm"
                                    onClick={() => void handleTransitionHive(h.id, "SLEEPING")}
                                  >
                                    休眠
                                  </Button>
                                </>
                              )}
                              {(h.status === "SLEEPING" ||
                                h.status === "PAUSED" ||
                                h.status === "COOLDOWN" ||
                                h.status === "RESTING") && (
                                <Button
                                  variant="outline"
                                  size="sm"
                                  disabled={pendingActionId === h.id}
                                  onClick={() => void handleTransitionHive(h.id, "READY")}
                                >
                                  唤醒
                                </Button>
                              )}
                              {h.status === "EGRESS_ERR" && (
                                <Button
                                  variant="outline"
                                  size="sm"
                                  disabled={pendingActionId === h.id}
                                  onClick={() => void handleTransitionHive(h.id, "PROBE_EGRESS")}
                                >
                                  重试出口
                                </Button>
                              )}
                              <Button
                                variant="ghost"
                                size="sm"
                                onClick={() => {
                                  setResetTarget(h);
                                  setResetNewEgress("");
                                }}
                                title="轮换主机名、MAC、UUID 并归档旧身份"
                              >
                                <RotateCcw className="h-3.5 w-3.5" />
                                换机
                              </Button>
                            </>
                          ) : (
                            (() => {
                              const canToggle =
                                h.status !== "NEED_AUTH" &&
                                h.status !== "AUTH_EXPIRED" &&
                                h.status !== "BANNED";
                              const enabled = h.status === "READY";
                              return (
                                <label
                                  className="inline-flex items-center gap-1.5 text-xs text-[var(--muted-foreground)]"
                                  title={
                                    !canToggle
                                      ? "请先完成登录授权后再启用调度"
                                      : enabled
                                        ? "已启用调度，点击关闭将暂停接入新请求"
                                        : "已暂停调度，点击开启恢复接入请求"
                                  }
                                >
                                  <Switch
                                    checked={enabled}
                                    disabled={!canToggle || pendingActionId === h.id}
                                    aria-label={`启用 ${h.id}`}
                                    onCheckedChange={(next) =>
                                      void handleTransitionHive(h.id, next ? "READY" : "PAUSED")
                                    }
                                  />
                                  <span className="w-8 text-left">
                                    {enabled ? "启用" : "停用"}
                                  </span>
                                </label>
                              );
                            })()
                          )}
                          <Button
                            variant="ghost"
                            size="sm"
                            onClick={() => openEditHiveDialog(h)}
                            title="编辑并发上限、出口代理与接入模型范围"
                          >
                            <Pencil className="h-3.5 w-3.5" />
                            编辑
                          </Button>
                          <Button
                            variant="ghost"
                            size="sm"
                            className="text-[var(--muted-foreground)] hover:bg-red-50 hover:text-red-700"
                            onClick={() => {
                              setDeleteTarget(h);
                              setDeleteForce(false);
                            }}
                            title="移除该订阅并清理本地运行时与凭据"
                          >
                            <Trash2 className="h-3.5 w-3.5" />
                            删除
                          </Button>
                        </div>
                      </TableCell>
                    </TableRow>
                  ))}
                  {filteredHives.length === 0 && (
                    <TableRow>
                      <TableCell colSpan={8} className="py-10 text-center text-[var(--muted-foreground)]">
                        {hiveProviderTab === "all"
                          ? "暂无已接入订阅，点击右上角「接入订阅」开始添加。"
                          : `当前 ${providerLabel(hiveProviderTab)} 分类下暂无已接入订阅，点击右上角「接入订阅」开始添加。`}
                      </TableCell>
                    </TableRow>
                  )}
                  </TableBody>
                </Table>
              </div>
            </div>
          )}

          {/* EGRESS */}
          {section === "egress" && (
            <div className="overflow-hidden rounded-xl border border-[var(--border)] bg-[var(--card)]">
              <Table>
                <TableHeader>
                  <TableRow>
                    <TableHead>节点 ID</TableHead>
                    <TableHead>协议</TableHead>
                    <TableHead>出口 IP 与地区</TableHead>
                    <TableHead>延迟</TableHead>
                    <TableHead>状态</TableHead>
                    <TableHead>绑定账号数</TableHead>
                    <TableHead>污染标记</TableHead>
                    <TableHead className="text-right md:sticky md:right-0 md:bg-[var(--card)]">
                      操作
                    </TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {egressNodes.map((n) => (
                    <TableRow key={n.id}>
                      <TableCell className="font-mono text-[13px] font-medium">{n.id}</TableCell>
                      <TableCell>{n.protocol}</TableCell>
                      <TableCell className="tabular-nums text-[var(--muted-foreground)]">
                        {n.last_ip || "未检测"} {n.country ? `(${n.country})` : ""}
                      </TableCell>
                      <TableCell className="tabular-nums text-[var(--muted-foreground)]">
                        {n.latency_ms > 0 ? `${n.latency_ms} ms` : "-"}
                      </TableCell>
                      <TableCell>
                        <Badge variant={statusVariant(n.status)}>{statusLabel(n.status)}</Badge>
                      </TableCell>
                      <TableCell className="tabular-nums">
                        <span className={n.bound_accounts > 1 ? "font-semibold text-[var(--accent)]" : ""}>
                          {n.bound_accounts}
                        </span>
                      </TableCell>
                      <TableCell className="text-[13px] text-[var(--destructive)]">
                        {n.tainted_providers.length > 0 ? n.tainted_providers.join(", ") : "无"}
                      </TableCell>
                      <TableCell className="text-right md:sticky md:right-0 md:bg-[var(--card)] md:shadow-[-6px_0_12px_-8px_rgba(20,20,19,0.08)]">
                        <div className="inline-flex items-center gap-1.5">
                          <Button
                            variant="outline"
                            size="sm"
                            disabled={submitting}
                            onClick={() => void handleProbeEgress(n.id)}
                          >
                            立即探测
                          </Button>
                          <Button
                            variant="ghost"
                            size="sm"
                            disabled={submitting}
                            onClick={() => void handleDeleteEgress(n.id)}
                          >
                            删除
                          </Button>
                        </div>
                      </TableCell>
                    </TableRow>
                  ))}
                  {egressNodes.length === 0 && (
                    <TableRow>
                      <TableCell colSpan={8} className="py-10 text-center text-[var(--muted-foreground)]">
                        暂无静态出口节点，点击右上角「添加出口节点」录入。
                      </TableCell>
                    </TableRow>
                  )}
                </TableBody>
              </Table>
            </div>
          )}

          {/* GATEWAY */}
          {section === "gateway" && (
            <div className="space-y-5">
              <div className="grid grid-cols-1 gap-4 rounded-xl border border-[var(--border)] bg-[var(--card)] p-5 md:grid-cols-2">
                <div className="space-y-1.5">
                  <div className="flex items-center justify-between">
                    <span className="text-[13px] font-medium">
                      Anthropic 协议 Base URL
                    </span>
                    <span className="font-mono text-xs text-[var(--muted-foreground)]">
                      POST /v1/messages
                    </span>
                  </div>
                  <div className="flex items-center gap-2">
                    <code className="flex-1 truncate rounded-md border border-[var(--border)] bg-[var(--muted)]/55 px-3 py-1.5 font-mono text-[13px]">
                      {window.location.origin}
                    </code>
                    <Button
                      variant="outline"
                      size="sm"
                      onClick={() => {
                        void navigator.clipboard.writeText(window.location.origin);
                        toast.success("已复制 Anthropic Base URL");
                      }}
                    >
                      <Copy className="h-3.5 w-3.5" />
                      复制
                    </Button>
                  </div>
                  <p className="text-xs text-[var(--muted-foreground)]">
                    适用于 Claude SDK、Claude Code（ANTHROPIC_BASE_URL）及 SubRouter Anthropic 渠道，支持 x-api-key 或 Bearer 鉴权。
                  </p>
                </div>

                <div className="space-y-1.5">
                  <div className="flex items-center justify-between">
                    <span className="text-[13px] font-medium">
                      OpenAI 兼容协议 Base URL
                    </span>
                    <span className="font-mono text-xs text-[var(--muted-foreground)]">
                      /chat/completions · /responses
                    </span>
                  </div>
                  <div className="flex items-center gap-2">
                    <code className="flex-1 truncate rounded-md border border-[var(--border)] bg-[var(--muted)]/55 px-3 py-1.5 font-mono text-[13px]">
                      {`${window.location.origin}/v1`}
                    </code>
                    <Button
                      variant="outline"
                      size="sm"
                      onClick={() => {
                        void navigator.clipboard.writeText(`${window.location.origin}/v1`);
                        toast.success("已复制 OpenAI 兼容 Base URL");
                      }}
                    >
                      <Copy className="h-3.5 w-3.5" />
                      复制
                    </Button>
                  </div>
                  <p className="text-xs text-[var(--muted-foreground)]">
                    适用于 OpenAI SDK、Responses API 及 SubRouter OpenAI 渠道，使用 Authorization: Bearer 鉴权。
                  </p>
                </div>
              </div>

              <div className="overflow-hidden rounded-xl border border-[var(--border)] bg-[var(--card)]">
              <Table>
                <TableHeader>
                  <TableRow>
                    <TableHead>名称</TableHead>
                    <TableHead>密钥前缀</TableHead>
                    <TableHead>RPM / 并发上限</TableHead>
                    <TableHead>风险评分</TableHead>
                    <TableHead>状态</TableHead>
                    <TableHead className="text-right">操作</TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {gatewayKeys.map((k) => (
                    <TableRow key={k.id}>
                      <TableCell className="font-medium">{k.name}</TableCell>
                      <TableCell className="font-mono text-[13px] text-[var(--muted-foreground)]">
                        {k.key_prefix}...
                      </TableCell>
                      <TableCell className="tabular-nums">
                        {k.rpm_limit} / {k.concurrency_limit}
                      </TableCell>
                      <TableCell className="tabular-nums">{k.risk_score}</TableCell>
                      <TableCell>
                        <Badge variant={statusVariant(k.status)}>{statusLabel(k.status)}</Badge>
                      </TableCell>
                      <TableCell className="text-right">
                        {k.status === "ACTIVE" && (
                          <Button
                            variant="ghost"
                            size="sm"
                            disabled={pendingActionId === k.id}
                            onClick={() => void handleRevokeKey(k.id, k.name)}
                          >
                            吊销
                          </Button>
                        )}
                      </TableCell>
                    </TableRow>
                  ))}
                  {gatewayKeys.length === 0 && (
                    <TableRow>
                      <TableCell colSpan={6} className="py-10 text-center text-[var(--muted-foreground)]">
                        尚未签发访问密钥。
                      </TableCell>
                    </TableRow>
                  )}
                </TableBody>
              </Table>
              </div>
            </div>
          )}

          {/* USAGE ANALYTICS */}
          {section === "usage" && <UsageView />}

          {/* GUARD */}
          {section === "guard" && (
            <div className="space-y-5">
              <div className="grid grid-cols-1 gap-4 rounded-xl border border-[var(--border)] bg-[var(--card)] p-5 sm:grid-cols-3">
                <div>
                  <div className="text-[13px] text-[var(--muted-foreground)]">L1 本地规则层</div>
                  <div className="mt-1.5 flex items-center gap-2">
                    <Badge variant="success">常驻开启</Badge>
                    <span className="text-[13px] text-[var(--muted-foreground)]">
                      工具前缀与高危载荷拦截
                    </span>
                  </div>
                </div>
                <div>
                  <div className="text-[13px] text-[var(--muted-foreground)]">L2 小模型语义裁判</div>
                  <div className="mt-1.5 flex items-center gap-2">
                    {guardConfig?.mode === "block" ? (
                      <Badge variant="success">正式拦截</Badge>
                    ) : guardConfig?.mode === "shadow" ? (
                      <Badge variant="warning">影子观察</Badge>
                    ) : (
                      <Badge variant="neutral">未启用</Badge>
                    )}
                    {guardConfig?.circuit_open && (
                      <Badge variant="danger">熔断降级中</Badge>
                    )}
                    <span className="tabular-nums text-[13px] text-[var(--muted-foreground)]">
                      缓存 {guardConfig?.cache_entries ?? 0} 条
                    </span>
                  </div>
                </div>
                <div>
                  <div className="text-[13px] text-[var(--muted-foreground)]">当前裁判模型与端点</div>
                  <div className="mt-1 truncate font-mono text-[13px] font-medium">
                    {guardConfig?.mode && guardConfig.mode !== "off"
                      ? `${guardConfig.model} · ${guardConfig.resolved_endpoint || guardConfig.api_url}`
                      : "未启用（点击右上角「配置 L2 语义裁判」开启）"}
                  </div>
                </div>
              </div>

              <div className="flex flex-wrap items-center justify-between gap-3">
                <Tabs
                  value={guardFilter}
                  onValueChange={(v) => setGuardFilter(v as "ALL" | "L1" | "L2")}
                >
                  <TabsList>
                    <TabsTrigger value="ALL">全部事件</TabsTrigger>
                    <TabsTrigger value="L1">L1 规则层</TabsTrigger>
                    <TabsTrigger value="L2">L2 语义裁判</TabsTrigger>
                  </TabsList>
                </Tabs>
                <Input
                  value={guardSearch}
                  onChange={(e) => setGuardSearch(e.target.value)}
                  placeholder="按 Request ID、规则或模型检索"
                  className="max-w-xs"
                />
              </div>
              <div className="overflow-hidden rounded-xl border border-[var(--border)] bg-[var(--card)]">
                <Table>
                  <TableHeader>
                    <TableRow>
                      <TableHead>Request ID</TableHead>
                      <TableHead>层级</TableHead>
                      <TableHead>动作</TableHead>
                      <TableHead>命中规则</TableHead>
                      <TableHead>模型</TableHead>
                      <TableHead>耗时</TableHead>
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {filteredGuardEvents.map((ev, i) => (
                      <TableRow key={`${ev.request_id}-${i}`}>
                        <TableCell className="font-mono text-[13px]">
                          {ev.request_id || "未提供"}
                        </TableCell>
                        <TableCell className="font-medium">{ev.layer}</TableCell>
                        <TableCell>
                          <Badge variant={statusVariant(ev.action)}>
                            {statusLabel(ev.action)}
                            {ev.shadow ? " (影子模式)" : ""}
                          </Badge>
                        </TableCell>
                        <TableCell className="font-mono text-[13px] text-[var(--muted-foreground)]">
                          {ev.rule}
                        </TableCell>
                        <TableCell>{ev.model}</TableCell>
                        <TableCell className="tabular-nums">{ev.latency_ms} ms</TableCell>
                      </TableRow>
                    ))}
                    {filteredGuardEvents.length === 0 && (
                      <TableRow>
                        <TableCell colSpan={6} className="py-10 text-center text-[var(--muted-foreground)]">
                          没有匹配的安全审计记录。
                        </TableCell>
                      </TableRow>
                    )}
                  </TableBody>
                </Table>
              </div>
            </div>
          )}

          {/* RUNTIMES */}
          {section === "runtimes" && (
            <div className="space-y-6">
              <div className="flex flex-wrap items-center justify-between gap-3">
                <div className="text-[13px] text-[var(--muted-foreground)]">
                  支持在界面一键下载安装官方二进制并检测最新版本（Claude Code / OpenAI Codex / Grok Build / Antigravity CLI）
                </div>
                <Button
                  variant="outline"
                  size="sm"
                  disabled={checkingUpdates || submitting}
                  onClick={() => void handleCheckRuntimeUpdates()}
                >
                  <RefreshCw className={`h-3.5 w-3.5 ${checkingUpdates ? "animate-spin" : ""}`} />
                  {checkingUpdates ? "正在检查更新..." : "检查更新"}
                </Button>
              </div>
              <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-4">
                {[
                  {
                    id: "claude",
                    title: "Claude Code (claude)",
                    desc: "Anthropic 官方二进制（容器只读挂载）",
                  },
                  {
                    id: "codex",
                    title: "OpenAI Codex (codex)",
                    desc: "内置 HTTP 协议直连（同步 npm @openai/codex 版本）",
                  },
                  {
                    id: "grok",
                    title: "Grok Build (grok)",
                    desc: "xAI 原生静态二进制（宿主机运行）",
                  },
                  {
                    id: "agy",
                    title: "Antigravity CLI (agy)",
                    desc: "Google 官方二进制（宿主机运行，SHA-512 校验）",
                  },
                ].map((meta) => {
                  const summary = (runtimes?.tools ?? []).find((t) => t.tool === meta.id);
                  const activeVer = summary?.active_version || "";
                  const hostBin = summary?.host_bin || "";
                  const upd = runtimeUpdates[meta.id];
                  const isBusy = submitting && stagingTool === meta.id;
                  const isCodex = meta.id === "codex";
                  const buttonLabel = isBusy
                    ? isCodex
                      ? "同步中..."
                      : "安装中..."
                    : upd?.has_update
                      ? `更新至 v${upd.latest_version}`
                      : activeVer
                        ? isCodex
                          ? "同步最新版"
                          : "拉取最新版"
                        : "一键安装";
                  return (
                    <div
                      key={meta.id}
                      className="flex flex-col justify-between gap-3 rounded-xl border border-[var(--border)] bg-[var(--card)] p-4"
                    >
                      <div className="flex items-start justify-between gap-2">
                        <div>
                          <div className="text-[14px] font-semibold">{meta.title}</div>
                          <div className="mt-0.5 text-xs text-[var(--muted-foreground)]">
                            {meta.desc}
                          </div>
                        </div>
                        <Badge
                          variant={activeVer || hostBin ? "success" : "neutral"}
                          title={hostBin ? `宿主机路径: ${hostBin}` : undefined}
                        >
                          {activeVer ? `v${activeVer}` : hostBin ? "宿主机已就绪" : "未配置"}
                        </Badge>
                      </div>
                      {upd && (
                        <div className="text-xs">
                          {upd.error ? (
                            <span className="text-[var(--destructive)]">检查失败：{upd.error}</span>
                          ) : upd.has_update ? (
                            <span className="font-medium text-amber-700">
                              发现新版本：v{upd.latest_version}
                            </span>
                          ) : upd.latest_version ? (
                            <span className="text-emerald-700">
                              官方最新：v{upd.latest_version}
                              {activeVer ? "（已是最新）" : ""}
                            </span>
                          ) : null}
                        </div>
                      )}
                      <div className="flex items-center justify-between gap-2 text-xs text-[var(--muted-foreground)]">
                        <span>{isCodex ? "协议版本（免下载二进制）" : `已落盘 ${summary?.staged_count ?? 0} 个版本`}</span>
                        <Button
                          variant={upd?.has_update || !activeVer ? "default" : "outline"}
                          size="sm"
                          disabled={submitting}
                          onClick={() => void handleStageRuntime(meta.id, "latest")}
                        >
                          {buttonLabel}
                        </Button>
                      </div>
                    </div>
                  );
                })}
              </div>

              <div className="grid grid-cols-1 gap-4 rounded-xl border border-[var(--border)] bg-[var(--card)] p-5 sm:grid-cols-2">
                <div>
                  <div className="text-[13px] text-[var(--muted-foreground)]">只读挂载父目录</div>
                  <div className="mt-1 truncate font-mono text-[13px] font-medium">
                    {runtimes?.runtimes_dir || "未配置"}
                  </div>
                </div>
                <div>
                  <div className="text-[13px] text-[var(--muted-foreground)]">自动识别容器架构</div>
                  <div className="mt-1 font-mono text-[13px] font-medium">
                    {runtimes?.default_abi || "linux-x64"}
                  </div>
                </div>
              </div>

              <div className="overflow-hidden rounded-xl border border-[var(--border)] bg-[var(--card)]">
                <Table>
                  <TableHeader>
                    <TableRow>
                      <TableHead>版本</TableHead>
                      <TableHead>ABI</TableHead>
                      <TableHead>容器只读路径</TableHead>
                      <TableHead>文件大小</TableHead>
                      <TableHead>落盘时间</TableHead>
                      <TableHead>状态</TableHead>
                      <TableHead className="text-right">操作</TableHead>
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {(runtimes?.items ?? []).map((rt) => {
                      const toolName = rt.tool || "claude";
                      return (
                        <TableRow key={`${toolName}-${rt.version}`}>
                          <TableCell className="font-mono text-[13px] font-medium">
                            {toolName} {rt.version}
                          </TableCell>
                          <TableCell className="font-mono text-[13px] text-[var(--muted-foreground)]">
                            {rt.abi}
                          </TableCell>
                          <TableCell className="font-mono text-[13px] text-[var(--muted-foreground)]">
                            {rt.container_path}
                          </TableCell>
                          <TableCell className="tabular-nums text-[var(--muted-foreground)]">
                            {(rt.size_bytes / (1024 * 1024)).toFixed(1)} MB
                          </TableCell>
                          <TableCell className="tabular-nums text-[13px] text-[var(--muted-foreground)]">
                            {rt.modified_at.replace("T", " ").replace("Z", " UTC")}
                          </TableCell>
                          <TableCell>
                            <Badge variant={rt.active ? "success" : "neutral"}>
                              {rt.active ? "默认生效" : "已就绪"}
                            </Badge>
                          </TableCell>
                          <TableCell className="text-right">
                            <div className="flex justify-end gap-2">
                              {!rt.active && (
                                <Button
                                  variant="outline"
                                  size="sm"
                                  disabled={submitting}
                                  onClick={() => void handleActivateRuntime(toolName, rt.version, false)}
                                >
                                  设为默认
                                </Button>
                              )}
                              <Button
                                variant="accent"
                                size="sm"
                                disabled={submitting}
                                onClick={() => void handleActivateRuntime(toolName, rt.version, true)}
                              >
                                {rt.active ? "滚动重启实例" : "生效并重启"}
                              </Button>
                            </div>
                          </TableCell>
                        </TableRow>
                      );
                    })}
                    {(runtimes?.items ?? []).length === 0 && (
                      <TableRow>
                        <TableCell colSpan={7} className="py-10 text-center text-[var(--muted-foreground)]">
                          宿主机尚未落盘官方 CLI 版本，点击右上角「拉取官方版本」下载并校验。
                        </TableCell>
                      </TableRow>
                    )}
                  </TableBody>
                </Table>
              </div>
            </div>
          )}

          {/* SYSTEM */}
          {section === "system" && (
            <div className="space-y-6">
              {/* 1. 硬件水位与余量卡片 */}
              <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-4">
                <div className="rounded-xl border border-[var(--border)] bg-[var(--card)] p-5">
                  <div className="text-[13px] text-[var(--muted-foreground)]">CPU 与平均负载</div>
                  <div className="mt-1.5 text-2xl font-semibold tabular-nums tracking-tight">
                    {systemStatus?.host.cpu_cores ?? "-"} 核
                  </div>
                  <div className="mt-2 text-xs tabular-nums text-[var(--muted-foreground)]">
                    1 / 5 / 15 分钟负载：
                    {systemStatus
                      ? `${systemStatus.host.load_1m.toFixed(2)} / ${systemStatus.host.load_5m.toFixed(2)} / ${systemStatus.host.load_15m.toFixed(2)}`
                      : "读取中"}
                  </div>
                </div>

                <div className="rounded-xl border border-[var(--border)] bg-[var(--card)] p-5">
                  <div className="flex items-center justify-between text-[13px] text-[var(--muted-foreground)]">
                    <span>可用内存与扩容余量</span>
                    <span className="tabular-nums font-medium text-[var(--foreground)]">
                      {systemStatus ? `${systemStatus.host.mem_used_pct.toFixed(0)}%` : "-"}
                    </span>
                  </div>
                  <div className="mt-1.5 text-2xl font-semibold tabular-nums tracking-tight">
                    剩余 {formatBytes(systemStatus?.host.mem_avail_bytes ?? 0)}
                  </div>
                  <div className="mt-2 h-1.5 w-full overflow-hidden rounded-full bg-[var(--muted)]">
                    <div
                      className="h-full bg-[var(--accent)]"
                      style={{ width: `${Math.min(100, systemStatus?.host.mem_used_pct ?? 0)}%` }}
                    />
                  </div>
                  <div className="mt-2 text-xs text-[var(--muted-foreground)]">
                    总计 {formatBytes(systemStatus?.host.mem_total_bytes ?? 0)} · 预估还可再开{" "}
                    <span className="font-semibold text-[var(--foreground)]">
                      ~{systemStatus?.host.estimated_extra_pods ?? 0} 个
                    </span>{" "}
                    活跃实例
                  </div>
                </div>

                <div className="rounded-xl border border-[var(--border)] bg-[var(--card)] p-5">
                  <div className="flex items-center justify-between text-[13px] text-[var(--muted-foreground)]">
                    <span>数据盘空间</span>
                    <span className="tabular-nums font-medium text-[var(--foreground)]">
                      {systemStatus ? `${systemStatus.host.disk_used_pct.toFixed(0)}%` : "-"}
                    </span>
                  </div>
                  <div className="mt-1.5 text-2xl font-semibold tabular-nums tracking-tight">
                    可用 {formatBytes(systemStatus?.host.disk_free_bytes ?? 0)}
                  </div>
                  <div className="mt-2 h-1.5 w-full overflow-hidden rounded-full bg-[var(--muted)]">
                    <div
                      className="h-full bg-[var(--accent)]"
                      style={{ width: `${Math.min(100, systemStatus?.host.disk_used_pct ?? 0)}%` }}
                    />
                  </div>
                  <div className="mt-2 text-xs text-[var(--muted-foreground)]">
                    总计 {formatBytes(systemStatus?.host.disk_total_bytes ?? 0)} · 配置库体积{" "}
                    {formatBytes(systemStatus?.host.db_size_bytes ?? 0)}
                  </div>
                </div>

                <div className="rounded-xl border border-[var(--border)] bg-[var(--card)] p-5">
                  <div className="text-[13px] text-[var(--muted-foreground)]">服务器环境与运行时长</div>
                  <div className="mt-1.5 truncate text-lg font-semibold tracking-tight">
                    {systemStatus?.host.os_name || "Linux"}
                  </div>
                  <div className="mt-2 text-xs text-[var(--muted-foreground)]">
                    架构 {systemStatus?.host.arch || "-"} · 已连续运行{" "}
                    <span className="font-medium text-[var(--foreground)]">
                      {formatUptime(systemStatus?.host.uptime_seconds ?? 0)}
                    </span>
                  </div>
                </div>
              </div>

              {/* 2. 核心底层服务健康自检 */}
              <div className="space-y-3">
                <h2 className="text-base font-semibold tracking-[-0.01em]">底层依赖组件健康自检</h2>
                <div className="overflow-hidden rounded-xl border border-[var(--border)] bg-[var(--card)]">
                  <Table>
                    <TableHeader>
                      <TableRow>
                        <TableHead>服务组件</TableHead>
                        <TableHead>当前状态</TableHead>
                        <TableHead>版本 / 运行信息</TableHead>
                        <TableHead>职责说明</TableHead>
                      </TableRow>
                    </TableHeader>
                    <TableBody>
                      <TableRow>
                        <TableCell className="font-medium">隔离网络守护服务 (apiary-netd)</TableCell>
                        <TableCell>
                          <Badge variant={systemStatus?.netd_healthy ? "success" : "danger"}>
                            {systemStatus?.netd_healthy ? "运行正常" : "连接断开"}
                          </Badge>
                        </TableCell>
                        <TableCell className="font-mono text-[13px] text-[var(--muted-foreground)]">
                          独立守护进程
                        </TableCell>
                        <TableCell className="whitespace-normal text-[13px] text-[var(--muted-foreground)]">
                          接管所有实例虚拟网卡，强制流量 100% 经绑定的代理节点出去，绝不泄露本机机房 IP
                        </TableCell>
                      </TableRow>

                      <TableRow>
                        <TableCell className="font-medium">Docker 容器引擎</TableCell>
                        <TableCell>
                          <Badge variant={systemStatus?.docker_ok ? "success" : "danger"}>
                            {systemStatus?.docker_ok ? "运行正常" : "不可用"}
                          </Badge>
                        </TableCell>
                        <TableCell className="font-mono text-[13px] text-[var(--muted-foreground)]">
                          {systemStatus?.docker_version || "未检测到"} · 运行中 {systemStatus?.running_containers ?? 0} 个实例容器
                        </TableCell>
                        <TableCell className="whitespace-normal text-[13px] text-[var(--muted-foreground)]">
                          为每个订阅账号隔离独立目录、主机名、MAC 地址与系统时区
                        </TableCell>
                      </TableRow>

                      <TableRow>
                        <TableCell className="font-medium">Mihomo 代理协议内核</TableCell>
                        <TableCell>
                          <Badge variant={systemStatus?.mihomo_ok ? "success" : "warning"}>
                            {systemStatus?.mihomo_ok ? "已就绪" : "未安装"}
                          </Badge>
                        </TableCell>
                        <TableCell className="font-mono text-[13px] text-[var(--muted-foreground)]">
                          {systemStatus?.mihomo_version || "仅支持直填 HTTP/SOCKS5"}
                        </TableCell>
                        <TableCell className="whitespace-normal text-[13px] text-[var(--muted-foreground)]">
                          驱动 Clash Verge 导出的 VLESS、VMess、Hysteria2、TUIC、AnyTLS 等代理协议节点
                        </TableCell>
                      </TableRow>

                      <TableRow>
                        <TableCell className="font-medium">官方 Claude CLI 运行时</TableCell>
                        <TableCell>
                          <Badge variant={systemStatus?.claude_ok ? "success" : "warning"}>
                            {systemStatus?.claude_ok ? "已就绪" : "待拉取"}
                          </Badge>
                        </TableCell>
                        <TableCell className="font-mono text-[13px] text-[var(--muted-foreground)]">
                          {systemStatus?.claude_version
                            ? `claude ${systemStatus.claude_version}（共落盘 ${systemStatus.staged_runtimes} 个版本）`
                            : "可在「CLI 运行时」页面一键拉取"}
                        </TableCell>
                        <TableCell className="whitespace-normal text-[13px] text-[var(--muted-foreground)]">
                          只读共享挂载至所有实例容器内，升级客户端版本无需重新打包镜像
                        </TableCell>
                      </TableRow>
                    </TableBody>
                  </Table>
                </div>
              </div>

              {/* 3. 最近后台操作记录 */}
              <div className="space-y-3">
                <h2 className="text-base font-semibold tracking-[-0.01em]">最近后台变更记录</h2>
                <div className="overflow-hidden rounded-xl border border-[var(--border)] bg-[var(--card)]">
                  <Table>
                    <TableHeader>
                      <TableRow>
                        <TableHead>时间</TableHead>
                        <TableHead>操作内容</TableHead>
                        <TableHead>操作对象</TableHead>
                        <TableHead>变更结果</TableHead>
                      </TableRow>
                    </TableHeader>
                    <TableBody>
                      {(systemStatus?.audit_logs ?? []).map((log) => (
                        <TableRow key={log.id}>
                          <TableCell className="tabular-nums text-[13px] text-[var(--muted-foreground)]">
                            {log.created_at.replace("T", " ").replace("Z", " UTC")}
                          </TableCell>
                          <TableCell className="font-medium">
                            {auditActionLabel(log.target_type, log.action)}
                          </TableCell>
                          <TableCell className="font-mono text-[13px]">{log.target_id}</TableCell>
                          <TableCell className="max-w-[380px] text-[13px] text-[var(--muted-foreground)]">
                            {(() => {
                              const after = formatAuditStateDisplay(log.action, log.after_state);
                              if (!log.before_state) {
                                return (
                                  <div className="truncate" title={after.full}>
                                    {after.short}
                                  </div>
                                );
                              }
                              const before = formatAuditStateDisplay(log.action, log.before_state);
                              return (
                                <div
                                  className="truncate"
                                  title={`${before.full} → ${after.full}`}
                                >
                                  {before.short} → {after.short}
                                </div>
                              );
                            })()}
                          </TableCell>
                        </TableRow>
                      ))}
                      {(systemStatus?.audit_logs ?? []).length === 0 && (
                        <TableRow>
                          <TableCell colSpan={4} className="py-8 text-center text-[var(--muted-foreground)]">
                            暂无管理变更记录。
                          </TableCell>
                        </TableRow>
                      )}
                    </TableBody>
                  </Table>
                </div>
              </div>
            </div>
          )}
        </div>
      </main>

      {/* Account Auth Dialog */}
      <Dialog
        open={authTargetId !== null}
        onOpenChange={(open) => {
          if (!open) closeAuthDialog();
        }}
      >
        <DialogContent className="max-w-lg">
          <DialogHeader>
            <DialogTitle>登录授权：{authTargetId}</DialogTitle>
            <DialogDescription>
              通过官方 OAuth 授权登录，或直接导入已有的凭据 JSON 文件。
            </DialogDescription>
          </DialogHeader>

          <Tabs
            value={authTab}
            onValueChange={(v) => {
              setAuthTab(v as "oauth" | "import");
              setAuthError("");
            }}
          >
            <TabsList className="w-full">
              <TabsTrigger value="oauth" className="flex-1">
                官方 OAuth 登录
              </TabsTrigger>
              <TabsTrigger value="import" className="flex-1">
                导入 .credentials.json
              </TabsTrigger>
            </TabsList>
          </Tabs>

          {authError && (
            <div className="rounded-md border border-red-200 bg-red-50 px-3 py-2 text-[13px] text-red-800">
              {authError}
            </div>
          )}

          {authTab === "oauth" ? (
            <div className="space-y-3">
              {!authUrl ? (
                <div className="space-y-3 rounded-lg border border-[var(--border)] bg-[var(--muted)]/50 p-4 text-[13px] text-[var(--muted-foreground)]">
                  <p>
                    {authTargetProvider === "codex"
                      ? "点击下方按钮将通过该实例绑定出口发起 OpenAI Codex 设备码授权。"
                      : authTargetProvider === "grok"
                        ? "点击下方按钮将通过该实例绑定出口启动官方 grok login 并生成授权链接。"
                        : authTargetProvider === "agy"
                          ? "点击下方按钮将通过该实例绑定出口启动官方 agy acp --login 并生成 Google 授权链接。"
                          : "点击下方按钮将在该实例独立目录中启动官方 claude auth login，并生成授权链接。"}
                  </p>
                  <Button
                    variant="accent"
                    disabled={authBusy}
                    onClick={() => void handleStartCLIOAuth()}
                  >
                    {authBusy ? "正在生成授权链接..." : "获取官方授权链接"}
                  </Button>
                </div>
              ) : (
                <div className="min-w-0 space-y-3">
                  <div className="flex min-w-0 items-center gap-2 overflow-hidden rounded-md border border-[var(--border)] bg-[var(--muted)]/50 p-3">
                    <span className="min-w-0 flex-1 truncate font-mono text-[13px] text-[var(--foreground)]">
                      {authUrl}
                    </span>
                    <Button
                      variant="outline"
                      size="sm"
                      className="shrink-0"
                      onClick={() => void copyText(authUrl, () => setCopiedAuthUrl(true))}
                    >
                      {copiedAuthUrl ? <Check className="h-3.5 w-3.5" /> : <Copy className="h-3.5 w-3.5" />}
                      {copiedAuthUrl ? "已复制" : "复制"}
                    </Button>
                    {authUrl.startsWith("https://") && (
                      <Button asChild variant="accent" size="sm" className="shrink-0">
                        <a href={authUrl} target="_blank" rel="noopener noreferrer">
                          <ExternalLink className="h-3.5 w-3.5" />
                          打开登录
                        </a>
                      </Button>
                    )}
                  </div>
                  {authUserCode && (
                    <div className="flex items-center justify-between rounded-md border border-[var(--border)] bg-[var(--muted)]/50 px-3 py-2 text-[13px]">
                      <span className="text-[var(--muted-foreground)]">设备验证码（User Code）</span>
                      <span className="font-mono text-[15px] font-semibold tracking-wider text-[var(--foreground)]">
                        {authUserCode}
                      </span>
                    </div>
                  )}
                  {authDialogDone ? (
                    <div className="flex items-center gap-2 rounded-md border border-emerald-200 bg-emerald-50 px-3 py-2.5 text-[13px] text-emerald-900">
                      <Check className="h-4 w-4 shrink-0 text-emerald-700" />
                      <span>
                        授权成功，实例已自动就绪
                        {authTargetHive?.email ? `（${authTargetHive.email}）` : ""}。
                      </span>
                    </div>
                  ) : authTargetProvider === "codex" || authTargetProvider === "grok" ? (
                    <div className="flex items-center gap-2 text-[12px] text-[var(--muted-foreground)]">
                      <RefreshCw className="h-3.5 w-3.5 animate-spin text-[var(--accent)]" />
                      <span>
                        请在浏览器打开上方链接完成登录，系统正在自动轮询状态，成功后此处会立即更新。
                      </span>
                    </div>
                  ) : (
                    <div className="space-y-1.5">
                      <label className="text-[13px] font-medium">
                        粘贴授权码或回调链接
                      </label>
                      <Input
                        value={authCode}
                        onChange={(e) => setAuthCode(e.target.value)}
                        placeholder={
                          authTargetProvider === "agy"
                            ? "粘贴 Google 页面显示的授权码"
                            : "粘贴 Anthropic 页面显示的授权码或 http://localhost:... 回调链接"
                        }
                      />
                    </div>
                  )}
                </div>
              )}
              <DialogFooter>
                <Button variant={authDialogDone ? "accent" : "outline"} onClick={closeAuthDialog}>
                  {authDialogDone
                    ? "完成"
                    : authTargetProvider === "codex" || authTargetProvider === "grok"
                      ? "关闭"
                      : "取消"}
                </Button>
                {authUrl && !authDialogDone && authTargetProvider !== "codex" && authTargetProvider !== "grok" && (
                  <Button
                    variant="accent"
                    disabled={authBusy || !authCode.trim()}
                    onClick={() => void handleCompleteCLIOAuth()}
                  >
                    {authBusy ? "提交中..." : "完成授权"}
                  </Button>
                )}
              </DialogFooter>
            </div>
          ) : (
            <div className="space-y-3">
              <div className="space-y-1.5">
                <label className="text-[13px] font-medium">
                  {authTargetProvider === "codex"
                    ? "粘贴 ~/.codex/auth.json 内容"
                    : authTargetProvider === "grok"
                      ? "粘贴 ~/.grok/auth.json 内容"
                      : authTargetProvider === "agy"
                        ? "粘贴 antigravity-oauth-token 凭据内容"
                        : "粘贴 ~/.claude/.credentials.json 内容"}
                </label>
                <textarea
                  rows={6}
                  value={authCredJson}
                  onChange={(e) => setAuthCredJson(e.target.value)}
                  placeholder='{"claudeAiOauth":{"accessToken":"sk-ant-oat01-...","refreshToken":"sk-ant-ort01-..."}}'
                  className="w-full rounded-md border border-[var(--input)] bg-[var(--card)] p-3 font-mono text-[13px] text-[var(--foreground)] focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-[var(--ring)]"
                />
              </div>
              <DialogFooter>
                <Button variant="outline" onClick={closeAuthDialog}>
                  取消
                </Button>
                <Button
                  variant="accent"
                  disabled={authBusy || !authCredJson.trim()}
                  onClick={() => void handleImportCredentials()}
                >
                  {authBusy ? "写入中..." : "导入并保存凭据"}
                </Button>
              </DialogFooter>
            </div>
          )}
        </DialogContent>
      </Dialog>

      {/* Bind / Change Egress Dialog */}
      <Dialog
        open={egressBindTarget !== null}
        onOpenChange={(open) => {
          if (!open) setEgressBindTarget(null);
        }}
      >
        <DialogContent className="max-w-md">
          <DialogHeader>
            <DialogTitle>绑定出口代理：{egressBindTarget?.id}</DialogTitle>
            <DialogDescription>
              为该账号实例选择独占出口节点。若容器正在运行，更换后将自动热重启容器生效。
            </DialogDescription>
          </DialogHeader>
          <div className="space-y-2 py-2">
            <label className="text-[13px] font-medium">选择出口节点</label>
            <Select
              value={egressBindValue || "__none__"}
              onValueChange={(v) => setEgressBindValue(v === "__none__" ? "" : v)}
            >
              <SelectTrigger>
                <SelectValue placeholder="暂不绑定" />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value="__none__">暂不绑定</SelectItem>
                {egressNodes.map((node) => {
                  const tainted =
                    egressBindTarget !== null &&
                    node.tainted_providers.includes(egressBindTarget.provider);
                  const suffix = [
                    node.protocol,
                    node.country || node.last_ip || "未检测",
                    node.bound_accounts > 0 ? `已绑 ${node.bound_accounts} 号` : "空闲",
                    tainted ? "已污染" : "",
                  ]
                    .filter(Boolean)
                    .join(" · ");
                  return (
                    <SelectItem key={node.id} value={node.id} disabled={tainted}>
                      {node.id} ({suffix})
                    </SelectItem>
                  );
                })}
              </SelectContent>
            </Select>
          </div>
          <DialogFooter>
            <Button variant="outline" onClick={() => setEgressBindTarget(null)}>
              取消
            </Button>
            <Button
              variant="accent"
              disabled={submitting}
              onClick={() => void handleUpdateHiveEgress()}
            >
              {submitting ? "保存中..." : "确认绑定"}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      {/* Reset Identity Confirmation Dialog */}
      <Dialog
        open={resetTarget !== null}
        onOpenChange={(open) => {
          if (!open) setResetTarget(null);
        }}
      >
        <DialogContent className="max-w-md">
          <DialogHeader>
            <DialogTitle>确认一键换机：{resetTarget?.id}</DialogTitle>
            <DialogDescription>
              换机将生成全新的随机主机名、MAC 地址、容器 UUID 与非 root 用户，归档旧身份与旧凭据目录，并将实例状态重置为待授权。
            </DialogDescription>
          </DialogHeader>
          {resetTarget?.status !== "READY" && (
            <div className="space-y-1.5 py-1">
              <label className="text-[13px] font-medium">切换至新的干净出口节点（推荐）</label>
              <Select
                value={resetNewEgress || "__none__"}
                onValueChange={(v) => setResetNewEgress(v === "__none__" ? "" : v)}
              >
                <SelectTrigger>
                  <SelectValue
                    placeholder={
                      resetTarget?.status === "BANNED"
                        ? "暂不绑定（封禁原出口将自动标脏）"
                        : "保持原出口节点"
                    }
                  />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="__none__">
                    {resetTarget?.status === "BANNED"
                      ? "暂不绑定（封禁原出口将自动标脏）"
                      : "保持原出口节点"}
                  </SelectItem>
                  {egressNodes.map((node) => {
                    const tainted =
                      resetTarget !== null &&
                      (node.tainted_providers.includes(resetTarget.provider) ||
                        (resetTarget.status === "BANNED" && node.id === resetTarget.egress_node_id));
                    const suffix = [
                      node.protocol,
                      node.country || node.last_ip || "未检测",
                      node.bound_accounts > 0 ? `已绑 ${node.bound_accounts} 号` : "空闲",
                      tainted ? "已污染" : "",
                    ]
                      .filter(Boolean)
                      .join(" · ");
                    return (
                      <SelectItem key={node.id} value={node.id} disabled={tainted}>
                        {node.id} ({suffix})
                      </SelectItem>
                    );
                  })}
                </SelectContent>
              </Select>
            </div>
          )}
          {resetTarget?.status === "READY" && (
            <div className="rounded-md border border-amber-200 bg-amber-50 px-3 py-2 text-[13px] text-amber-900">
              该实例当前处于「就绪」状态，请先点击「暂停调度」停止接入新请求后再执行换机。
            </div>
          )}
          <DialogFooter>
            <Button variant="outline" onClick={() => setResetTarget(null)}>
              取消
            </Button>
            <Button
              variant="accent"
              disabled={submitting || !resetTarget || resetTarget.status === "READY"}
              onClick={() => {
                if (resetTarget) void handleResetIdentity(resetTarget.id);
              }}
            >
              {submitting ? "执行中..." : "确认换机"}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      {/* Per-Account Concurrency Dialog */}
      <Dialog
        open={concurrencyTarget !== null}
        onOpenChange={(open) => {
          if (!open && !submitting) setConcurrencyTarget(null);
        }}
      >
        <DialogContent className="max-w-md">
          <DialogHeader>
            <DialogTitle>单号并发上限：{concurrencyTarget?.id}</DialogTitle>
            <DialogDescription>
              控制该订阅账号同时处理的活跃生成请求数（立即热更新生效，无需重启隔离容器）。所有账号暂时满并发时，网关会自动有界排队并在任一账号释放空位时即时唤醒。
            </DialogDescription>
          </DialogHeader>
          <form onSubmit={(e) => void handleUpdateHiveConcurrency(e)} className="space-y-3 py-2">
            <div className="space-y-1.5">
              <label className="text-[13px] font-medium">并发上限（0 = 不限，1 ~ 20）</label>
              <Input
                type="number"
                min={0}
                max={20}
                step={1}
                value={concurrencyValue}
                onChange={(e) => setConcurrencyValue(e.target.value)}
              />
            </div>
            <div className="flex flex-wrap gap-1.5">
              {[
                { label: "1（保守）", val: "1" },
                { label: "2（推荐默认）", val: "2" },
                { label: "3", val: "3" },
                { label: "4", val: "4" },
                { label: "6", val: "6" },
                { label: "不限 (0)", val: "0" },
              ].map((preset) => (
                <button
                  key={preset.val}
                  type="button"
                  onClick={() => setConcurrencyValue(preset.val)}
                  className={`rounded-md border px-2.5 py-1 text-xs font-medium transition-colors ${
                    concurrencyValue.trim() === preset.val
                      ? "border-[var(--accent)] bg-[var(--accent-soft)] text-[var(--accent-foreground)]"
                      : "border-[var(--border)] bg-[var(--card)] text-[var(--muted-foreground)] hover:text-[var(--foreground)]"
                  }`}
                >
                  {preset.label}
                </button>
              ))}
            </div>
            <p className="text-xs leading-relaxed text-[var(--muted-foreground)]">
              注：工具回调挂起（最长保留 5 分钟，超期自动全历史重放续跑）与容器内 Claude 进程池上限会根据容器 cgroup 内存自动计算与回收，无需手动配置。
            </p>
            <DialogFooter>
              <Button type="button" variant="outline" disabled={submitting} onClick={() => setConcurrencyTarget(null)}>
                取消
              </Button>
              <Button type="submit" variant="accent" disabled={submitting}>
                {submitting ? "保存中..." : "保存生效"}
              </Button>
            </DialogFooter>
          </form>
        </DialogContent>
      </Dialog>

      {/* Unified Edit Subscription Config Dialog (Concurrency + Egress + Models) */}
      <Dialog
        open={modelsTarget !== null}
        onOpenChange={(open) => {
          if (!open && !submitting) {
            setModelsTarget(null);
            setModelsEditCustomInput("");
          }
        }}
      >
        <DialogContent className="max-h-[90vh] max-w-2xl overflow-y-auto">
          <DialogHeader>
            <DialogTitle>编辑订阅配置：{modelsTarget?.id}</DialogTitle>
            <DialogDescription>
              统一调整该订阅的单号并发上限、出口代理节点与接入模型范围，保存后实时生效。
            </DialogDescription>
          </DialogHeader>
          <div className="space-y-4 py-1">
            {/* 1. 并发与出口代理 */}
            <div className="grid grid-cols-1 gap-3 rounded-lg border border-[var(--border)] bg-[var(--muted)]/20 p-3.5 sm:grid-cols-2">
              <div className="space-y-1.5">
                <label className="text-[13px] font-medium">单号并发上限</label>
                <Input
                  type="number"
                  min={0}
                  max={20}
                  value={concurrencyValue}
                  onChange={(e) => setConcurrencyValue(e.target.value)}
                  placeholder="默认 2（填 0 表示不限）"
                />
                <div className="flex flex-wrap gap-1 pt-0.5">
                  {[0, 1, 2, 4, 8].map((preset) => (
                    <button
                      key={preset}
                      type="button"
                      onClick={() => setConcurrencyValue(String(preset))}
                      className={`rounded border px-2 py-0.5 text-[11px] font-medium transition-colors ${
                        concurrencyValue.trim() === String(preset)
                          ? "border-[var(--accent)] bg-[var(--accent-soft)] text-[var(--accent-foreground)]"
                          : "border-[var(--border)] bg-[var(--card)] text-[var(--muted-foreground)] hover:text-[var(--foreground)]"
                      }`}
                    >
                      {preset === 0 ? "不限" : `${preset} 并发`}
                    </button>
                  ))}
                </div>
              </div>
              <div className="space-y-1.5">
                <label className="text-[13px] font-medium">
                  绑定出口节点{modelsTarget?.provider === "claude_code" ? "" : "（可选，默认直连）"}
                </label>
                <Select
                  value={egressBindValue || "__none__"}
                  onValueChange={(v) => setEgressBindValue(v === "__none__" ? "" : v)}
                >
                  <SelectTrigger>
                    <SelectValue placeholder="暂不绑定" />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="__none__">
                      {modelsTarget?.provider === "claude_code"
                        ? "暂不绑定"
                        : "不绑定代理（本机直连）"}
                    </SelectItem>
                    {egressNodes.map((node) => {
                      const tainted =
                        modelsTarget !== null &&
                        node.tainted_providers.includes(modelsTarget.provider);
                      const suffix = [
                        node.protocol,
                        node.country || node.last_ip || "未检测",
                        node.bound_accounts > 0 ? `已绑 ${node.bound_accounts} 号` : "空闲",
                        tainted ? "已污染" : "",
                      ]
                        .filter(Boolean)
                        .join(" · ");
                      return (
                        <SelectItem key={node.id} value={node.id} disabled={tainted}>
                          {node.id} ({suffix})
                        </SelectItem>
                      );
                    })}
                  </SelectContent>
                </Select>
              </div>
            </div>

            {/* 2. 接入模型范围 */}
            <div className="space-y-2">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <div className="flex items-center gap-2">
                  <label className="text-[13px] font-semibold">接入模型范围</label>
                  {editModelsLoading ? (
                    <Badge variant="neutral">正在从接口拉取可用模型...</Badge>
                  ) : editModelsSource === "live" && editLiveModels.length > 0 ? (
                    <Badge variant="success">已从接口获取 {editLiveModels.length} 个模型</Badge>
                  ) : (
                    <Badge variant="warning">使用默认模型目录</Badge>
                  )}
                </div>
                {modelsTarget && (
                  <Button
                    variant="outline"
                    size="sm"
                    disabled={editModelsLoading}
                    onClick={() => void fetchLiveModelsForHive(modelsTarget.id, true, "edit")}
                  >
                    <RefreshCw className={`h-3.5 w-3.5 ${editModelsLoading ? "animate-spin" : ""}`} />
                    从接口刷新模型
                  </Button>
                )}
              </div>
              {editModelsError && (
                <div className="text-xs text-amber-700">
                  接口拉取提示：{editModelsError}（已回退默认模型列表）
                </div>
              )}
              {(() => {
                const targetProv = modelsTarget?.provider ?? "claude_code";
                const provCatalog =
                  editLiveModels.length > 0 ? editLiveModels : modelsForProvider(targetProv);
                return (
                  <ModelScopePicker
                    provider={targetProv}
                    mode={modelsEditMode}
                    onModeChange={(m) => {
                      setModelsEditMode(m);
                      if (m === "custom" && modelsEditChosen.length === 0 && !modelsEditCustomTouched) {
                        setModelsEditCustomTouched(true);
                        setModelsEditChosen(
                          targetProv === "claude_code"
                            ? provCatalog.filter(isProPresetModel).map((x) => x.id)
                            : provCatalog.map((x) => x.id)
                        );
                      }
                    }}
                    chosen={modelsEditChosen}
                    onChosenChange={(next) => {
                      setModelsEditCustomTouched(true);
                      setModelsEditChosen(next);
                    }}
                    pendingInput={modelsEditCustomInput}
                    onPendingInputChange={setModelsEditCustomInput}
                    catalog={provCatalog}
                    discoveredExtra={modelsTarget?.discovered_models}
                  />
                );
              })()}
            </div>
          </div>
          <DialogFooter>
            <Button
              variant="outline"
              disabled={submitting}
              onClick={() => {
                setModelsTarget(null);
                setModelsEditCustomInput("");
              }}
            >
              取消
            </Button>
            <Button
              variant="accent"
              disabled={
                submitting ||
                (modelsEditMode === "custom" &&
                  modelsEditChosen.length === 0 &&
                  !modelsEditCustomInput.trim())
              }
              onClick={() => void handleSaveHiveModels()}
            >
              {submitting ? "保存中..." : "保存生效"}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      {/* Delete Account Confirmation Dialog */}
      <Dialog
        open={deleteTarget !== null}
        onOpenChange={(open) => {
          if (!open && !submitting) {
            setDeleteTarget(null);
            setDeleteForce(false);
          }
        }}
      >
        <DialogContent className="max-w-md">
          <DialogHeader>
            <DialogTitle>确认移除订阅：{liveDeleteTarget?.id}</DialogTitle>
            <DialogDescription>
              此操作将停止并移除该实例的隔离容器、虚拟网卡门控以及宿主机本地保存的 OAuth 登录凭据目录（不会注销或影响您的 Anthropic 官方账号本身，历史用量汇总与审计日志将予保留）。
            </DialogDescription>
          </DialogHeader>
          <div className="space-y-3 py-1">
            <div className="rounded-lg border border-[var(--border)] bg-[var(--muted)]/45 px-3.5 py-2.5 text-[13px]">
              <div className="flex items-center justify-between">
                <span className="text-[var(--muted-foreground)]">实例标识</span>
                <span className="font-mono font-medium">{liveDeleteTarget?.id}</span>
              </div>
              <div className="mt-1 flex items-center justify-between">
                <span className="text-[var(--muted-foreground)]">绑定邮箱</span>
                <span className="max-w-[240px] truncate">{liveDeleteTarget?.email || "未记录"}</span>
              </div>
              <div className="mt-1 flex items-center justify-between">
                <span className="text-[var(--muted-foreground)]">当前状态</span>
                <span>{liveDeleteTarget ? statusLabel(liveDeleteTarget.status) : "-"}</span>
              </div>
            </div>

            {((liveDeleteTarget?.active_requests ?? 0) > 0 ||
              (liveDeleteTarget?.parked_requests ?? 0) > 0) && (
              <div className="space-y-2 rounded-lg border border-amber-200 bg-amber-50 p-3 text-[13px] text-amber-950">
                <p>
                  该实例当前仍有{" "}
                  <strong>{liveDeleteTarget?.active_requests ?? 0}</strong> 个活跃请求、
                  <strong>{liveDeleteTarget?.parked_requests ?? 0}</strong> 个挂起工具回调。建议先暂停调度等待排空。
                </p>
                <label className="flex cursor-pointer items-center gap-2 text-xs font-medium">
                  <input
                    type="checkbox"
                    checked={deleteForce}
                    onChange={(e) => setDeleteForce(e.target.checked)}
                    className="h-3.5 w-3.5 rounded border-amber-400 accent-red-600"
                  />
                  强制中断进行中的请求并立即删除
                </label>
              </div>
            )}
          </div>
          <DialogFooter>
            <Button
              variant="outline"
              disabled={submitting}
              onClick={() => {
                setDeleteTarget(null);
                setDeleteForce(false);
              }}
            >
              取消
            </Button>
            <Button
              variant="accent"
              className="bg-red-600 text-white hover:bg-red-700"
              disabled={
                submitting ||
                (((liveDeleteTarget?.active_requests ?? 0) > 0 ||
                  (liveDeleteTarget?.parked_requests ?? 0) > 0) &&
                  !deleteForce)
              }
              onClick={() => void handleDeleteHive()}
            >
              {submitting ? "删除中..." : "确认删除"}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </div>
  );
}

function ModelScopePicker({
  provider,
  mode,
  onModeChange,
  chosen,
  onChosenChange,
  pendingInput,
  onPendingInputChange,
  catalog,
  discoveredExtra,
}: {
  provider: string;
  mode: "all" | "custom";
  onModeChange: (mode: "all" | "custom") => void;
  chosen: string[];
  onChosenChange: (models: string[]) => void;
  pendingInput: string;
  onPendingInputChange: (val: string) => void;
  catalog: ModelOption[];
  discoveredExtra?: string[];
}) {
  const [filterQuery, setFilterQuery] = useState("");
  const [showAllChips, setShowAllChips] = useState(false);

  const ownDiscoveredSet = useMemo(
    () => new Set(discoveredExtra ?? []),
    [discoveredExtra]
  );

  const mergedOptions = useMemo<ModelOption[]>(() => {
    const map = new Map<string, ModelOption>();
    for (const m of catalog) {
      map.set(m.id, m);
    }
    for (const id of discoveredExtra ?? []) {
      if (!map.has(id)) {
        map.set(id, { id, name: id, gated: true });
      }
    }
    for (const id of chosen) {
      if (!map.has(id)) {
        map.set(id, { id, name: id });
      }
    }
    return Array.from(map.values());
  }, [catalog, discoveredExtra, chosen]);

  const trimmedQuery = filterQuery.trim().toLowerCase();
  const filteredOptions = useMemo(() => {
    if (!trimmedQuery) return mergedOptions;
    return mergedOptions.filter(
      (m) =>
        m.id.toLowerCase().includes(trimmedQuery) ||
        (m.name ?? "").toLowerCase().includes(trimmedQuery)
    );
  }, [mergedOptions, trimmedQuery]);

  const maxVisible = 60;
  const visibleOptions =
    trimmedQuery || showAllChips ? filteredOptions : filteredOptions.slice(0, maxVisible);
  const hiddenCount = Math.max(0, filteredOptions.length - visibleOptions.length);

  function toggleModel(id: string) {
    if (mode === "all") {
      onModeChange("custom");
      onChosenChange([id]);
      return;
    }
    if (chosen.includes(id)) {
      onChosenChange(chosen.filter((x) => x !== id));
    } else {
      onChosenChange([...chosen, id]);
    }
  }

  function addCustomModel() {
    if (!pendingInput.trim()) return;
    const parsed = parseCustomModelTokens(pendingInput);
    if (parsed.error) {
      toast.error(parsed.error);
      return;
    }
    if (mode === "all") {
      onModeChange("custom");
    }
    const next = mode === "all" ? [] : [...chosen];
    for (const id of parsed.ids) {
      if (!next.includes(id)) {
        next.push(id);
      }
    }
    onChosenChange(next);
    onPendingInputChange("");
  }

  return (
    <div className="space-y-2.5 rounded-lg border border-[var(--border)] bg-[var(--muted)]/30 p-3">
      {/* Top bar: Magpie-style compact status + actions */}
      <div className="flex flex-wrap items-center justify-between gap-2 text-xs">
        <span className="text-[var(--muted-foreground)]">
          {mode === "all" ? (
            <>
              <strong className="font-medium text-[var(--foreground)]">全部可用模型</strong>
              {mergedOptions.length > 0
                ? `（共 ${mergedOptions.length} 个，点击下方模型胶囊可单独指定）`
                : "（默认跟随订阅全部模型）"}
            </>
          ) : chosen.length === 0 && !pendingInput.trim() ? (
            <span className="text-amber-700">请至少点选 1 个模型，或恢复「全部模型」</span>
          ) : (
            <>
              已选 <strong className="font-medium text-[var(--foreground)]">{chosen.length}</strong> /{" "}
              {mergedOptions.length} 个模型
            </>
          )}
        </span>
        <div className="flex flex-wrap items-center gap-1.5">
          {mode === "custom" && (
            <button
              type="button"
              onClick={() => {
                onModeChange("all");
                onChosenChange([]);
              }}
              className="rounded border border-[var(--accent)] bg-[var(--accent-soft)] px-2 py-0.5 font-medium text-[var(--accent-foreground)] hover:opacity-90 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-[var(--ring)]"
            >
              全部模型
            </button>
          )}
          {provider === "claude_code" && (
            <>
              <button
                type="button"
                onClick={() => {
                  onModeChange("custom");
                  onChosenChange(mergedOptions.filter(isProPresetModel).map((m) => m.id));
                }}
                className="rounded border border-[var(--border)] bg-[var(--card)] px-2 py-0.5 font-medium text-[var(--foreground)] hover:border-[var(--accent)] focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-[var(--ring)]"
              >
                仅 Sonnet + Haiku
              </button>
              <button
                type="button"
                onClick={() => {
                  onModeChange("custom");
                  onChosenChange(
                    mergedOptions
                      .filter(
                        (m) =>
                          m.family === "opus" ||
                          m.family === "fable" ||
                          m.id.includes("opus") ||
                          m.id.includes("fable") ||
                          ownDiscoveredSet.has(m.id)
                      )
                      .map((m) => m.id)
                  );
                }}
                className="rounded border border-[var(--border)] bg-[var(--card)] px-2 py-0.5 font-medium text-[var(--foreground)] hover:border-[var(--accent)] focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-[var(--ring)]"
              >
                仅 Opus / Fable
              </button>
            </>
          )}
          {filteredOptions.length > 0 && (
            <button
              type="button"
              onClick={() => {
                onModeChange("custom");
                const ids = filteredOptions.map((m) => m.id);
                if (trimmedQuery) {
                  const merged = [...chosen];
                  for (const id of ids) {
                    if (!merged.includes(id)) merged.push(id);
                  }
                  onChosenChange(merged);
                } else {
                  onChosenChange(ids);
                }
              }}
              className="rounded border border-[var(--border)] bg-[var(--card)] px-2 py-0.5 text-[var(--muted-foreground)] hover:text-[var(--foreground)] focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-[var(--ring)]"
            >
              {trimmedQuery ? "选筛选结果" : "全选"}
            </button>
          )}
          {mode === "custom" && chosen.length > 0 && (
            <button
              type="button"
              onClick={() => onChosenChange([])}
              className="rounded border border-[var(--border)] bg-[var(--card)] px-2 py-0.5 text-[var(--muted-foreground)] hover:text-[var(--foreground)] focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-[var(--ring)]"
            >
              清空
            </button>
          )}
        </div>
      </div>

      {/* Search bar when model list has > 10 items (matching Magpie's filter input) */}
      {mergedOptions.length > 10 && (
        <Input
          value={filterQuery}
          onChange={(e) => setFilterQuery(e.target.value)}
          placeholder={`搜索 ${mergedOptions.length} 个模型（按名称或 ID 过滤）...`}
          className="h-8 text-xs"
        />
      )}

      {/* Always-visible interactive model chips */}
      <div className="flex max-h-48 flex-wrap gap-1.5 overflow-y-auto pr-1">
        {visibleOptions.map((m) => {
          const active = mode === "all" || chosen.includes(m.id);
          const explicitlyPicked = mode === "custom" && chosen.includes(m.id);
          const isOwnGated = ownDiscoveredSet.has(m.id);
          const hasReadableName = Boolean(m.name && m.name !== m.id);
          return (
            <button
              key={m.id}
              type="button"
              aria-pressed={active}
              onClick={() => toggleModel(m.id)}
              title={hasReadableName ? `${m.name} (${m.id})` : m.id}
              className={`inline-flex items-center gap-1 rounded-full border px-2.5 py-1 text-xs font-medium transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-[var(--ring)] ${
                explicitlyPicked
                  ? "border-[var(--accent)] bg-[var(--accent-soft)] text-[var(--accent-foreground)]"
                  : mode === "all"
                    ? "border-[var(--border)] bg-[var(--card)] text-[var(--foreground)] hover:border-[var(--accent)]"
                    : "border-[var(--border)] bg-[var(--card)]/70 text-[var(--muted-foreground)] hover:border-[var(--accent)]/60 hover:text-[var(--foreground)]"
              }`}
            >
              {explicitlyPicked && <Check className="h-3 w-3 shrink-0" />}
              <span className="font-mono">{m.id}</span>
              {isOwnGated ? (
                <span className="rounded bg-amber-500/15 px-1 text-[10px] text-amber-800">
                  专属
                </span>
              ) : (
                m.gated && (
                  <span className="rounded bg-[var(--muted)] px-1 text-[10px] text-[var(--muted-foreground)]">
                    灰度
                  </span>
                )
              )}
            </button>
          );
        })}
        {hiddenCount > 0 && (
          <button
            type="button"
            onClick={() => setShowAllChips(true)}
            className="rounded-full border border-dashed border-[var(--border)] px-2.5 py-1 text-xs text-[var(--muted-foreground)] hover:border-[var(--accent)] hover:text-[var(--foreground)]"
          >
            展开其余 {hiddenCount} 个模型
          </button>
        )}
        {filteredOptions.length === 0 && (
          <span className="py-1 text-xs text-[var(--muted-foreground)]">
            {trimmedQuery ? `没有匹配「${filterQuery.trim()}」的模型。` : "暂无可用模型，完成授权后点击刷新或手动添加。"}
          </span>
        )}
      </div>

      {/* Manual add custom model ID */}
      <div className="flex items-center gap-2 pt-0.5">
        <Input
          value={pendingInput}
          onChange={(e) => onPendingInputChange(e.target.value)}
          onKeyDown={(e) => {
            if (e.key === "Enter") {
              e.preventDefault();
              addCustomModel();
            }
          }}
          placeholder="手动补充自定义模型 ID（可逗号分隔，按回车添加）"
          className="h-8 text-xs font-mono"
        />
        <Button
          type="button"
          variant="outline"
          size="sm"
          className="shrink-0"
          onClick={addCustomModel}
        >
          添加
        </Button>
      </div>
    </div>
  );
}

function StatBlock({
  label,
  value,
  sub,
}: {
  label: string;
  value: string;
  sub: string;
}) {
  return (
    <div className="p-5">
      <div className="text-[13px] font-medium text-[var(--muted-foreground)]">
        {label}
      </div>
      <div className="mt-2 text-[28px] font-semibold leading-none tracking-[-0.03em] tabular-nums text-[var(--foreground)]">
        {value}
      </div>
      <div className="mt-2 text-[13px] text-[var(--muted-foreground)]">{sub}</div>
    </div>
  );
}
