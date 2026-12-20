import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  Activity,
  AlertTriangle,
  Check,
  ChevronDown,
  ChevronRight,
  Play,
  RotateCcw,
  Sparkles,
  Square,
  X,
} from "lucide-react";
import { toast } from "sonner";
import {
  CartesianGrid,
  Line,
  LineChart,
  PolarAngleAxis,
  PolarGrid,
  PolarRadiusAxis,
  Radar,
  RadarChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import { Badge } from "./ui/badge";
import { Button } from "./ui/button";
import { Checkbox } from "./ui/checkbox";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "./ui/dialog";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "./ui/select";
import { Separator } from "./ui/separator";
import { Input } from "./ui/input";
import { Switch } from "./ui/switch";

type Account = {
  id: string;
  label: string;
  email?: string;
  provider: string;
  status: string;
  group_id?: string;
};
type ModelOption = {
  id: string;
  name: string;
  family?: string;
  efforts?: string[];
};
type Settings = {
  auto: boolean;
  auto_pause: boolean;
  model: string;
  effort: string;
  hours: number;
  recovery_hours: number;
  daily: number;
};
type Profile = { bank: string; model: string; effort: string; mode: string };
type Observation = {
  requested: string;
  actual: string;
  source: string;
  at: string;
};
type Summary = {
  latest: number;
  status: string;
  checked?: string;
  score?: number;
  error?: string;
  observed: number;
  mismatches: number;
  last?: Observation;
  mismatch?: Observation;
  low: number;
  pass: number;
  confirmation?: Profile;
  last_profile?: Profile;
};
type Job = Profile & { done: number; total: number };
type Snapshot = {
  custom_settings?: boolean;
  settings: Settings;
  accounts: Record<string, Summary>;
  jobs: Record<string, Job>;
  remaining: number;
  models?: ModelOption[];
  default_model?: string;
  baselines: (Profile & {
    id: number;
    account_id: string;
    group_id: string;
    score: number;
  })[];
};
type Sample = {
  id: string;
  status: string;
  round: number;
  score: number | null;
  turns: number;
  calls: number;
  input_tokens: number;
  output_tokens: number;
  elapsed_ms: number;
  checks?: Record<string, boolean>;
};
type Run = Profile & {
  id: number;
  account_id: string;
  source: string;
  finished: string;
  error?: string;
  verdict: string;
  score: number | null;
  baseline?: number;
  dimensions?: Record<string, number>;
  samples: Sample[] | null;
  input_tokens: number;
  output_tokens: number;
  fingerprint?: {
    prediction: string;
    family: string;
    probability?: number;
    built_at: string;
  };
};

type ConfirmState = {
  title: string;
  description: string;
  confirmLabel: string;
  variant?: "default" | "destructive";
  onConfirm: () => Promise<void>;
};

const endpoint = "/api/v1/codex/quality";
const modes: Record<string, string> = {
  quick: "快检 · 4 题",
  full: "完整 · 12 题",
  deep: "深测 · 36 题",
  fingerprint: "Dubias 指纹",
};
const labels: Record<string, string> = {
  unknown: "未检测",
  healthy: "正常",
  suspect: "疑似降智",
  degraded: "已降智",
  recovering: "恢复观察",
  uncalibrated: "待校准",
  no_control: "缺少健康对照",
  different_profile: "与暂停时配置不同",
  invalid: "检测失败",
  auxiliary: "辅助参考",
  no_submission: "未提交",
  correct: "正确",
  incorrect: "未全对",
  received: "已收到",
};
const domains: Record<string, string> = {
  knowledge: "知识",
  reasoning: "推理",
  code: "代码",
  context: "上下文",
  instruction: "指令",
  tool_use: "工具",
};

const date = (s?: string) =>
  s
    ? new Date(s).toLocaleString("zh-CN", {
        month: "numeric",
        day: "numeric",
        hour: "2-digit",
        minute: "2-digit",
      })
    : "";
const points = (v?: number | null) => (v == null ? "—" : v.toFixed(1));
const profile = (p: Profile) => [p.bank, p.model, p.effort, p.mode].join("/");
const held = (s?: Summary) =>
  s?.status === "degraded" || s?.status === "recovering";
const failedOnly = (s?: Summary) =>
  !!s?.error && (!s.status || s.status === "unknown") && s.score == null;
const errorLabel = (err?: string) => {
  if (!err) return "";
  return (
    (
      {
        timeout: "超时",
        empty_response: "空响应",
        not_ready: "账号不可用",
        busy: "繁忙",
        worker_unreachable: "Worker 不可达",
        worker_start: "Worker 启动失败",
        account_changed: "账号状态变更",
      } as Record<string, string>
    )[err] || err
  );
};
const rateText = (outputTokens: number, elapsedMs: number) =>
  outputTokens > 0 && elapsedMs > 0
    ? `${(outputTokens / (elapsedMs / 1000)).toFixed(1)} tok/s`
    : "";
const runRateText = (samples?: Sample[] | null) => {
  if (!samples || samples.length === 0) return "";
  let out = 0;
  let ms = 0;
  for (const s of samples) {
    if (s.output_tokens > 0 && s.elapsed_ms > 0) {
      out += s.output_tokens;
      ms += s.elapsed_ms;
    }
  }
  return rateText(out, ms);
};
const accountName = (a?: Account, fallback = "") =>
  a?.email?.trim() || a?.label?.trim() || a?.id || fallback;

function statusLabel(s?: Summary) {
  if (failedOnly(s)) return `检测失败 (${errorLabel(s?.error)})`;
  if (s?.status === "unknown" && s.score != null) return "待校准";
  return labels[s?.status || "unknown"] || s?.status || "未检测";
}

function statusVariant(
  st?: string,
  hasErrorOnly?: boolean,
): "success" | "warning" | "danger" | "neutral" {
  if (hasErrorOnly) return "danger";
  switch (st) {
    case "healthy":
      return "success";
    case "suspect":
    case "recovering":
      return "warning";
    case "degraded":
    case "invalid":
      return "danger";
    default:
      return "neutral";
  }
}

function ObservationLine({ item }: { item: Observation }) {
  return (
    <span className="break-all">
      {item.requested} → {item.actual} · {item.source} · {date(item.at)}
    </span>
  );
}

export function useCodexQuality(
  active: boolean,
  hives: Account[],
  fallbackModels?: ModelOption[],
) {
  const [data, setData] = useState<Snapshot>();
  const [target, setTarget] = useState<string | null>(null);
  const [error, setError] = useState(false);
  const [catalog, setCatalog] = useState<Pick<Snapshot, "models" | "default_model">>();
  const [connected, setConnected] = useState(false);
  const request = useRef<AbortController | null>(null);
  const reload = useCallback(async () => {
    request.current?.abort();
    const controller = new AbortController();
    request.current = controller;
    try {
      const res = await fetch(endpoint + "?progress=1", {
        cache: "no-store",
        signal: controller.signal,
      });
      if (!res.ok) throw Error();
      const value = (await res.json()) as Snapshot;
      if (!controller.signal.aborted) {
        setData(value);
        setError(false);
      }
    } catch {
      if (!controller.signal.aborted) setError(true);
    }
  }, []);
  const busy = !!data && Object.keys(data.jobs).length > 0;
  const visible = active && target !== null;

  // Keep the list badges current when the dialog is closed. On disconnect
  // query again only after the previous request has completed.
  useEffect(() => {
    if (!active) {
      setTarget(null);
      setData(undefined);
      setCatalog(undefined);
      return;
    }
    if (visible && connected) return;
    let stopped = false;
    let timer: number | undefined;
    const poll = async () => {
      await reload();
      if (!stopped) timer = window.setTimeout(poll, busy ? 2500 : 15000);
    };
    void poll();
    return () => {
      stopped = true;
      window.clearTimeout(timer);
      request.current?.abort();
    };
  }, [active, busy, visible, connected, reload]);

  useEffect(() => {
    if (!visible || typeof EventSource === "undefined") return;
    const events = new EventSource(endpoint + "/events");
    events.onmessage = (event) => {
      const value = JSON.parse(event.data) as Snapshot;
      request.current?.abort();
      setData(value);
      setConnected(true);
      setError(false);
    };
    events.onerror = () => setConnected(false);
    return () => {
      events.close();
      setConnected(false);
    };
  }, [visible]);

  useEffect(() => {
    if (!visible) return;
    const controller = new AbortController();
    let timer: number | undefined;
    const refresh = async () => {
      try {
        const res = await fetch(endpoint + "/models", {
          cache: "no-store",
          signal: controller.signal,
        });
        if (res.ok) {
          const next = await res.json();
          if (!controller.signal.aborted) setCatalog(next);
        }
      } catch {
        // Retain the last usable catalog during a Worker outage.
      }
      if (!controller.signal.aborted) timer = window.setTimeout(refresh, 60000);
    };
    void refresh();
    return () => {
      controller.abort();
      window.clearTimeout(timer);
    };
  }, [visible]);

  const accounts = hives.filter((h) => h.provider === "codex");

  return {
    button: accounts.length > 0 && (
      <Button variant="outline" size="sm" onClick={() => setTarget("")}>
        <Activity className="size-3.5" />
        Codex 质量{busy ? " · 检测中" : ""}
      </Button>
    ),
    badge(id: string) {
      const s = data?.accounts[id],
        j = data?.jobs[id];
      const tint =
        held(s) || failedOnly(s)
          ? "text-red-700"
          : s?.status === "suspect"
            ? "text-amber-700"
            : s?.status === "healthy"
              ? "text-emerald-700"
              : "text-[var(--muted-foreground)]";
      return (
        <button
          type="button"
          className={`mt-1 block text-left text-[11px] hover:underline ${tint}`}
          onClick={() => setTarget(id)}
        >
          {error
            ? "质量数据不可用"
            : j
              ? j.total
                ? `检测中 ${j.done}/${j.total}`
                : "排队中"
              : `质量 · ${statusLabel(s)}${s?.score != null ? " · " + points(s.score) : ""}`}
          {!!s?.mismatches && (
            <span className="ml-1 text-amber-700">模型偏差 {s.mismatches}</span>
          )}
          {held(s) && data?.settings.auto_pause && " · 已停调"}
          {s?.checked && (
            <span className="ml-2 text-[var(--muted-foreground)]">
              {date(s.checked)}
            </span>
          )}
        </button>
      );
    },
    dialog: (
      <Dialog
        open={target !== null}
        onOpenChange={(v) => !v && setTarget(null)}
      >
        <DialogContent className="max-w-5xl gap-4">
          <DialogHeader>
            <DialogTitle className="flex items-center gap-2">
              <Activity className="h-4 w-4 text-[var(--accent)]" />
              Codex 账号质量检测
            </DialogTitle>
            <DialogDescription>
              手动检测会消耗账号额度。检测结果影响该账号的全部模型。
            </DialogDescription>
          </DialogHeader>
          {error && !data ? (
            <div className="flex items-center justify-between rounded-lg border border-[var(--border)] bg-[var(--muted)]/40 p-4">
              <span className="text-sm text-[var(--muted-foreground)]">
                读取质量数据失败
              </span>
              <Button size="sm" variant="outline" onClick={reload}>
                重试
              </Button>
            </div>
          ) : data && target !== null ? (
            <Panel
              key={target}
              initial={target}
              data={{ ...data, ...catalog }}
              accounts={accounts}
              fallbackModels={fallbackModels}
              reload={reload}
            />
          ) : (
            <p className="py-6 text-center text-sm text-[var(--muted-foreground)]">
              正在读取质量数据…
            </p>
          )}
        </DialogContent>
      </Dialog>
    ),
  };
}

function Panel({
  initial,
  accounts,
  data,
  fallbackModels,
  reload,
}: {
  initial: string;
  accounts: Account[];
  data: Snapshot;
  fallbackModels?: ModelOption[];
  reload: () => Promise<void>;
}) {
  const [selected, setSelected] = useState<string[]>(initial ? [initial] : []);
  const [focus, setFocus] = useState(initial || accounts[0]?.id || "");
  const [manualModel, setModel] = useState<string>();
  const [manualEffort, setEffort] = useState<string>();
  const latestModel = data.default_model || data.settings.model;
  const scheduledModel = data.custom_settings === false ? latestModel : data.settings.model;
  const model = manualModel ?? scheduledModel;
  const effort = manualEffort ?? data.settings.effort;
  const models = useMemo(() => {
    const list = [...(data.models?.length ? data.models : fallbackModels ?? [])];
    // A transient discovery failure must not change the current selection.
    for (const id of [scheduledModel, model]) {
      if (!list.some((m) => m.id === id)) list.push({ id, name: id });
    }
    return list;
  }, [data.models, fallbackModels, scheduledModel, model]);
  const levels = models.find((m) => m.id === model)?.efforts;
  const supports = (level: string) => !levels?.length || levels.includes(level);
  const [mode, setMode] = useState("quick");
  const [saving, setSaving] = useState(false);
  const [history, setHistory] = useState<{ id: string; runs: Run[] }>();
  const [chosen, setChosen] = useState<number>();
  const [historyError, setHistoryError] = useState(false);
  const [openSamples, setOpenSamples] = useState<Record<string, boolean>>({});
  const [confirmState, setConfirmState] = useState<ConfirmState | null>(null);

  const state = data.accounts[focus];
  const confirmation = state?.confirmation;
  const job = data.jobs[focus];
  const runs = history?.id === focus ? history.runs : [];
  const current = runs.find((r) => r.id === chosen) ?? runs[0];
  const ids = accounts.filter((a) => selected.includes(a.id)).map((a) => a.id);
  const group = accounts.find((a) => a.id === focus)?.group_id ?? "";

  useEffect(() => {
    let live = true;
    if (!focus) return;
    setHistoryError(false);
    fetch(endpoint + "?account_id=" + encodeURIComponent(focus), {
      cache: "no-store",
    })
      .then((res) => {
        if (!res.ok) throw Error();
        return res.json();
      })
      .then((result) => {
        if (live) setHistory({ id: focus, runs: result.runs ?? [] });
      })
      .catch(() => {
        if (live) setHistoryError(true);
      });
    return () => {
      live = false;
    };
  }, [focus, !!job, state?.latest]);

  const action = useCallback(
    async (name: string, body: object = {}) => {
      setSaving(true);
      try {
        const resp = await fetch(endpoint, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ action: name, account_id: focus, ...body }),
        });
        const result = await resp.json();
        if (!resp.ok) throw Error(result.error);
        if (name === "run") {
          setChosen(undefined);
          toast.success(
            `已安排 ${result.queued.length} 个账号${result.skipped.length ? "，跳过 " + result.skipped.join("、") + "（不可用、模型未授权或已有任务）" : ""}`,
          );
        } else {
          toast.success(
            (
              {
                baseline: "已更新该组同配置基线",
                clear: "已清除质量状态，保留检测历史",
                cancel: "已取消检测任务",
                settings: "自动巡检设置已更新",
              } as Record<string, string>
            )[name],
          );
        }
        await reload();
      } catch (err) {
        toast.error(err instanceof Error ? err.message : "操作失败");
      } finally {
        setSaving(false);
      }
    },
    [focus, reload],
  );

  const saveToggle = (patch: Partial<Settings>) =>
    action("settings", { settings: patch });

  const baseline = data.baselines.find(
    (b) =>
      b.group_id === group &&
      b.mode === mode &&
      b.model === model &&
      b.effort === effort,
  );

  const allChecked: boolean | "indeterminate" =
    ids.length === 0
      ? false
      : ids.length === accounts.length
        ? true
        : "indeterminate";

  return (
    <div className="space-y-4 text-[13px]">
      {/* Primary minimal controls */}
      <div className="flex flex-wrap items-center gap-2.5">
        <div className="w-60">
          <Select value={model} onValueChange={setModel}>
            <SelectTrigger aria-label="检测模型">
              <SelectValue placeholder="选择检测模型" />
            </SelectTrigger>
            <SelectContent>
              {models.map((m) => (
                <SelectItem key={m.id} value={m.id}>
                  <span className="inline-flex items-center gap-1.5">
                    <span>{m.name}</span>
                    {m.id === latestModel && (
                      <span className="rounded bg-[var(--accent-soft)] px-1 py-0.5 text-[10px] font-medium text-[var(--accent-foreground)]">
                        最新
                      </span>
                    )}
                  </span>
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        </div>

        <div className="w-36">
          <Select value={effort} onValueChange={setEffort}>
            <SelectTrigger aria-label="推理强度">
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              {["low", "medium", "high", "xhigh"].map((level) => (
                <SelectItem key={level} value={level} disabled={!supports(level)}>
                  推理 · {level}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        </div>
        <div className="w-40">
          <Select value={mode} onValueChange={setMode}>
            <SelectTrigger aria-label="检测模式">
              <SelectValue placeholder="检测模式" />
            </SelectTrigger>
            <SelectContent>
              {Object.entries(modes).map(([k, v]) => (
                <SelectItem key={k} value={k}>
                  {v}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        </div>

        <Button
          className="ml-auto"
          size="sm"
          disabled={saving || !ids.length || !supports(effort)}
          onClick={() =>
            void action("run", {
              accounts: ids,
              mode,
              model,
              effort,
            })
          }
        >
          <Play className="h-3.5 w-3.5" />
          开始检测 ({ids.length})
        </Button>
      </div>

      {!supports(effort) && (
        <p className="text-xs text-amber-700">当前模型不支持 {effort}，请选择其他推理强度。</p>
      )}
      <div className="flex flex-wrap items-center justify-between gap-x-5 gap-y-2 rounded-lg border border-[var(--border)] bg-[var(--muted)]/35 px-3.5 py-2.5">
        <div className="flex flex-wrap items-center gap-5">
          <label className="flex cursor-pointer items-center gap-2 select-none">
            <Switch
              checked={data.settings.auto}
              disabled={saving}
              onCheckedChange={(checked) => void saveToggle({ auto: checked })}
              aria-label="自动巡检"
            />
            <span className="font-medium text-[var(--foreground)]">
              自动巡检
            </span>
          </label>

          <label className="flex cursor-pointer items-center gap-2 select-none">
            <Switch
              checked={data.settings.auto_pause}
              disabled={saving}
              onCheckedChange={(checked) =>
                void saveToggle({ auto_pause: checked })
              }
              aria-label="降智自动停调"
            />
            <span className="font-medium text-[var(--foreground)]">
              降智自动停调
            </span>
          </label>
        </div>

        <div className="flex flex-wrap items-center gap-2 text-xs text-[var(--muted-foreground)]">
          <span>巡检使用 {scheduledModel} · {data.settings.effort}</span>
          {(data.custom_settings === false || scheduledModel !== model || data.settings.effort !== effort) && (
            <Button
              size="sm"
              variant="ghost"
              className="h-6 px-2 text-xs text-[var(--accent)]"
              disabled={saving || !supports(effort)}
              onClick={() => void saveToggle({ model, effort })}
            >
              <Sparkles className="h-3 w-3" />
              巡检切换至 {model} · {effort}
            </Button>
          )}
          <span className="tabular-nums">
            {mode === "fingerprint"
              ? "指纹仅供参考"
              : baseline
                ? `组基线 ${points(baseline.score)} 分`
                : "暂无同配置基线"}
          </span>
          <span>·</span>
          <span className="tabular-nums">今日巡检剩余 {data.remaining} 次</span>
        </div>
      </div>

      <details className="rounded-lg border border-[var(--border)] px-3.5 py-2">
        <summary className="cursor-pointer font-medium">巡检间隔与每日限额</summary>
        <form
          className="mt-3 grid items-end gap-3 sm:grid-cols-[1fr_1fr_1fr_auto]"
          key={[data.settings.hours, data.settings.recovery_hours, data.settings.daily].join("/")}
          onSubmit={(event) => {
            event.preventDefault();
            const values = new FormData(event.currentTarget);
            void saveToggle({
              hours: Number(values.get("hours")),
              recovery_hours: Number(values.get("recovery_hours")),
              daily: Number(values.get("daily")),
            });
          }}
        >
          {([
            ["hours", "常规巡检间隔（小时）", 168],
            ["recovery_hours", "复查间隔（小时）", 168],
            ["daily", "全池每日自动检测次数", 1000],
          ] as const).map(([name, label, max]) => (
            <label key={name} className="grid gap-1 text-xs">
              {label}
              <Input name={name} type="number" min={1} max={max} required defaultValue={data.settings[name]} />
            </label>
          ))}
          <Button disabled={saving} type="submit" variant="outline">保存设置</Button>
        </form>
        <p className="mt-2 text-xs text-[var(--muted-foreground)]">
          每天 UTC 零点重置。手动检测不计入自动巡检次数。
        </p>
      </details>

      {/* Main split workspace */}
      <div className="grid gap-4 md:grid-cols-[230px_minmax(0,1fr)]">
        {/* Account selector */}
        <div className="max-h-96 overflow-auto rounded-lg border border-[var(--border)] bg-[var(--card)] md:max-h-[54vh]">
          <div className="sticky top-0 z-10 flex items-center gap-2.5 border-b border-[var(--border)] bg-[var(--muted)]/85 px-3 py-2.5 backdrop-blur-xs">
            <Checkbox
              checked={allChecked}
              aria-label="全选 Codex 账号"
              onCheckedChange={(checked) =>
                setSelected(checked ? accounts.map((a) => a.id) : [])
              }
            />
            <span className="text-xs font-semibold text-[var(--foreground)]">
              Codex 账号 ({accounts.length})
            </span>
          </div>
          <div className="divide-y divide-[var(--border)]/60">
            {accounts.map((a) => {
              const s = data.accounts[a.id];
              const j = data.jobs[a.id];
              const isFocused = focus === a.id;
              return (
                <div
                  key={a.id}
                  className={`flex items-center gap-2.5 px-3 py-2 transition-colors ${
                    isFocused
                      ? "bg-[var(--accent-soft)]"
                      : "hover:bg-[var(--muted)]/50"
                  }`}
                >
                  <Checkbox
                    aria-label={"选择 " + a.id}
                    checked={ids.includes(a.id)}
                    onCheckedChange={(checked) =>
                      setSelected(
                        checked
                          ? [...ids, a.id]
                          : ids.filter((k) => k !== a.id),
                      )
                    }
                  />
                  <button
                    type="button"
                    className="min-w-0 flex-1 text-left"
                    onClick={() => {
                      setFocus(a.id);
                      setChosen(undefined);
                    }}
                  >
                    <div
                      className="truncate font-medium text-[var(--foreground)]"
                      title={accountName(a)}
                    >
                      {accountName(a)}
                    </div>
                    <div className="mt-0.5 flex items-center gap-1.5 text-[11px] text-[var(--muted-foreground)] tabular-nums">
                      <span>
                        {j
                          ? j.total
                            ? `检测中 ${j.done}/${j.total}`
                            : "排队中"
                          : `${statusLabel(s)} · ${points(s?.score)}`}
                      </span>
                      {a.status !== "READY" && (
                        <span className="truncate opacity-75">· {a.status}</span>
                      )}
                    </div>
                  </button>
                </div>
              );
            })}
          </div>
        </div>

        {/* Account detail */}
        <div className="min-w-0 space-y-3">
          <div className="flex flex-wrap items-center gap-2">
            <span className="font-semibold text-[var(--foreground)] break-all">
              {accountName(
                accounts.find((a) => a.id === focus),
                focus,
              )}
            </span>
            <Badge
              variant={statusVariant(state?.status, failedOnly(state))}
              className="text-xs"
            >
              {statusLabel(state)}
            </Badge>
            {held(state) && (
              <span className="text-xs text-[var(--muted-foreground)]">
                {data.settings.auto_pause ? "已暂停新请求" : "停调未开启"} ·
                恢复 {state?.pass ?? 0}/2
              </span>
            )}
            {job ? (
              <Button
                size="sm"
                className="ml-auto"
                variant="outline"
                disabled={saving}
                onClick={() => void action("cancel")}
              >
                <Square className="h-3 w-3" />
                取消 ({job.done}/{job.total})
              </Button>
            ) : (
              state && (
                <Button
                  size="sm"
                  className="ml-auto"
                  variant="outline"
                  disabled={saving}
                  onClick={() =>
                    setConfirmState({
                      title: "清除质量状态",
                      description:
                        "将清除该账号当前的质量状态和模型偏差记录，保留历史检测记录与组基线。",
                      confirmLabel: "确认清除",
                      variant: "destructive",
                      onConfirm: () => action("clear"),
                    })
                  }
                >
                  <RotateCcw className="h-3.5 w-3.5" />
                  清除状态
                </Button>
              )
            )}
          </div>

          {held(state) && confirmation && (
            <p className="text-xs text-[var(--muted-foreground)]">
              恢复复查使用 {confirmation.model} ·{" "}
              {confirmation.effort} · 完整模式
              <Button
                size="sm"
                variant="ghost"
                className="ml-2 h-6 px-2 text-xs"
                onClick={() => {
                  setModel(confirmation.model);
                  setEffort(confirmation.effort);
                  setMode("full");
                  setSelected([focus]);
                }}
              >
                使用该账号复查配置
              </Button>
            </p>
          )}

          {!!state?.observed && (
            <div
              className={`flex items-start gap-2 rounded-lg border px-3 py-2 text-xs ${
                state.mismatches
                  ? "border-amber-200 bg-amber-50/80 text-amber-900"
                  : "border-[var(--border)] bg-[var(--muted)]/40 text-[var(--muted-foreground)]"
              }`}
            >
              {state.mismatches > 0 && (
                <AlertTriangle className="mt-0.5 h-3.5 w-3.5 shrink-0 text-amber-600" />
              )}
              <div className="min-w-0 space-y-0.5">
                <div>
                  上游模型偏差 {state.mismatches}/{state.observed}
                  {state.last && (
                    <>
                      {" · "}
                      <ObservationLine item={state.last} />
                    </>
                  )}
                </div>
                {state.mismatch && (
                  <div>
                    最近偏差 · <ObservationLine item={state.mismatch} />
                    （仅提示）
                  </div>
                )}
              </div>
            </div>
          )}

          {historyError ? (
            <div className="rounded-lg border border-[var(--border)] p-4 text-center text-xs text-[var(--muted-foreground)]">
              历史记录读取失败
            </div>
          ) : !current ? (
            <div className="rounded-lg border border-dashed border-[var(--border)] p-8 text-center text-xs text-[var(--muted-foreground)]">
              {history?.id === focus
                ? "暂无检测记录，勾选账号后点击「开始检测」"
                : "正在读取检测历史…"}
            </div>
          ) : (
            <>
              <Select
                value={String(current.id)}
                onValueChange={(v) => setChosen(Number(v))}
              >
                <SelectTrigger aria-label="检测历史">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  {runs.map((r) => (
                    <SelectItem key={r.id} value={String(r.id)}>
                      {date(r.finished)} · {modes[r.mode] || r.mode} ·{" "}
                      {r.model} · {points(r.score)} 分 ·{" "}
                      {r.source === "auto" ? "自动" : "手动"}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>

              <div className="flex flex-wrap items-center gap-2.5 rounded-lg border border-[var(--border)] bg-[var(--card)] px-3.5 py-2.5">
                <strong className="text-2xl font-semibold tracking-tight tabular-nums">
                  {points(current.score)}
                </strong>
                <Badge
                  variant={statusVariant(
                    current.error ? "invalid" : current.verdict,
                  )}
                  className="text-xs"
                >
                  {current.error || labels[current.verdict] || current.verdict}
                </Badge>
                {current.baseline != null && (
                  <span className="text-xs text-[var(--muted-foreground)] tabular-nums">
                    基线 {points(current.baseline)}
                  </span>
                )}
                <span className="text-xs text-[var(--muted-foreground)] tabular-nums">
                  {current.input_tokens} 入 / {current.output_tokens} 出
                  {runRateText(current.samples) &&
                    ` · ${runRateText(current.samples)}`}
                </span>
                {!!current.score && !current.error && (
                  <Button
                    size="sm"
                    variant="outline"
                    className="ml-auto"
                    disabled={saving}
                    onClick={() =>
                      setConfirmState({
                        title: "设为正常基线",
                        description:
                          "将本次检测成绩设为当前分组同配置的健康基线。请仅对已知正常的账号执行此操作。",
                        confirmLabel: "确认设置",
                        onConfirm: () =>
                          action("baseline", { run_id: current.id }),
                      })
                    }
                  >
                    设为正常基线
                  </Button>
                )}
              </div>

              {current.fingerprint && (
                <div className="rounded-lg border border-[var(--border)] bg-[var(--muted)]/35 px-3 py-2 text-xs text-[var(--foreground)]">
                  指纹接近{" "}
                  <strong>{current.fingerprint.prediction}</strong> ·{" "}
                  {current.fingerprint.family}
                  {current.fingerprint.probability != null &&
                    ` · 库内概率 ${(100 * current.fingerprint.probability).toFixed(1)}%`}
                  （仅供参考）
                </div>
              )}

              <Charts run={current} runs={runs} />

              <Separator />

              <div className="space-y-1.5">
                <div className="text-xs text-[var(--muted-foreground)]">
                  {current.bank} · 共 {current.samples?.length ?? 0} 个样本
                </div>
                <div className="max-h-48 overflow-auto rounded-lg border border-[var(--border)] divide-y divide-[var(--border)]">
                  {current.samples?.map((s) => {
                    const key = `${current.id}:${s.id}:${s.round}`;
                    const expanded = !!openSamples[key];
                    return (
                      <div key={key} className="text-xs">
                        <button
                          type="button"
                          className="flex w-full items-center gap-2 px-2.5 py-2 text-left transition-colors hover:bg-[var(--muted)]/50"
                          onClick={() =>
                            setOpenSamples((prev) => ({
                              ...prev,
                              [key]: !prev[key],
                            }))
                          }
                        >
                          {expanded ? (
                            <ChevronDown className="h-3.5 w-3.5 shrink-0 text-[var(--muted-foreground)]" />
                          ) : (
                            <ChevronRight className="h-3.5 w-3.5 shrink-0 text-[var(--muted-foreground)]" />
                          )}
                          <span className="min-w-0 flex-1 truncate font-mono text-[11px]">
                            #{s.round} · {s.id}
                          </span>
                          <span className="shrink-0 text-[var(--muted-foreground)] tabular-nums">
                            {labels[s.status] || s.status}
                            {s.score != null && ` · ${points(s.score * 100)}`}
                            {rateText(s.output_tokens, s.elapsed_ms) &&
                              ` · ${rateText(s.output_tokens, s.elapsed_ms)}`}
                          </span>
                        </button>
                        {expanded && (
                          <div className="space-y-1.5 bg-[var(--muted)]/25 px-3 py-2 text-[11px] text-[var(--muted-foreground)]">
                            <div className="tabular-nums">
                              {s.turns} 轮 · {s.calls} 次工具 · {s.input_tokens}{" "}
                              入 / {s.output_tokens} 出 ·{" "}
                              {(s.elapsed_ms / 1000).toFixed(1)} 秒
                              {rateText(s.output_tokens, s.elapsed_ms) &&
                                ` · ${rateText(s.output_tokens, s.elapsed_ms)}`}
                            </div>
                            {s.checks && Object.keys(s.checks).length > 0 && (
                              <div className="flex flex-wrap gap-2">
                                {Object.entries(s.checks).map(([k, v]) => (
                                  <span
                                    key={k}
                                    className={`inline-flex items-center gap-0.5 ${
                                      v ? "text-emerald-700" : "text-red-600"
                                    }`}
                                  >
                                    {v ? (
                                      <Check className="h-3 w-3" />
                                    ) : (
                                      <X className="h-3 w-3" />
                                    )}
                                    {k}
                                  </span>
                                ))}
                              </div>
                            )}
                          </div>
                        )}
                      </div>
                    );
                  })}
                </div>
              </div>
            </>
          )}
        </div>
      </div>

      {/* shadcn/ui confirmation dialog */}
      <Dialog
        open={confirmState !== null}
        onOpenChange={(open) => !open && setConfirmState(null)}
      >
        <DialogContent className="max-w-sm">
          <DialogHeader>
            <DialogTitle>{confirmState?.title}</DialogTitle>
            <DialogDescription>{confirmState?.description}</DialogDescription>
          </DialogHeader>
          <DialogFooter>
            <Button
              size="sm"
              variant="outline"
              disabled={saving}
              onClick={() => setConfirmState(null)}
            >
              取消
            </Button>
            <Button
              size="sm"
              variant={confirmState?.variant ?? "default"}
              disabled={saving}
              onClick={async () => {
                const fn = confirmState?.onConfirm;
                setConfirmState(null);
                if (fn) await fn();
              }}
            >
              {confirmState?.confirmLabel ?? "确认"}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </div>
  );
}

function Charts({ run, runs }: { run: Run; runs: Run[] }) {
  if (!run.dimensions) return null;
  const radar = Object.entries(domains).map(([key, label]) => ({
    label,
    value: run.dimensions?.[key],
  }));
  const trend = runs
    .filter((r) => profile(r) === profile(run) && r.score != null)
    .slice(0, 30)
    .reverse()
    .map((r) => ({ time: date(r.finished), score: Number(points(r.score)) }));
  return (
    <div className="grid gap-3 sm:grid-cols-2">
      <div className="min-w-0 rounded-lg border border-[var(--border)] bg-[var(--card)] p-3">
        <div className="mb-1 text-xs font-medium text-[var(--muted-foreground)]">
          能力分布
        </div>
        {radar.every((d) => d.value != null) ? (
          <ResponsiveContainer width="100%" height={165}>
            <RadarChart data={radar} outerRadius="72%">
              <PolarGrid />
              <PolarAngleAxis dataKey="label" tick={{ fontSize: 11 }} />
              <PolarRadiusAxis
                domain={[0, 100]}
                tick={false}
                axisLine={false}
              />
              <Radar
                name="得分"
                dataKey="value"
                stroke="var(--chart-1)"
                fill="var(--chart-1)"
                fillOpacity={0.2}
              />
              <Tooltip />
            </RadarChart>
          </ResponsiveContainer>
        ) : (
          <div className="mt-2 space-y-2.5">
            {radar
              .filter((d) => d.value != null)
              .map((d) => (
                <div
                  className="flex items-center gap-2 text-xs"
                  key={d.label}
                >
                  <span className="w-12 shrink-0 text-[var(--muted-foreground)]">
                    {d.label}
                  </span>
                  <div className="h-2 min-w-0 flex-1 overflow-hidden rounded-full bg-[var(--muted)]">
                    <div
                      className="h-full rounded-full bg-[var(--accent)] transition-all"
                      style={{
                        width: `${Math.max(0, Math.min(100, d.value ?? 0))}%`,
                      }}
                    />
                  </div>
                  <span className="w-9 text-right tabular-nums">
                    {points(d.value)}
                  </span>
                </div>
              ))}
          </div>
        )}
      </div>
      <div className="min-w-0 rounded-lg border border-[var(--border)] bg-[var(--card)] p-3">
        <div className="mb-1 text-xs font-medium text-[var(--muted-foreground)]">
          同配置得分趋势
        </div>
        <ResponsiveContainer width="100%" height={165}>
          <LineChart
            data={trend}
            margin={{ top: 14, right: 15, left: 0, bottom: 0 }}
          >
            <CartesianGrid vertical={false} strokeDasharray="3 4" />
            <XAxis dataKey="time" tick={{ fontSize: 10 }} minTickGap={20} />
            <YAxis width={32} domain={[0, 100]} tick={{ fontSize: 11 }} />
            <Tooltip />
            <Line
              dataKey="score"
              name="得分"
              strokeWidth={2}
              stroke="var(--chart-2)"
              dot={{ r: 3 }}
              isAnimationActive={false}
            />
          </LineChart>
        </ResponsiveContainer>
      </div>
    </div>
  );
}
