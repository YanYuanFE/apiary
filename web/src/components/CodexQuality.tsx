import { useCallback, useEffect, useMemo, useState } from "react";
import { Activity, AlertTriangle, Play, RotateCcw, Square } from "lucide-react";
import { toast } from "sonner";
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

type Check = {
  id: string;
  domain: string;
  passed: boolean;
  status: string;
  http_status?: number;
  top_p?: number;
  temperature?: number;
  service_tier?: string;
  reply?: string;
  error?: string;
  elapsed_ms: number;
  input_tokens: number;
  output_tokens: number;
};

type RunResult = {
  model: string;
  effort: string;
  verdict?: "ok" | "degraded" | "error";
  summary?: string;
  top_p_status?: "ok" | "degraded" | "error";
  audio_status?: "ok" | "degraded" | "error";
  text_top_p?: number;
  audio_top_p?: number;
  passed: number;
  total: number;
  score?: number;
  elapsed_ms: number;
  input_tokens: number;
  output_tokens: number;
  finished: string;
  error?: string;
  checks?: Check[];
};

type Summary = {
  last_run?: RunResult;
};

type Job = {
  account_id: string;
  model: string;
  effort: string;
  done: number;
  total: number;
};

type Snapshot = {
  accounts: Record<string, Summary>;
  jobs: Record<string, Job>;
  models?: ModelOption[];
};

const domainLabels: Record<string, string> = {
  text: "文本",
  audio: "音频",
  reasoning: "推理",
  code: "代码",
  instruction: "指令",
};

const errorLabels: Record<string, string> = {
  not_ready: "账号未就绪",
  busy: "并发已满",
  timeout: "超时",
  worker_start: "Worker 启动失败",
  worker_unreachable: "Worker 不可达",
  empty_response: "空响应",
  invalid_response: "响应异常",
  stream_error: "流响应异常",
  missing_top_p: "缺少 top_p",
  degraded: "疑似降智",
  account_changed: "账号状态变更",
};

const effortOptions = ["low", "medium", "high", "xhigh"] as const;

const fmtTime = (iso?: string) => {
  if (!iso) return "—";
  const d = new Date(iso);
  return Number.isNaN(d.getTime())
    ? "—"
    : d.toLocaleString("zh-CN", {
        month: "2-digit",
        day: "2-digit",
        hour: "2-digit",
        minute: "2-digit",
      });
};

const fmtSec = (ms?: number) =>
  ms && ms > 0 ? `${(ms / 1000).toFixed(1)}s` : "—";

const fmtErr = (code?: string) => {
  if (!code) return "";
  if (errorLabels[code]) return errorLabels[code];
  if (code.startsWith("http_")) return `HTTP ${code.slice(5)}`;
  return code;
};

const fmtTopP = (v?: number) => (v == null ? "N/A" : String(v));

const formatCheckSummary = (c: Check) => {
  const name = domainLabels[c.domain] || c.domain;
  if (c.domain === "text") {
    if (c.passed) {
      return `${name}: top_p=${fmtTopP(c.top_p)} ✓`;
    }
    if (c.status === "degraded") {
      return `${name}: top_p=${fmtTopP(c.top_p)} (偏离)`;
    }
    return `${name}: ${fmtErr(c.status)}`;
  }
  if (c.domain === "audio") {
    if (c.passed) {
      return `${name}: 支持${c.top_p != null ? ` (top_p=${fmtTopP(c.top_p)})` : ""} ✓`;
    }
    if (c.status === "degraded") {
      if (c.http_status && c.http_status !== 200) {
        return `${name}: 被拒 (HTTP ${c.http_status})`;
      }
      if (c.top_p != null && Math.abs(c.top_p - 1.0) >= 1e-9) {
        return `${name}: top_p=${fmtTopP(c.top_p)} (偏离)`;
      }
      return `${name}: 被拒或失效`;
    }
    return `${name}: ${fmtErr(c.status)}`;
  }
  return `${name}: ${c.passed ? "✓" : fmtErr(c.status)}`;
};

const accountName = (a?: Account, fallback = "") =>
  a?.email?.trim() || a?.label?.trim() || a?.id || fallback;

async function postQuality(body: Record<string, unknown>) {
  const res = await fetch("/api/v1/codex/quality", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  const payload = await res.json().catch(() => ({}));
  if (!res.ok) {
    throw new Error(payload?.error || `请求失败 (${res.status})`);
  }
  return payload;
}

export function useCodexQuality(
  active: boolean,
  hives: Account[],
  fallbackModels?: ModelOption[],
) {
  const [data, setData] = useState<Snapshot>();
  const [openTarget, setOpenTarget] = useState<string | null>(null);

  const accounts = useMemo(
    () => hives.filter((h) => h.provider === "codex"),
    [hives],
  );
  const models = useMemo(() => {
    if (data?.models?.length) return data.models;
    if (fallbackModels?.length) return fallbackModels;
    return [];
  }, [data?.models, fallbackModels]);

  const loadSnapshot = useCallback(async () => {
    try {
      const res = await fetch("/api/v1/codex/quality", { cache: "no-store" });
      if (!res.ok) return;
      const snap: Snapshot = await res.json();
      setData(snap);
    } catch {
      // Ignore transient poll errors; SSE or next refresh will recover.
    }
  }, []);

  const visible = active && accounts.length > 0;
  useEffect(() => {
    if (!visible) return;
    void loadSnapshot();
    const es = new EventSource("/api/v1/codex/quality/events");
    es.onmessage = (ev) => {
      try {
        const next = JSON.parse(ev.data) as Snapshot;
        setData((prev) => ({
          ...next,
          models: next.models?.length ? next.models : prev?.models,
        }));
      } catch {
        // Ignore malformed event payload.
      }
    };
    return () => es.close();
  }, [visible, loadSnapshot]);

  const busyCount = Object.keys(data?.jobs || {}).length;

  return {
    button: accounts.length > 0 && (
      <Button variant="outline" size="sm" onClick={() => setOpenTarget("")}>
        <Activity className="size-3.5" />
        Codex 质量{busyCount > 0 ? ` · 检测中(${busyCount})` : ""}
      </Button>
    ),
    badge: (id: string) => {
      const sum = data?.accounts?.[id];
      const job = data?.jobs?.[id];
      const run = sum?.last_run;
      let label = "质量 · 未测";
      let variant: "success" | "warning" | "danger" | "neutral" = "neutral";
      let showAlert = false;
      if (job) {
        label = `检测中 ${job.done}/${job.total || 2}`;
        variant = "warning";
      } else if (run?.verdict === "ok") {
        label = `正常 · top_p=${fmtTopP(run.text_top_p ?? run.audio_top_p ?? 1)}`;
        variant = "success";
      } else if (run?.verdict === "degraded") {
        label = "疑似降智";
        variant = "warning";
        showAlert = true;
      } else if (run?.verdict === "error" || run?.error) {
        label = `检测失败 · ${fmtErr(run.error || "invalid_response")}`;
        variant = "danger";
      } else if (run?.score != null) {
        label = `质量 ${run.passed}/${run.total} (${Math.round(run.score)})`;
        variant = run.passed === run.total ? "success" : "warning";
      }
      return (
        <button
          type="button"
          className="inline-flex items-center gap-1 rounded focus:outline-none"
          onClick={(e) => {
            e.stopPropagation();
            setOpenTarget(id);
          }}
          title="查看或运行 Codex 降智探针（top_p + 音频输入）"
        >
          <Badge variant={variant} className="cursor-pointer font-normal">
            {showAlert && <AlertTriangle className="mr-1 size-3" />}
            {label}
          </Badge>
        </button>
      );
    },
    dialog: (
      <QualityDialog
        open={openTarget !== null}
        initialFocus={openTarget || ""}
        onClose={() => setOpenTarget(null)}
        accounts={accounts}
        models={models}
        snapshot={data}
        onRefresh={loadSnapshot}
      />
    ),
  };
}

function QualityDialog({
  open,
  initialFocus,
  onClose,
  accounts,
  models,
  snapshot,
  onRefresh,
}: {
  open: boolean;
  initialFocus: string;
  onClose: () => void;
  accounts: Account[];
  models: ModelOption[];
  snapshot?: Snapshot;
  onRefresh: () => Promise<void>;
}) {
  const [selected, setSelected] = useState<string[]>([]);
  const [model, setModel] = useState("");
  const [effort, setEffort] = useState("low");
  const [submitting, setSubmitting] = useState(false);

  // Only initialize selection when the dialog opens (or target changes), so
  // background hive refreshes never clobber the user's manual checkboxes.
  useEffect(() => {
    if (!open) return;
    if (initialFocus) {
      setSelected([initialFocus]);
    } else {
      setSelected(
        accounts.filter((a) => a.status === "READY").map((a) => a.id),
      );
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [open, initialFocus]);

  useEffect(() => {
    if (!models.length) return;
    if (!model || !models.some((m) => m.id === model)) {
      setModel(models[0].id);
    }
  }, [models, model]);

  const activeEfforts = useMemo(() => {
    const cur = models.find((m) => m.id === model);
    const list = cur?.efforts?.filter((e) =>
      (effortOptions as readonly string[]).includes(e),
    );
    return list && list.length > 0 ? list : [...effortOptions];
  }, [models, model]);

  useEffect(() => {
    if (!activeEfforts.includes(effort)) {
      setEffort(activeEfforts.includes("low") ? "low" : activeEfforts[0]);
    }
  }, [activeEfforts, effort]);

  const toggle = (id: string, checked: boolean) => {
    setSelected((prev) =>
      checked
        ? Array.from(new Set([...prev, id]))
        : prev.filter((x) => x !== id),
    );
  };

  const runFor = async (ids: string[]) => {
    if (!ids.length || !model) return;
    setSubmitting(true);
    try {
      const res = await postQuality({
        action: "run",
        accounts: ids,
        model,
        effort,
      });
      const queued = Array.isArray(res?.queued) ? res.queued.length : 0;
      const skipped = Array.isArray(res?.skipped) ? res.skipped.length : 0;
      toast.success(
        `已发起 ${queued} 个探针检测${skipped > 0 ? `（跳过 ${skipped} 个未就绪/进行中）` : ""}`,
      );
      await onRefresh();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "发起检测失败");
    } finally {
      setSubmitting(false);
    }
  };

  const cancelAccount = async (id: string) => {
    try {
      await postQuality({ action: "cancel", account_id: id });
      await onRefresh();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "取消失败");
    }
  };

  const clearAccount = async (id: string) => {
    try {
      await postQuality({ action: "clear", account_id: id });
      toast.success("已清空该账号的质量记录");
      await onRefresh();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "清空失败");
    }
  };

  const allReadyIds = accounts
    .filter((a) => a.status === "READY")
    .map((a) => a.id);
  const allSelected =
    allReadyIds.length > 0 && allReadyIds.every((id) => selected.includes(id));

  return (
    <Dialog open={open} onOpenChange={(v) => !v && onClose()}>
      <DialogContent className="max-h-[85vh] max-w-3xl overflow-y-auto">
        <DialogHeader>
          <DialogTitle>Codex 降智检测</DialogTitle>
          <DialogDescription>
            发送 2 项轻量探针（文本 top_p + 0.5s WAV 音频 Base64
            输入），检测疑似降智信号；手动触发，不跑后台巡检也不自动停调。
          </DialogDescription>
        </DialogHeader>

        <div className="flex flex-wrap items-center gap-2 rounded-lg border border-[var(--border)] bg-[var(--muted)]/40 p-3">
          <Select
            value={model}
            onValueChange={setModel}
            disabled={models.length === 0}
          >
            <SelectTrigger className="h-8 w-60 bg-[var(--card)] text-xs">
              <SelectValue
                placeholder={
                  models.length === 0 ? "暂无可用 Codex 模型" : "选择模型"
                }
              />
            </SelectTrigger>
            <SelectContent>
              {models.map((m) => (
                <SelectItem key={m.id} value={m.id} className="text-xs">
                  {m.id}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>

          <Select value={effort} onValueChange={setEffort}>
            <SelectTrigger className="h-8 w-32 bg-[var(--card)] text-xs">
              <SelectValue placeholder="推理强度" />
            </SelectTrigger>
            <SelectContent>
              {activeEfforts.map((e) => (
                <SelectItem key={e} value={e} className="text-xs">
                  effort: {e}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>

          <Button
            size="sm"
            variant="outline"
            onClick={() => setSelected(allSelected ? [] : allReadyIds)}
            disabled={allReadyIds.length === 0}
          >
            {allSelected ? "取消全选" : `全选就绪 (${allReadyIds.length})`}
          </Button>

          <Button
            size="sm"
            className="ml-auto"
            disabled={submitting || selected.length === 0 || !model}
            onClick={() => void runFor(selected)}
          >
            <Play className="size-3.5" />
            检测选中 ({selected.length})
          </Button>
        </div>

        <div className="space-y-2">
          {accounts.map((acc) => {
            const sum = snapshot?.accounts?.[acc.id];
            const job = snapshot?.jobs?.[acc.id];
            const run = sum?.last_run;
            const ready = acc.status === "READY";
            const checked = selected.includes(acc.id);
            return (
              <div
                key={acc.id}
                className="rounded-lg border border-[var(--border)] bg-[var(--card)] p-3 text-xs"
              >
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <div className="flex min-w-0 items-center gap-2">
                    <Checkbox
                      checked={checked}
                      disabled={!ready}
                      onCheckedChange={(v) => toggle(acc.id, v === true)}
                    />
                    <div className="min-w-0">
                      <div className="truncate font-medium">
                        {accountName(acc)}
                      </div>
                      <div className="text-[11px] text-[var(--muted-foreground)]">
                        {acc.id} · {acc.status}
                      </div>
                    </div>
                  </div>

                  <div className="flex items-center gap-1.5">
                    {job ? (
                      <>
                        <Badge variant="warning">
                          检测中 {job.done}/{job.total || 2} ({job.model})
                        </Badge>
                        <Button
                          size="sm"
                          variant="ghost"
                          className="h-7 px-2"
                          onClick={() => void cancelAccount(acc.id)}
                        >
                          <Square className="size-3" />
                          取消
                        </Button>
                      </>
                    ) : (
                      <>
                        <Button
                          size="sm"
                          variant="outline"
                          className="h-7 px-2 text-xs"
                          disabled={!ready || submitting || !model}
                          onClick={() => void runFor([acc.id])}
                        >
                          <Play className="size-3" />
                          检测
                        </Button>
                        {run && (
                          <Button
                            size="sm"
                            variant="ghost"
                            className="h-7 px-2 text-xs text-[var(--muted-foreground)]"
                            onClick={() => void clearAccount(acc.id)}
                            title="清空质量检测结果"
                          >
                            <RotateCcw className="size-3" />
                          </Button>
                        )}
                      </>
                    )}
                  </div>
                </div>

                {run && (
                  <div className="mt-2 space-y-1.5 border-t border-[var(--border)]/60 pt-2 text-[11px]">
                    <div className="flex flex-wrap items-center gap-2">
                      {run.verdict === "ok" ? (
                        <Badge variant="success">正常</Badge>
                      ) : run.verdict === "degraded" ? (
                        <Badge variant="warning">疑似降智</Badge>
                      ) : run.verdict === "error" || run.error ? (
                        <Badge variant="danger">
                          失败：{fmtErr(run.error || "invalid_response")}
                        </Badge>
                      ) : (
                        <Badge
                          variant={
                            run.passed === run.total ? "success" : "warning"
                          }
                        >
                          {run.passed}/{run.total} 通过 ({run.score ?? 0} 分)
                        </Badge>
                      )}
                      {run.summary && (
                        <span className="font-medium text-[var(--foreground)]">
                          {run.summary}
                        </span>
                      )}
                      <span className="text-[var(--muted-foreground)]">
                        {run.model} ({run.effort}) · {fmtSec(run.elapsed_ms)} ·{" "}
                        {run.input_tokens + run.output_tokens} tok ·{" "}
                        {fmtTime(run.finished)}
                      </span>
                    </div>

                    {run.checks && run.checks.length > 0 && (
                      <div className="flex flex-wrap gap-1.5">
                        {run.checks.map((c) => (
                          <span
                            key={c.id}
                            title={c.error || c.reply || undefined}
                            className={`rounded px-1.5 py-0.5 ${
                              c.passed
                                ? "bg-emerald-500/10 text-emerald-700 dark:text-emerald-400"
                                : c.status === "degraded"
                                  ? "bg-amber-500/10 text-amber-700 dark:text-amber-400"
                                  : "bg-red-500/10 text-red-600 dark:text-red-400"
                            }`}
                          >
                            {formatCheckSummary(c)} ({fmtSec(c.elapsed_ms)})
                            {c.reply ? ` · 「${c.reply}」` : ""}
                            {!c.passed && c.error ? ` · ${c.error}` : ""}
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

        <DialogFooter>
          <Button variant="outline" size="sm" onClick={onClose}>
            关闭
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
