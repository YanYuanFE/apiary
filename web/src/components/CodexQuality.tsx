import { useCallback, useEffect, useRef, useState } from "react";
import { Activity } from "lucide-react";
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
import { Button } from "./ui/button";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogHeader,
  DialogTitle,
} from "./ui/dialog";
import { Input } from "./ui/input";

type Account = {
  id: string;
  label: string;
  provider: string;
  status: string;
  group_id?: string;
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
  settings: Settings;
  accounts: Record<string, Summary>;
  jobs: Record<string, Job>;
  remaining: number;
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

const endpoint = "/api/v1/codex/quality";
const modes: Record<string, string> = {
  quick: "快检 · 4 题",
  full: "完整 · 12 题",
  deep: "深测 · 36 题",
  fingerprint: "Dubias · 3 次",
};
const labels: Record<string, string> = {
  unknown: "未检测",
  healthy: "正常",
  suspect: "疑似降智",
  degraded: "已降智",
  recovering: "恢复观察",
  uncalibrated: "待校准",
  no_control: "缺少健康对照",
  different_profile: "与暂停时设置不同",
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
const muted = "text-[var(--muted-foreground)]";
const field =
  "rounded-md border border-[var(--input)] bg-white px-2 py-1.5 text-[13px]";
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
function status(s?: Summary) {
  if (s?.status === "unknown" && s.score != null) return "待校准";
  return labels[s?.status || "unknown"];
}
function ObservationLine({ item }: { item: Observation }) {
  return (
    <span className="break-all">
      {item.requested} → {item.actual} · {item.source} · {date(item.at)}
    </span>
  );
}

export function useCodexQuality(active: boolean, hives: Account[]) {
  const [data, setData] = useState<Snapshot>();
  const [target, setTarget] = useState<string | null>(null);
  const [error, setError] = useState(false);
  const seq = useRef(0);
  const reload = useCallback(async () => {
    const n = ++seq.current;
    try {
      const res = await fetch(endpoint, { cache: "no-store" });
      if (!res.ok) throw Error();
      const value = await res.json();
      if (n === seq.current) {
        setData(value);
        setError(false);
      }
    } catch {
      if (n === seq.current) setError(true);
    }
  }, []);
  const busy = !!data && Object.keys(data.jobs).length > 0;
  useEffect(() => {
    if (!active) {
      setTarget(null);
      setData(undefined);
      return;
    }
    void reload();
    const timer = setInterval(reload, busy ? 2500 : 15000);
    return () => {
      seq.current++;
      clearInterval(timer);
    };
  }, [active, busy, reload]);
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
      const tint = held(s)
        ? "text-red-700"
        : s?.status === "suspect"
          ? "text-amber-700"
          : s?.status === "healthy"
            ? "text-teal-700"
            : muted;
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
              : `质量 · ${status(s)}${s?.score != null ? " · " + points(s.score) : ""}`}
          {!!s?.mismatches && (
            <span className="ml-1 text-amber-700">模型偏差 {s.mismatches}</span>
          )}
          {held(s) && data?.settings.auto_pause && " · 已停调"}
          {s?.checked && (
            <span className={`ml-2 ${muted}`}>{date(s.checked)}</span>
          )}
        </button>
      );
    },
    dialog: (
      <Dialog
        open={target !== null}
        onOpenChange={(v) => !v && setTarget(null)}
      >
        <DialogContent className="max-w-5xl gap-3">
          <DialogHeader>
            <DialogTitle>Codex 账号质量</DialogTitle>
            <DialogDescription>
              检测消耗所选账号的订阅额度。质量状态覆盖账号下的全部模型，独立于授权与配额。
            </DialogDescription>
          </DialogHeader>
          {error ? (
            <Button onClick={reload}>读取失败，重试</Button>
          ) : data && target !== null ? (
            <Panel
              key={target}
              initial={target}
              data={data}
              accounts={accounts}
              reload={reload}
            />
          ) : (
            <p>正在读取…</p>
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
  reload,
}: {
  initial: string;
  accounts: Account[];
  data: Snapshot;
  reload: () => Promise<void>;
}) {
  const [selected, setSelected] = useState(initial ? [initial] : []),
    [focus, setFocus] = useState(initial || accounts[0]?.id || "");
  const [mode, setMode] = useState("quick"),
    [cfg, setCfg] = useState(data.settings),
    [saving, setSaving] = useState(false);
  const [history, setHistory] = useState<{ id: string; runs: Run[] }>(),
    [chosen, setChosen] = useState<number>();
  const [historyError, setHistoryError] = useState(false);
  const state = data.accounts[focus],
    job = data.jobs[focus];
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
        if (live) setHistory({ id: focus, runs: result.runs });
      })
      .catch(() => {
        if (live) setHistoryError(true);
      });
    return () => {
      live = false;
    };
  }, [focus, !!job, state?.latest]);
  async function action(name: string, body: object = {}) {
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
      } else
        toast.success(
          (
            {
              baseline: "已更新该组同配置基线",
              clear: "已清除质量状态，保留检测历史",
              cancel: "已取消",
              settings: "巡检设置已保存",
            } as Record<string, string>
          )[name],
        );
      await reload();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "操作失败");
    } finally {
      setSaving(false);
    }
  }
  const baseline = data.baselines.find(
    (b) =>
      b.group_id === group &&
      b.mode === mode &&
      b.model === cfg.model &&
      b.effort === cfg.effort,
  );
  return (
    <div className="space-y-4 text-[13px]">
      <div className="flex flex-wrap items-center gap-2">
        <Input
          className="w-40"
          aria-label="检测模型"
          value={cfg.model}
          onChange={(e) => setCfg({ ...cfg, model: e.target.value })}
        />
        <select
          className={field}
          aria-label="推理强度"
          value={cfg.effort}
          onChange={(e) => setCfg({ ...cfg, effort: e.target.value })}
        >
          {["low", "medium", "high", "xhigh"].map((k) => (
            <option key={k}>{k}</option>
          ))}
        </select>
        <select
          className={field}
          aria-label="检测模式"
          value={mode}
          onChange={(e) => setMode(e.target.value)}
        >
          {Object.entries(modes).map(([k, v]) => (
            <option key={k} value={k}>
              {v}
            </option>
          ))}
        </select>
        <Button
          className="ml-auto"
          size="sm"
          disabled={saving || !ids.length}
          onClick={() =>
            action("run", {
              accounts: ids,
              mode,
              model: cfg.model,
              effort: cfg.effort,
            })
          }
        >
          检测选中账号 ({ids.length})
        </Button>
      </div>
      <p className={muted}>
        {mode === "fingerprint"
          ? "首次下载约 7.5 MB 公共参考库，在本地进行指纹匹配。结果仅供参考。"
          : `每题可能请求多轮，最多同时检测 2 个账号。当前查看账号所在组${baseline ? "基线 " + points(baseline.score) + " 分 · " + baseline.account_id : "暂无同配置基线，仅记录得分"}。`}
      </p>
      <details className="rounded-lg border border-[var(--border)] px-3 py-2">
        <summary className="cursor-pointer font-medium">
          自动巡检{data.settings.auto ? "已开启" : "已关闭"} · 自动停调
          {data.settings.auto_pause ? "已开启" : "已关闭"} · 今日剩余{" "}
          {data.remaining} 次
        </summary>
        <div className="mt-3 flex flex-wrap items-center gap-4">
          <label>
            <input
              type="checkbox"
              checked={cfg.auto}
              onChange={(e) => setCfg({ ...cfg, auto: e.target.checked })}
            />{" "}
            定期巡检全部可用账号
          </label>
          <label>
            <input
              type="checkbox"
              checked={cfg.auto_pause}
              onChange={(e) => setCfg({ ...cfg, auto_pause: e.target.checked })}
            />{" "}
            疑似账号降优先级，确认后暂停新请求
          </label>
          {(["hours", "recovery_hours", "daily"] as const).map((k) => (
            <label key={k}>
              {
                {
                  hours: "间隔（小时）",
                  recovery_hours: "复查（小时）",
                  daily: "每日次数（UTC）",
                }[k]
              }
              <input
                className={field + " ml-1 w-20"}
                type="number"
                min="1"
                max={k === "daily" ? 1000 : 168}
                value={cfg[k]}
                onChange={(e) =>
                  setCfg({ ...cfg, [k]: Number(e.target.value) })
                }
              />
            </label>
          ))}
          <Button
            size="sm"
            disabled={saving}
            onClick={() => action("settings", { settings: cfg })}
          >
            保存巡检设置
          </Button>
        </div>
        <p className={muted + " mt-2"}>
          巡检使用 {cfg.model} · {cfg.effort}。低于基线 85%
          时复查完整题库。连续两次完整检测低于
          65%，且同组近期健康对照占多数才确认。连续两次同配置完整检测达到 85%
          后恢复。关闭自动巡检后需手动复查。
        </p>
      </details>
      <div className="grid gap-4 md:grid-cols-[215px_minmax(0,1fr)]">
        <div className="max-h-96 overflow-auto rounded-lg border border-[var(--border)] md:max-h-[55vh]">
          <label className="sticky top-0 flex items-center gap-2 bg-[var(--muted)] p-2.5 font-medium">
            <input
              type="checkbox"
              checked={ids.length === accounts.length && ids.length > 0}
              onChange={(e) =>
                setSelected(e.target.checked ? accounts.map((a) => a.id) : [])
              }
            />
            全选 Codex ({accounts.length})
          </label>
          {accounts.map((a) => (
            <div
              key={a.id}
              className={`flex items-center gap-2 px-2.5 py-2 ${focus === a.id ? "bg-blue-50" : "hover:bg-slate-50"}`}
            >
              <input
                type="checkbox"
                aria-label={"选择 " + a.id}
                checked={ids.includes(a.id)}
                onChange={(e) =>
                  setSelected(
                    e.target.checked
                      ? [...ids, a.id]
                      : ids.filter((k) => k !== a.id),
                  )
                }
              />
              <button
                className="min-w-0 flex-1 text-left"
                onClick={() => {
                  setFocus(a.id);
                  setChosen(undefined);
                }}
              >
                <div className="truncate font-medium">{a.label || a.id}</div>
                <div className={muted + " text-xs"}>
                  {data.jobs[a.id]
                    ? "检测中"
                    : status(data.accounts[a.id]) +
                      " · " +
                      points(data.accounts[a.id]?.score)}
                  {a.status !== "READY" && " · " + a.status}
                </div>
              </button>
            </div>
          ))}
        </div>
        <div className="min-w-0 space-y-3">
          <div className="flex flex-wrap items-center gap-2">
            <strong className="break-all">
              {focus} · {status(state)}
            </strong>
            {held(state) && (
              <span>
                {data.settings.auto_pause
                  ? "已暂停全部模型的新请求"
                  : "自动停调关闭"}{" "}
                · 恢复 {state.pass}/2
              </span>
            )}
            {job ? (
              <Button
                size="sm"
                className="ml-auto"
                variant="outline"
                disabled={saving}
                onClick={() => action("cancel")}
              >
                取消检测 {job.done}/{job.total}
              </Button>
            ) : (
              state && (
                <Button
                  size="sm"
                  className="ml-auto"
                  variant="outline"
                  disabled={saving}
                  onClick={() =>
                    window.confirm(
                      "清除该账号的质量状态及模型偏差记录？历史与基线保留。",
                    ) && action("clear")
                  }
                >
                  清除状态
                </Button>
              )
            )}
          </div>
          {held(state) && state.confirmation && (
            <p>
              恢复检测使用 {state.confirmation.model} ·{" "}
              {state.confirmation.effort} · 完整模式
            </p>
          )}
          {!!state?.observed && (
            <div
              className={
                "rounded-md p-2 text-xs " +
                (state.mismatches
                  ? "bg-amber-50 text-amber-900"
                  : "bg-slate-50 text-slate-600")
              }
            >
              上游模型偏差 {state.mismatches}/{state.observed} ·{" "}
              {state.last && <ObservationLine item={state.last} />}
              {state.mismatch && (
                <div className="mt-1">
                  最近偏差 · <ObservationLine item={state.mismatch} />
                  （仅提示）
                </div>
              )}
            </div>
          )}
          {historyError ? (
            <p>历史读取失败</p>
          ) : !current ? (
            <p className={muted}>
              {history?.id === focus
                ? "还没有检测记录。勾选账号并开始检测。"
                : "正在读取历史…"}
            </p>
          ) : (
            <>
              <select
                aria-label="检测历史"
                className={field + " w-full"}
                value={current.id}
                onChange={(e) => setChosen(+e.target.value)}
              >
                {runs.map((r) => (
                  <option key={r.id} value={r.id}>
                    {date(r.finished)} · {modes[r.mode]} · {r.model} ·{" "}
                    {r.effort} · {points(r.score)} ·{" "}
                    {r.source === "auto" ? "自动" : "手动"}
                  </option>
                ))}
              </select>
              <div className="flex flex-wrap items-center gap-2">
                <strong className="text-xl tabular-nums">
                  {points(current.score)}
                </strong>
                <span>
                  {current.error || labels[current.verdict]}
                  {current.baseline
                    ? " · 当时基线 " + points(current.baseline)
                    : ""}
                </span>
                <span className={muted}>
                  {current.input_tokens} 入 / {current.output_tokens} 出
                </span>
                {!!current.score && !current.error && (
                  <Button
                    size="sm"
                    variant="outline"
                    className="ml-auto"
                    disabled={saving}
                    onClick={() =>
                      window.confirm(
                        "将本次成绩设为本组同配置的正常基线？只应选择已知健康的账号。",
                      ) && action("baseline", { run_id: current.id })
                    }
                  >
                    设为正常基线
                  </Button>
                )}
              </div>
              {current.fingerprint && (
                <p>
                  指纹接近 {current.fingerprint.prediction} ·{" "}
                  {current.fingerprint.family}{" "}
                  {current.fingerprint.probability != null &&
                    ` · 库内概率 ${(100 * current.fingerprint.probability).toFixed(1)}%`}
                  ，仅供参考
                </p>
              )}
              <Charts run={current} runs={runs} />
              <div className={muted + " text-xs"}>
                {current.bank} · 按题查看 · 共 {current.samples?.length ?? 0}{" "}
                个样本
              </div>
              <div className="max-h-48 overflow-auto rounded-md border border-[var(--border)]">
                {current.samples?.map((s) => (
                  <details
                    key={s.id + s.round}
                    className="border-b border-[var(--border)] p-2 text-xs last:border-0"
                  >
                    <summary className="cursor-pointer break-all">
                      <span className="float-right ml-2 tabular-nums">
                        {labels[s.status] || s.status}{" "}
                        {s.score != null && points(s.score * 100)}
                      </span>
                      {s.round} · {s.id}
                    </summary>
                    <p className={muted + " mt-1"}>
                      {s.turns} 轮 · {s.calls} 次工具 · {s.input_tokens} 入 /{" "}
                      {s.output_tokens} 出 · {(s.elapsed_ms / 1000).toFixed(1)}{" "}
                      秒
                    </p>
                    {Object.entries(s.checks || {}).map(([k, v]) => (
                      <span className="mr-2" key={k}>
                        {v ? "✓" : "×"} {k}
                      </span>
                    ))}
                  </details>
                ))}
              </div>
            </>
          )}
        </div>
      </div>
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
      <div className="min-w-0">
        <span className={muted}>能力分布</span>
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
                stroke="#2563eb"
                fill="#2563eb"
                fillOpacity={0.2}
              />
              <Tooltip />
            </RadarChart>
          </ResponsiveContainer>
        ) : (
          radar
            .filter((d) => d.value != null)
            .map((d) => (
              <div className="mt-4 flex gap-2" key={d.label}>
                {d.label}
                <progress
                  className="min-w-0 flex-1"
                  max="100"
                  value={d.value}
                />
                {points(d.value)}
              </div>
            ))
        )}
      </div>
      <div className="min-w-0">
        <span className={muted}>同配置得分趋势</span>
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
              stroke="#0d9488"
              dot={{ r: 3 }}
              isAnimationActive={false}
            />
          </LineChart>
        </ResponsiveContainer>
      </div>
    </div>
  );
}
