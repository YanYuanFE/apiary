import { useCallback, useEffect, useState } from "react";
import { AlertCircle, BarChart3, Clock, Database, RefreshCw, Zap } from "lucide-react";
import { Badge } from "./ui/badge";
import { Button } from "./ui/button";
import { Switch } from "./ui/switch";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "./ui/table";
import { Tabs, TabsList, TabsTrigger } from "./ui/tabs";

export interface UsageTotals {
  requests: number;
  error_requests: number;
  success_rate: number;
  input_tokens: number;
  output_tokens: number;
  cache_creation_tokens: number;
  cache_read_tokens: number;
  total_tokens: number;
  cache_hit_rate: number;
  avg_ttft_ms: number;
  error_400: number;
  error_401: number;
  error_429: number;
  error_529: number;
  error_other: number;
}

export interface UsageSeriesPoint {
  bucket: string;
  requests: number;
  error_requests: number;
  input_tokens: number;
  output_tokens: number;
  cache_creation_tokens: number;
  cache_read_tokens: number;
  total_tokens: number;
}

export interface UsageGroupRow extends UsageTotals {
  id: string;
  name: string;
  sub?: string;
  provider?: string;
}

export interface UsageSummaryData {
  period: string;
  bucket_unit: "hour" | "day";
  since?: string;
  totals: UsageTotals;
  series: UsageSeriesPoint[];
  by_account: UsageGroupRow[];
  by_model: UsageGroupRow[];
  by_provider: UsageGroupRow[];
  by_gateway_key: UsageGroupRow[];
}

export interface RequestLogItem {
  id: number;
  request_id: string;
  account_id: string;
  account_label?: string;
  gateway_key_id: string;
  gateway_key_name?: string;
  provider: string;
  model: string;
  status_code: number;
  input_tokens: number;
  output_tokens: number;
  cache_creation_tokens: number;
  cache_read_tokens: number;
  latency_ms: number;
  ttft_ms: number;
  error_code?: string;
  error_message?: string;
  created_at: string;
}

function fmtTokens(n: number | undefined): string {
  const v = n ?? 0;
  if (v >= 1_000_000_000) return `${(v / 1_000_000_000).toFixed(2)}B`;
  if (v >= 1_000_000) return `${(v / 1_000_000).toFixed(2)}M`;
  if (v >= 10_000) return `${(v / 1_000).toFixed(1)}K`;
  return v.toLocaleString("en-US");
}

function fmtNum(n: number | undefined): string {
  return (n ?? 0).toLocaleString("en-US");
}

function fmtMs(ms: number | undefined): string {
  const v = ms ?? 0;
  if (v <= 0) return "—";
  if (v >= 1000) return `${(v / 1000).toFixed(2)}s`;
  return `${Math.round(v)} ms`;
}

function fmtBucket(bucket: string, unit: "hour" | "day"): string {
  if (!bucket) return "";
  if (unit === "hour" && bucket.length >= 16) {
    const d = new Date(bucket);
    if (!Number.isNaN(d.getTime())) {
      const hh = String(d.getHours()).padStart(2, "0");
      return `${hh}:00`;
    }
    return bucket.slice(11, 16);
  }
  return bucket.length >= 10 ? bucket.slice(5, 10) : bucket;
}

function fmtLocalTime(iso: string): string {
  if (!iso) return "—";
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return d.toLocaleString("zh-CN", {
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    hour12: false,
  });
}

function providerBadgeLabel(p?: string): string {
  switch (p) {
    case "claude_code":
      return "Claude";
    case "codex":
      return "Codex";
    case "grok":
      return "Grok";
    case "agy":
      return "Antigravity";
    case "gemini":
      return "Gemini";
    default:
      return p || "—";
  }
}

const PERIODS = [
  { id: "24h", label: "24 小时" },
  { id: "7d", label: "7 天" },
  { id: "30d", label: "30 天" },
  { id: "all", label: "全部" },
] as const;

const PROVIDERS = [
  { id: "all", label: "全部平台" },
  { id: "claude_code", label: "Claude" },
  { id: "codex", label: "Codex" },
  { id: "grok", label: "Grok" },
  { id: "agy", label: "Antigravity" },
  { id: "gemini", label: "Gemini" },
] as const;

export function UsageView() {
  const [period, setPeriod] = useState<string>("24h");
  const [providerFilter, setProviderFilter] = useState<string>("all");
  const [chartMetric, setChartMetric] = useState<"tokens" | "requests">("tokens");
  const [groupTab, setGroupTab] = useState<"account" | "model" | "key" | "provider">("account");
  const [onlyErrors, setOnlyErrors] = useState<boolean>(false);
  const [pageOffset, setPageOffset] = useState<number>(0);
  const pageLimit = 30;

  const [summary, setSummary] = useState<UsageSummaryData | null>(null);
  const [logs, setLogs] = useState<RequestLogItem[]>([]);
  const [logsTotal, setLogsTotal] = useState<number>(0);
  const [summaryLoading, setSummaryLoading] = useState<boolean>(false);
  const [logsLoading, setLogsLoading] = useState<boolean>(false);
  const [error, setError] = useState<string>("");
  const [refreshTick, setRefreshTick] = useState<number>(0);

  const loading = summaryLoading || logsLoading;

  useEffect(() => {
    const ctrl = new AbortController();
    const run = async () => {
      setSummaryLoading(true);
      setError("");
      try {
        const sParams = new URLSearchParams({ period });
        if (providerFilter !== "all") sParams.set("provider", providerFilter);
        const sRes = await fetch(`/api/v1/usage/summary?${sParams.toString()}`, {
          credentials: "same-origin",
          signal: ctrl.signal,
        });
        if (!sRes.ok) throw new Error(`加载汇总失败 (${sRes.status})`);
        const sJson: UsageSummaryData = await sRes.json();
        setSummary(sJson);
      } catch (e: unknown) {
        if (e instanceof DOMException && e.name === "AbortError") return;
        setError(e instanceof Error ? e.message : "加载用量汇总失败");
      } finally {
        if (!ctrl.signal.aborted) setSummaryLoading(false);
      }
    };
    void run();
    return () => ctrl.abort();
  }, [period, providerFilter, refreshTick]);

  useEffect(() => {
    const ctrl = new AbortController();
    const run = async () => {
      setLogsLoading(true);
      try {
        const lParams = new URLSearchParams({
          limit: String(pageLimit),
          offset: String(pageOffset),
        });
        if (providerFilter !== "all") lParams.set("provider", providerFilter);
        if (onlyErrors) lParams.set("only_errors", "1");
        const lRes = await fetch(`/api/v1/usage/requests?${lParams.toString()}`, {
          credentials: "same-origin",
          signal: ctrl.signal,
        });
        if (!lRes.ok) throw new Error(`加载明细失败 (${lRes.status})`);
        const lJson: { items: RequestLogItem[]; total: number } = await lRes.json();
        setLogs(Array.isArray(lJson.items) ? lJson.items : []);
        setLogsTotal(lJson.total ?? 0);
      } catch (e: unknown) {
        if (e instanceof DOMException && e.name === "AbortError") return;
        setError(e instanceof Error ? e.message : "加载请求明细失败");
      } finally {
        if (!ctrl.signal.aborted) setLogsLoading(false);
      }
    };
    void run();
    return () => ctrl.abort();
  }, [providerFilter, onlyErrors, pageOffset, refreshTick]);

  const handleRefresh = useCallback(() => {
    setRefreshTick((t) => t + 1);
  }, []);

  const totals = summary?.totals;
  const series = summary?.series ?? [];
  const maxVal = Math.max(
    1,
    ...series.map((p) => (chartMetric === "tokens" ? p.total_tokens : p.requests)),
  );

  const groupRows: UsageGroupRow[] =
    groupTab === "account"
      ? summary?.by_account ?? []
      : groupTab === "model"
        ? summary?.by_model ?? []
        : groupTab === "key"
          ? summary?.by_gateway_key ?? []
          : summary?.by_provider ?? [];
  const maxGroupTokens = Math.max(1, ...groupRows.map((r) => r.total_tokens));

  return (
    <div className="space-y-5">
      {/* Toolbar */}
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div className="flex flex-wrap items-center gap-2">
          <Tabs
            value={period}
            onValueChange={(v) => {
              setPeriod(v);
              setPageOffset(0);
            }}
          >
            <TabsList>
              {PERIODS.map((p) => (
                <TabsTrigger key={p.id} value={p.id}>
                  {p.label}
                </TabsTrigger>
              ))}
            </TabsList>
          </Tabs>

          <div className="flex flex-wrap items-center gap-1 rounded-lg border border-[var(--border)] bg-[var(--card)] p-1">
            {PROVIDERS.map((p) => (
              <button
                key={p.id}
                type="button"
                onClick={() => {
                  setProviderFilter(p.id);
                  setPageOffset(0);
                }}
                className={`rounded-md px-2.5 py-1 text-xs font-medium transition-colors ${
                  providerFilter === p.id
                    ? "bg-[var(--accent)] text-white"
                    : "text-[var(--muted-foreground)] hover:text-[var(--foreground)]"
                }`}
              >
                {p.label}
              </button>
            ))}
          </div>
        </div>

        <Button variant="outline" size="sm" onClick={handleRefresh} disabled={loading}>
          <RefreshCw className={`h-3.5 w-3.5 ${loading ? "animate-spin" : ""}`} />
          刷新
        </Button>
      </div>

      {error && (
        <div className="flex items-center gap-2 rounded-lg border border-red-200 bg-red-50 px-4 py-2.5 text-sm text-red-700">
          <AlertCircle className="h-4 w-4 shrink-0" />
          <span>{error}</span>
        </div>
      )}

      {/* KPI Cards */}
      <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-4">
        <div className="rounded-xl border border-[var(--border)] bg-[var(--card)] p-4">
          <div className="flex items-center justify-between text-xs text-[var(--muted-foreground)]">
            <span>总请求数</span>
            <BarChart3 className="h-4 w-4 text-[var(--accent)]" />
          </div>
          <div className="mt-2 font-mono text-2xl font-semibold tabular-nums">
            {fmtNum(totals?.requests)}
          </div>
          <div className="mt-1.5 flex items-center gap-2 text-xs text-[var(--muted-foreground)]">
            <span>
              成功率{" "}
              <strong className="font-mono text-emerald-700">
                {(totals?.success_rate ?? 0).toFixed(1)}%
              </strong>
            </span>
            <span>·</span>
            <span>失败 {fmtNum(totals?.error_requests)}</span>
          </div>
        </div>

        <div className="rounded-xl border border-[var(--border)] bg-[var(--card)] p-4">
          <div className="flex items-center justify-between text-xs text-[var(--muted-foreground)]">
            <span>总 Token 消耗</span>
            <Zap className="h-4 w-4 text-[var(--accent)]" />
          </div>
          <div className="mt-2 font-mono text-2xl font-semibold tabular-nums">
            {fmtTokens(totals?.total_tokens)}
          </div>
          <div className="mt-1.5 flex flex-wrap items-center gap-x-2 text-xs text-[var(--muted-foreground)]">
            <span>入 {fmtTokens(totals?.input_tokens)}</span>
            <span>·</span>
            <span>出 {fmtTokens(totals?.output_tokens)}</span>
            <span>·</span>
            <span>写缓存 {fmtTokens(totals?.cache_creation_tokens)}</span>
          </div>
        </div>

        <div className="rounded-xl border border-[var(--border)] bg-[var(--card)] p-4">
          <div className="flex items-center justify-between text-xs text-[var(--muted-foreground)]">
            <span>缓存命中率</span>
            <Database className="h-4 w-4 text-[var(--accent)]" />
          </div>
          <div className="mt-2 font-mono text-2xl font-semibold tabular-nums">
            {(totals?.cache_hit_rate ?? 0).toFixed(1)}%
          </div>
          <div className="mt-1.5 text-xs text-[var(--muted-foreground)]">
            缓存读取 {fmtTokens(totals?.cache_read_tokens)}
          </div>
        </div>

        <div className="rounded-xl border border-[var(--border)] bg-[var(--card)] p-4">
          <div className="flex items-center justify-between text-xs text-[var(--muted-foreground)]">
            <span>平均首字延迟 (TTFT)</span>
            <Clock className="h-4 w-4 text-[var(--accent)]" />
          </div>
          <div className="mt-2 font-mono text-2xl font-semibold tabular-nums">
            {fmtMs(totals?.avg_ttft_ms)}
          </div>
          <div className="mt-1.5 flex flex-wrap items-center gap-x-2 text-xs text-[var(--muted-foreground)]">
            <span>429: {fmtNum(totals?.error_429)}</span>
            <span>·</span>
            <span>401: {fmtNum(totals?.error_401)}</span>
            <span>·</span>
            <span>其它错: {fmtNum((totals?.error_400 ?? 0) + (totals?.error_529 ?? 0) + (totals?.error_other ?? 0))}</span>
          </div>
        </div>
      </div>

      {/* Time-series chart */}
      <div className="rounded-xl border border-[var(--border)] bg-[var(--card)] p-5">
        <div className="mb-4 flex flex-wrap items-center justify-between gap-2">
          <div>
            <div className="text-sm font-semibold">用量趋势</div>
            <div className="text-xs text-[var(--muted-foreground)]">
              按{summary?.bucket_unit === "hour" ? "小时" : "天"}汇总（悬停柱状查看详情）
            </div>
          </div>
          <div className="flex items-center gap-1 rounded-lg border border-[var(--border)] p-0.5 text-xs">
            <button
              type="button"
              onClick={() => setChartMetric("tokens")}
              className={`rounded-md px-2.5 py-1 font-medium ${
                chartMetric === "tokens"
                  ? "bg-[var(--accent)] text-white"
                  : "text-[var(--muted-foreground)]"
              }`}
            >
              Token 量
            </button>
            <button
              type="button"
              onClick={() => setChartMetric("requests")}
              className={`rounded-md px-2.5 py-1 font-medium ${
                chartMetric === "requests"
                  ? "bg-[var(--accent)] text-white"
                  : "text-[var(--muted-foreground)]"
              }`}
            >
              请求数
            </button>
          </div>
        </div>

        {series.length === 0 ? (
          <div className="py-10 text-center text-sm text-[var(--muted-foreground)]">
            当前时间窗口暂无用量记录
          </div>
        ) : (
          <div className="flex h-40 items-end gap-1.5 overflow-x-auto pt-4">
            {series.map((pt) => {
              const val = chartMetric === "tokens" ? pt.total_tokens : pt.requests;
              const isEmpty = val <= 0;
              const pct = isEmpty ? 0 : Math.max(4, Math.round((val / maxVal) * 100));
              const hasErr = pt.error_requests > 0;
              return (
                <div
                  key={pt.bucket}
                  className="group flex min-w-[20px] flex-1 flex-col items-center gap-1.5"
                  title={`${pt.bucket}\n请求: ${fmtNum(pt.requests)} (失败 ${fmtNum(pt.error_requests)})\n总 Token: ${fmtTokens(pt.total_tokens)} (入 ${fmtTokens(pt.input_tokens)} / 出 ${fmtTokens(pt.output_tokens)} / 缓存读 ${fmtTokens(pt.cache_read_tokens)})`}
                >
                  <div className="flex h-28 w-full items-end justify-center">
                    <div
                      style={{ height: isEmpty ? "2px" : `${pct}%` }}
                      className={`w-full max-w-[32px] rounded-t-md transition-opacity group-hover:opacity-85 ${
                        isEmpty
                          ? "bg-black/10"
                          : hasErr && chartMetric === "requests"
                            ? "bg-amber-500/80"
                            : "bg-[var(--accent)]/80"
                      }`}
                    />
                  </div>
                  <span className="truncate font-mono text-[10px] text-[var(--muted-foreground)]">
                    {fmtBucket(pt.bucket, summary?.bucket_unit ?? "day")}
                  </span>
                </div>
              );
            })}
          </div>
        )}
      </div>

      {/* Multi-dimensional Breakdown */}
      <div className="rounded-xl border border-[var(--border)] bg-[var(--card)] p-5">
        <div className="mb-4 flex flex-wrap items-center justify-between gap-3">
          <div className="text-sm font-semibold">多维排行</div>
          <Tabs value={groupTab} onValueChange={(v) => setGroupTab(v as any)}>
            <TabsList>
              <TabsTrigger value="account">按订阅账号</TabsTrigger>
              <TabsTrigger value="model">按模型</TabsTrigger>
              <TabsTrigger value="key">按网关密钥</TabsTrigger>
              <TabsTrigger value="provider">按平台</TabsTrigger>
            </TabsList>
          </Tabs>
        </div>

        <div className="overflow-x-auto">
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>名称</TableHead>
                <TableHead className="text-right">请求数</TableHead>
                <TableHead className="text-right">成功率</TableHead>
                <TableHead className="text-right">输入</TableHead>
                <TableHead className="text-right">输出</TableHead>
                <TableHead className="text-right">缓存读</TableHead>
                <TableHead className="text-right">缓存命中</TableHead>
                <TableHead className="text-right">平均 TTFT</TableHead>
                <TableHead className="w-36 text-right">总 Token</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {groupRows.length === 0 ? (
                <TableRow>
                  <TableCell colSpan={9} className="py-8 text-center text-sm text-[var(--muted-foreground)]">
                    暂无数据
                  </TableCell>
                </TableRow>
              ) : (
                groupRows.map((row) => {
                  const share = Math.max(2, Math.round((row.total_tokens / maxGroupTokens) * 100));
                  return (
                    <TableRow key={`${groupTab}-${row.provider || ""}-${row.id}`}>
                      <TableCell>
                        <div className="font-medium text-sm">
                          {groupTab === "provider" ? providerBadgeLabel(row.name) : row.name}
                        </div>
                        {row.sub && (
                          <div className="font-mono text-[11px] text-[var(--muted-foreground)]">
                            {row.sub}
                          </div>
                        )}
                      </TableCell>
                      <TableCell className="text-right font-mono text-xs tabular-nums">
                        {fmtNum(row.requests)}
                      </TableCell>
                      <TableCell className="text-right font-mono text-xs tabular-nums">
                        <span className={row.success_rate < 95 ? "text-amber-600" : "text-emerald-700"}>
                          {row.success_rate.toFixed(1)}%
                        </span>
                      </TableCell>
                      <TableCell className="text-right font-mono text-xs tabular-nums">
                        {fmtTokens(row.input_tokens)}
                      </TableCell>
                      <TableCell className="text-right font-mono text-xs tabular-nums">
                        {fmtTokens(row.output_tokens)}
                      </TableCell>
                      <TableCell className="text-right font-mono text-xs tabular-nums">
                        {fmtTokens(row.cache_read_tokens)}
                      </TableCell>
                      <TableCell className="text-right font-mono text-xs tabular-nums">
                        {row.cache_hit_rate.toFixed(1)}%
                      </TableCell>
                      <TableCell className="text-right font-mono text-xs tabular-nums">
                        {fmtMs(row.avg_ttft_ms)}
                      </TableCell>
                      <TableCell className="text-right">
                        <div className="font-mono text-xs font-medium tabular-nums">
                          {fmtTokens(row.total_tokens)}
                        </div>
                        <div className="mt-1 h-1.5 w-full overflow-hidden rounded-full bg-black/5">
                          <div
                            className="h-full rounded-full bg-[var(--accent)]"
                            style={{ width: `${share}%` }}
                          />
                        </div>
                      </TableCell>
                    </TableRow>
                  );
                })
              )}
            </TableBody>
          </Table>
        </div>
      </div>

      {/* Recent Requests Log */}
      <div className="rounded-xl border border-[var(--border)] bg-[var(--card)] p-5">
        <div className="mb-4 flex flex-wrap items-center justify-between gap-3">
          <div>
            <div className="text-sm font-semibold">最近请求明细</div>
            <div className="text-xs text-[var(--muted-foreground)]">
              共 {fmtNum(logsTotal)} 条记录（保留最近 7 天）
            </div>
          </div>
          <label className="flex items-center gap-2 text-xs text-[var(--muted-foreground)]">
            <Switch
              checked={onlyErrors}
              onCheckedChange={(checked) => {
                setOnlyErrors(checked);
                setPageOffset(0);
              }}
            />
            仅看失败请求
          </label>
        </div>

        <div className="overflow-x-auto">
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>时间</TableHead>
                <TableHead>平台 / 模型</TableHead>
                <TableHead>订阅账号</TableHead>
                <TableHead>状态</TableHead>
                <TableHead className="text-right">Token（入 / 出 / 缓）</TableHead>
                <TableHead className="text-right">耗时 / TTFT</TableHead>
                <TableHead>错误详情</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {logs.length === 0 ? (
                <TableRow>
                  <TableCell colSpan={7} className="py-8 text-center text-sm text-[var(--muted-foreground)]">
                    暂无请求记录
                  </TableCell>
                </TableRow>
              ) : (
                logs.map((item) => {
                  const failed = item.status_code >= 400 || Boolean(item.error_code);
                  return (
                    <TableRow key={item.id}>
                      <TableCell className="whitespace-nowrap font-mono text-xs text-[var(--muted-foreground)]">
                        {fmtLocalTime(item.created_at)}
                      </TableCell>
                      <TableCell>
                        <div className="flex items-center gap-1.5">
                          <Badge variant="neutral" className="text-[10px]">
                            {providerBadgeLabel(item.provider)}
                          </Badge>
                          <span className="font-mono text-xs font-medium">{item.model}</span>
                        </div>
                      </TableCell>
                      <TableCell className="max-w-[180px] truncate text-xs" title={item.account_id}>
                        {item.account_label || item.account_id || "—"}
                      </TableCell>
                      <TableCell>
                        <Badge
                          variant={failed ? "danger" : "success"}
                          className="font-mono text-[11px]"
                        >
                          {item.status_code}
                        </Badge>
                      </TableCell>
                      <TableCell className="whitespace-nowrap text-right font-mono text-xs tabular-nums">
                        {fmtTokens(item.input_tokens)} / {fmtTokens(item.output_tokens)} /{" "}
                        {fmtTokens(item.cache_read_tokens)}
                      </TableCell>
                      <TableCell className="whitespace-nowrap text-right font-mono text-xs tabular-nums text-[var(--muted-foreground)]">
                        {fmtMs(item.latency_ms)} / {fmtMs(item.ttft_ms)}
                      </TableCell>
                      <TableCell className="max-w-[260px] text-xs">
                        {failed ? (
                          <div
                            className="truncate text-red-600"
                            title={`${item.error_code || ""} ${item.error_message || ""}`.trim()}
                          >
                            {item.error_code ? `[${item.error_code}] ` : ""}
                            {item.error_message || "请求失败"}
                          </div>
                        ) : (
                          <span className="text-[var(--muted-foreground)]">—</span>
                        )}
                      </TableCell>
                    </TableRow>
                  );
                })
              )}
            </TableBody>
          </Table>
        </div>

        {logsTotal > pageLimit && (
          <div className="mt-4 flex items-center justify-between text-xs text-[var(--muted-foreground)]">
            <span>
              第 {Math.floor(pageOffset / pageLimit) + 1} / {Math.ceil(logsTotal / pageLimit)} 页
            </span>
            <div className="flex items-center gap-2">
              <Button
                variant="outline"
                size="sm"
                disabled={pageOffset === 0 || loading}
                onClick={() => setPageOffset(Math.max(0, pageOffset - pageLimit))}
              >
                上一页
              </Button>
              <Button
                variant="outline"
                size="sm"
                disabled={pageOffset + pageLimit >= logsTotal || loading}
                onClick={() => setPageOffset(pageOffset + pageLimit)}
              >
                下一页
              </Button>
            </div>
          </div>
        )}
      </div>
    </div>
  );
}
