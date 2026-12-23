"use client";

import {
  AlertTriangleIcon,
  ArrowRightIcon,
  BarChart3Icon,
  CheckCircle2Icon,
  ChevronDownIcon,
  ChevronLeftIcon,
  ChevronRightIcon,
  CpuIcon,
  DatabaseIcon,
  DownloadIcon,
  ExternalLinkIcon,
  FileUpIcon,
  HistoryIcon,
  PlayIcon,
  RefreshCwIcon,
  SearchIcon,
  SparklesIcon,
  SquareIcon,
  TableIcon,
  Trash2Icon,
  XCircleIcon,
} from "lucide-react";
import { Fragment, useCallback, useEffect, useMemo, useRef, useState } from "react";
import { toast } from "sonner";

import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import {
  Select,
  SelectContent,
  SelectGroup,
  SelectItem,
  SelectLabel,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import { Switch } from "@/components/ui/switch";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import {
  cancelBatchEvalRun,
  deleteBatchEvalRun,
  getBatchEvalRun,
  getBatchExportUrl,
  listBatchDatasets,
  listBatchEvalResults,
  listBatchEvalRuns,
  startBatchEvalRun,
  type BatchDatasetInfo,
  type BatchEvalResultRow,
  type BatchEvalResultsResponse,
  type BatchEvalRun,
  type ComplianceCheckRecord,
  type ComplianceMetaResponse,
  type ComplianceMode,
} from "@/core/compliance/qa-api";
import { cn } from "@/lib/utils";

import {
  ExecutionLogTerminal,
  formatTime,
  labelBadgeClass,
} from "./compliance-shared";

type ResultStatusFilter =
  | "all"
  | "wrong"
  | "correct"
  | "llm_overridden"
  | "llm_called"
  | "violation";

function formatPct(val: number | null | undefined): string {
  if (val === null || val === undefined) return "—";
  return `${(val * 100).toFixed(2)}%`;
}

function formatDuration(sec: number | null | undefined): string {
  if (sec === null || sec === undefined) return "—";
  if (sec < 60) return `${sec.toFixed(1)}s`;
  const m = Math.floor(sec / 60);
  const s = Math.round(sec % 60);
  return `${m}分${s}秒`;
}

function statusBadge(status: BatchEvalRun["status"]) {
  switch (status) {
    case "running":
      return (
        <Badge className="bg-sky-600 text-[11px] text-white hover:bg-sky-600">
          评测运行中
        </Badge>
      );
    case "completed":
      return (
        <Badge className="bg-emerald-600 text-[11px] text-white hover:bg-emerald-600">
          已完成
        </Badge>
      );
    case "cancelled":
      return (
        <Badge variant="secondary" className="text-[11px]">
          已手动停止
        </Badge>
      );
    case "failed":
    case "interrupted":
      return (
        <Badge className="bg-red-600 text-[11px] text-white hover:bg-red-600">
          {status === "failed" ? "运行失败" : "已中断"}
        </Badge>
      );
  }
}

export function ComplianceBatchPanel({
  meta,
  dataTypeMap,
  onInspectInSingle,
}: {
  meta: ComplianceMetaResponse | null;
  dataTypeMap: Map<string, string>;
  onInspectInSingle: (record: ComplianceCheckRecord) => void;
}) {
  const fileInputRef = useRef<HTMLInputElement>(null);

  const [datasets, setDatasets] = useState<BatchDatasetInfo[]>([]);
  const [sourceType, setSourceType] = useState<"server" | "upload">("server");
  const [datasetId, setDatasetId] = useState<string>("test_4000");
  const [uploadedName, setUploadedName] = useState<string>("");
  const [uploadedText, setUploadedText] = useState<string>("");
  const [uploadedRowsCount, setUploadedRowsCount] = useState<number>(0);

  const [mode, setMode] = useState<ComplianceMode>("offline");
  const [modelName, setModelName] = useState<string>(
    meta?.default_model || "qwen3.6-35b-a3b",
  );
  const [limitChoice, setLimitChoice] = useState<string>("0");
  const [concurrency, setConcurrency] = useState<string>("8");
  const [forceLlm, setForceLlm] = useState<boolean>(false);

  const [starting, setStarting] = useState<boolean>(false);
  const [runs, setRuns] = useState<BatchEvalRun[]>([]);
  const [activeRun, setActiveRun] = useState<BatchEvalRun | null>(null);
  const [reportTab, setReportTab] = useState<string>("summary");

  // Drilldown table state
  const [statusFilter, setStatusFilter] = useState<ResultStatusFilter>("all");
  const [sceneFilter, setSceneFilter] = useState<string>("all");
  const [expectedFilter, setExpectedFilter] = useState<string>("all");
  const [finalFilter, setFinalFilter] = useState<string>("all");
  const [searchText, setSearchText] = useState<string>("");
  const [pageOffset, setPageOffset] = useState<number>(0);
  const pageSize = 50;
  const [resultsResp, setResultsResp] =
    useState<BatchEvalResultsResponse | null>(null);
  const [resultsLoading, setResultsLoading] = useState<boolean>(false);
  const [expandedRowId, setExpandedRowId] = useState<string | null>(null);

  useEffect(() => {
    if (meta?.default_model) {
      setModelName(meta.default_model);
    }
  }, [meta?.default_model]);

  const loadRuns = useCallback(async (selectFirstIfEmpty = false) => {
    try {
      const data = await listBatchEvalRuns(30);
      setRuns(data.runs);
      if (selectFirstIfEmpty && data.runs.length > 0) {
        setActiveRun((prev) => prev ?? data.runs[0]!);
      }
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "加载历史批量任务失败");
    }
  }, []);

  useEffect(() => {
    let cancelled = false;
    listBatchDatasets()
      .then((res) => {
        if (cancelled) return;
        setDatasets(res.datasets);
        if (
          res.datasets.length > 0 &&
          !res.datasets.some((d) => d.id === "test_4000")
        ) {
          setDatasetId(res.datasets[0]!.id);
        }
      })
      .catch((err) => {
        if (!cancelled) {
          toast.error(
            err instanceof Error ? err.message : "获取内置评测数据集失败",
          );
        }
      });
    void loadRuns(true);
    return () => {
      cancelled = true;
    };
  }, [loadRuns]);

  // Poll active running job every 1.2s
  useEffect(() => {
    if (!activeRun || activeRun.status !== "running") return;
    let cancelled = false;
    const timer = setInterval(async () => {
      try {
        const updated = await getBatchEvalRun(activeRun.run_id);
        if (cancelled) return;
        setActiveRun(updated);
        if (updated.status !== "running") {
          void loadRuns(false);
          if (updated.status === "completed") {
            toast.success(
              `批量评测完成：${updated.dataset_name}（Exact Acc ${formatPct(updated.metrics.exact_accuracy)}）`,
            );
          }
        }
      } catch {
        // ignore transient poll errors
      }
    }, 1200);
    return () => {
      cancelled = true;
      clearInterval(timer);
    };
  }, [activeRun?.run_id, activeRun?.status, loadRuns]);

  const loadResults = useCallback(async () => {
    if (!activeRun) {
      setResultsResp(null);
      return;
    }
    setResultsLoading(true);
    try {
      const data = await listBatchEvalResults(activeRun.run_id, {
        status: statusFilter,
        scene: sceneFilter,
        expected_label: expectedFilter,
        final_label: finalFilter,
        search: searchText,
        limit: pageSize,
        offset: pageOffset,
      });
      setResultsResp(data);
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "加载样本明细失败");
    } finally {
      setResultsLoading(false);
    }
  }, [
    activeRun?.run_id,
    activeRun?.done,
    statusFilter,
    sceneFilter,
    expectedFilter,
    finalFilter,
    searchText,
    pageOffset,
  ]);

  useEffect(() => {
    if (reportTab === "details" && activeRun) {
      void loadResults();
    }
  }, [reportTab, loadResults, activeRun]);

  const handleFileChange = (file: File | null) => {
    if (!file) return;
    const reader = new FileReader();
    reader.onload = () => {
      const text = typeof reader.result === "string" ? reader.result : "";
      const lines = text
        .split(/\r?\n/)
        .map((l) => l.trim())
        .filter(Boolean);
      setUploadedName(file.name);
      setUploadedText(text);
      setUploadedRowsCount(lines.length);
      toast.success(`已载入文件 ${file.name}（共 ${lines.length} 行）`);
    };
    reader.readAsText(file, "utf-8");
  };

  const selectedDataset = useMemo(
    () => datasets.find((d) => d.id === datasetId) ?? null,
    [datasets, datasetId],
  );

  const effectiveTotalRows = useMemo(() => {
    const rawTotal =
      sourceType === "upload"
        ? uploadedRowsCount
        : (selectedDataset?.row_count ?? 0);
    const lim = Number(limitChoice) || 0;
    if (lim > 0 && rawTotal > lim) return lim;
    return rawTotal;
  }, [sourceType, uploadedRowsCount, selectedDataset, limitChoice]);

  const handleStartRun = async () => {
    if (sourceType === "upload" && !uploadedText.trim()) {
      toast.warning("请先选择或上传一个 JSONL 测试文件");
      return;
    }
    setStarting(true);
    try {
      const lim = Number(limitChoice) || 0;
      const run = await startBatchEvalRun({
        dataset_id: sourceType === "server" ? datasetId : undefined,
        uploaded_jsonl: sourceType === "upload" ? uploadedText : undefined,
        uploaded_name: sourceType === "upload" ? uploadedName : undefined,
        mode,
        model_name: mode === "llm_cascade" ? modelName : undefined,
        limit: lim,
        sample_strategy: lim === 50 ? "head" : "stratified",
        concurrency: Number(concurrency) || 8,
        force_llm: mode === "llm_cascade" ? forceLlm : false,
      });
      setActiveRun(run);
      setReportTab("summary");
      setPageOffset(0);
      setExpandedRowId(null);
      toast.success(`已启动全量/批量评测：${run.dataset_name}（共 ${run.total} 条）`);
      void loadRuns(false);
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "启动评测失败");
    } finally {
      setStarting(false);
    }
  };

  const handleCancelRun = async () => {
    if (!activeRun) return;
    try {
      const updated = await cancelBatchEvalRun(activeRun.run_id);
      setActiveRun(updated);
      toast.info("已发送停止信号，正在保存已完成样本...");
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "停止任务失败");
    }
  };

  const handleDeleteRun = async (runId: string) => {
    try {
      await deleteBatchEvalRun(runId);
      if (activeRun?.run_id === runId) {
        setActiveRun(null);
        setResultsResp(null);
      }
      toast.success("已删除该批量评测记录");
      void loadRuns(true);
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "删除失败");
    }
  };

  const jumpToDrilldown = (opts: {
    status?: ResultStatusFilter;
    scene?: string;
    expected?: string;
    final?: string;
  }) => {
    setStatusFilter(opts.status ?? "wrong");
    setSceneFilter(opts.scene ?? "all");
    setExpectedFilter(opts.expected ?? "all");
    setFinalFilter(opts.final ?? "all");
    setSearchText("");
    setPageOffset(0);
    setExpandedRowId(null);
    setReportTab("details");
  };

  const coreDatasets = useMemo(
    () => datasets.filter((d) => d.category === "core"),
    [datasets],
  );
  const sceneDatasets = useMemo(
    () => datasets.filter((d) => d.category === "scene"),
    [datasets],
  );

  const isRunning = activeRun?.status === "running";
  const progressPct =
    activeRun && activeRun.total > 0
      ? Math.min(100, (activeRun.done / activeRun.total) * 100)
      : 0;
  const metrics = activeRun?.metrics;

  return (
    <div className="flex flex-col gap-5">
      {/* 1. Compact Config & Launch Card */}
      <div className="bg-card rounded-xl border p-4">
        <div className="grid grid-cols-1 gap-4 lg:grid-cols-12">
          {/* Source & Dataset Picker */}
          <div className="space-y-2.5 lg:col-span-5">
            <div className="flex items-center justify-between">
              <span className="text-xs font-semibold">1. 选择测试数据集</span>
              <div className="bg-muted/70 flex rounded-md p-0.5 text-[11px]">
                <button
                  type="button"
                  onClick={() => setSourceType("server")}
                  className={cn(
                    "flex items-center gap-1 rounded px-2 py-0.5 font-medium transition-colors",
                    sourceType === "server"
                      ? "bg-background text-foreground shadow-xs"
                      : "text-muted-foreground hover:text-foreground",
                  )}
                >
                  <DatabaseIcon className="size-3" />
                  内置数据集
                </button>
                <button
                  type="button"
                  onClick={() => setSourceType("upload")}
                  className={cn(
                    "flex items-center gap-1 rounded px-2 py-0.5 font-medium transition-colors",
                    sourceType === "upload"
                      ? "bg-background text-foreground shadow-xs"
                      : "text-muted-foreground hover:text-foreground",
                  )}
                >
                  <FileUpIcon className="size-3" />
                  上传 JSONL
                </button>
              </div>
            </div>

            {sourceType === "server" ? (
              <div className="space-y-1.5">
                <Select value={datasetId} onValueChange={setDatasetId}>
                  <SelectTrigger className="h-9 text-xs">
                    <SelectValue placeholder="选择服务器内置评测数据集..." />
                  </SelectTrigger>
                  <SelectContent className="max-h-80">
                    <SelectGroup>
                      <SelectLabel className="text-muted-foreground text-[11px]">
                        核心全量与回归评测集
                      </SelectLabel>
                      {coreDatasets.map((d) => (
                        <SelectItem key={d.id} value={d.id} className="text-xs">
                          {d.name}
                        </SelectItem>
                      ))}
                    </SelectGroup>
                    <SelectGroup>
                      <SelectLabel className="text-muted-foreground text-[11px]">
                        单场景全量集（每场景 500 条）
                      </SelectLabel>
                      {sceneDatasets.map((d) => (
                        <SelectItem key={d.id} value={d.id} className="text-xs">
                          {d.name}
                        </SelectItem>
                      ))}
                    </SelectGroup>
                  </SelectContent>
                </Select>
                {selectedDataset && (
                  <p className="text-muted-foreground text-[11px] leading-snug">
                    {selectedDataset.description}
                  </p>
                )}
              </div>
            ) : (
              <div className="space-y-1.5">
                <input
                  ref={fileInputRef}
                  type="file"
                  accept=".jsonl,.ndjson,.txt"
                  className="hidden"
                  onChange={(e) =>
                    handleFileChange(e.target.files?.[0] ?? null)
                  }
                />
                <div className="flex items-center gap-2">
                  <Button
                    type="button"
                    size="sm"
                    variant="outline"
                    className="h-9 flex-1 justify-start text-xs"
                    onClick={() => fileInputRef.current?.click()}
                  >
                    <FileUpIcon className="mr-2 size-3.5" />
                    {uploadedName
                      ? `${uploadedName}（${uploadedRowsCount} 条）`
                      : "点击选择本地 .jsonl 文件..."}
                  </Button>
                </div>
                <p className="text-muted-foreground text-[11px]">
                  每行一条 JSON，支持{" "}
                  <code className="font-mono">content</code>、
                  <code className="font-mono">gate</code>、
                  <code className="font-mono">data_type</code> 与可选标注字段{" "}
                  <code className="font-mono">final_violation_type</code> /{" "}
                  <code className="font-mono">expected</code>。
                </p>
              </div>
            )}
          </div>

          {/* Mode + Scope */}
          <div className="space-y-2.5 lg:col-span-4">
            <span className="text-xs font-semibold">2. 评测模式与规模</span>
            <div className="bg-muted/70 grid grid-cols-2 gap-1 rounded-lg p-1">
              <button
                type="button"
                onClick={() => setMode("offline")}
                className={cn(
                  "flex items-center justify-center gap-1.5 rounded-md py-1.5 text-xs font-medium transition-all",
                  mode === "offline"
                    ? "bg-background text-foreground shadow-xs"
                    : "text-muted-foreground hover:text-foreground",
                )}
              >
                <CpuIcon className="size-3.5 text-sky-600" />
                纯离线高速
              </button>
              <button
                type="button"
                onClick={() => setMode("llm_cascade")}
                className={cn(
                  "flex items-center justify-center gap-1.5 rounded-md py-1.5 text-xs font-medium transition-all",
                  mode === "llm_cascade"
                    ? "bg-background text-foreground shadow-xs"
                    : "text-muted-foreground hover:text-foreground",
                )}
              >
                <SparklesIcon className="size-3.5 text-violet-600" />
                离线 + LLM 复判
              </button>
            </div>

            <div className="grid grid-cols-2 gap-2">
              <Select value={limitChoice} onValueChange={setLimitChoice}>
                <SelectTrigger className="h-8 text-xs">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="0">全量运行（不截断）</SelectItem>
                  <SelectItem value="50">前 50 条（极速冒烟）</SelectItem>
                  <SelectItem value="200">分层抽样 200 条</SelectItem>
                  <SelectItem value="500">分层抽样 500 条</SelectItem>
                  <SelectItem value="1000">分层抽样 1,000 条</SelectItem>
                </SelectContent>
              </Select>

              {mode === "llm_cascade" ? (
                <Select value={concurrency} onValueChange={setConcurrency}>
                  <SelectTrigger className="h-8 text-xs">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="4">LLM 并发 4</SelectItem>
                    <SelectItem value="8">LLM 并发 8（推荐）</SelectItem>
                    <SelectItem value="12">LLM 并发 12</SelectItem>
                    <SelectItem value="16">LLM 并发 16</SelectItem>
                  </SelectContent>
                </Select>
              ) : (
                <div className="text-muted-foreground bg-muted/40 flex h-8 items-center justify-center rounded-md border px-2 font-mono text-[11px]">
                  预计 ~{Math.max(1, Math.round(effectiveTotalRows * 0.011))}s · 0 Token
                </div>
              )}
            </div>

            {mode === "llm_cascade" && (
              <div className="flex flex-wrap items-center gap-2">
                <Select value={modelName} onValueChange={setModelName}>
                  <SelectTrigger className="h-7 flex-1 text-[11px]">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    {(meta?.available_models ?? []).map((m) => (
                      <SelectItem key={m.name} value={m.name}>
                        {m.display_name} ({m.name})
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
                <label className="flex cursor-pointer items-center gap-1.5 text-[11px]">
                  <Switch checked={forceLlm} onCheckedChange={setForceLlm} />
                  <span className="text-muted-foreground">强制调 LLM</span>
                </label>
              </div>
            )}
          </div>

          {/* Launch Button & Cost Estimate */}
          <div className="flex flex-col justify-between gap-2 lg:col-span-3">
            <span className="text-xs font-semibold">3. 启动与控制</span>
            <div className="bg-muted/35 rounded-lg border px-3 py-2 text-[11px] leading-relaxed">
              <div>
                待评测样本：
                <strong className="font-mono">
                  {effectiveTotalRows.toLocaleString()}
                </strong>{" "}
                条
              </div>
              {mode === "llm_cascade" ? (
                <div className="text-violet-700 dark:text-violet-300">
                  预计触发 LLM 约{" "}
                  <strong className="font-mono">
                    {Math.round(
                      effectiveTotalRows * (forceLlm ? 1 : 0.36),
                    ).toLocaleString()}
                  </strong>{" "}
                  次，可随时点击停止保留已完成结果。
                </div>
              ) : (
                <div className="text-muted-foreground">
                  纯本地离线运行，零外部 API 费用。
                </div>
              )}
            </div>

            {isRunning ? (
              <Button
                type="button"
                variant="destructive"
                className="w-full font-medium"
                onClick={() => void handleCancelRun()}
              >
                <SquareIcon className="mr-2 size-4" />
                停止当前评测（保留已跑数据）
              </Button>
            ) : (
              <Button
                type="button"
                className={cn(
                  "w-full font-medium",
                  mode === "llm_cascade" &&
                    "bg-violet-600 text-white hover:bg-violet-700",
                )}
                disabled={starting || effectiveTotalRows <= 0}
                onClick={() => void handleStartRun()}
              >
                {starting ? (
                  <>
                    <RefreshCwIcon className="mr-2 size-4 animate-spin" />
                    正在启动评测...
                  </>
                ) : (
                  <>
                    <PlayIcon className="mr-2 size-4" />
                    开始{Number(limitChoice) === 0 ? "全量" : "批量"}评测（
                    {effectiveTotalRows.toLocaleString()} 条）
                  </>
                )}
              </Button>
            )}
          </div>
        </div>
      </div>

      {/* 2. Active Run Progress + Live KPI Cards */}
      {activeRun ? (
        <div className="bg-card space-y-4 rounded-xl border p-4">
          <div className="flex flex-wrap items-center justify-between gap-3">
            <div className="flex flex-wrap items-center gap-2">
              {statusBadge(activeRun.status)}
              <span className="text-sm font-semibold">
                {activeRun.dataset_name}
              </span>
              <Badge variant="outline" className="text-[11px]">
                {activeRun.mode === "llm_cascade"
                  ? `离线 + LLM (${activeRun.model_name})`
                  : "纯离线模式"}
              </Badge>
              <span className="text-muted-foreground font-mono text-[11px]">
                {activeRun.run_id}
              </span>
            </div>

            <div className="flex flex-wrap items-center gap-2">
              <a
                href={getBatchExportUrl(activeRun.run_id, "csv", false)}
                download
              >
                <Button size="sm" variant="outline" className="h-7 text-[11px]">
                  <DownloadIcon className="mr-1 size-3" />
                  导出全量 CSV
                </Button>
              </a>
              <a
                href={getBatchExportUrl(activeRun.run_id, "csv", true)}
                download
              >
                <Button
                  size="sm"
                  variant="outline"
                  className="h-7 text-[11px] text-red-600 hover:text-red-700"
                >
                  <DownloadIcon className="mr-1 size-3" />
                  导出错判 CSV
                </Button>
              </a>
              <a
                href={getBatchExportUrl(activeRun.run_id, "jsonl", false)}
                download
              >
                <Button size="sm" variant="outline" className="h-7 text-[11px]">
                  <DownloadIcon className="mr-1 size-3" />
                  导出 JSONL
                </Button>
              </a>
            </div>
          </div>

          {/* Progress Bar */}
          <div className="space-y-1.5">
            <div className="flex flex-wrap items-center justify-between text-xs">
              <span className="font-mono">
                进度：<strong>{activeRun.done.toLocaleString()}</strong> /{" "}
                {activeRun.total.toLocaleString()} 条（{progressPct.toFixed(1)}
                %）
              </span>
              <span className="text-muted-foreground font-mono text-[11px]">
                已耗时 {formatDuration(activeRun.elapsed_sec)} · 速率{" "}
                {activeRun.throughput_rps.toFixed(1)} 条/秒
                {activeRun.status === "running" && activeRun.eta_sec !== null
                  ? ` · 预计剩余 ${formatDuration(activeRun.eta_sec)}`
                  : ""}
              </span>
            </div>
            <div className="bg-muted h-2.5 w-full overflow-hidden rounded-full">
              <div
                className={cn(
                  "h-full rounded-full transition-all duration-300",
                  activeRun.status === "failed"
                    ? "bg-red-500"
                    : activeRun.status === "completed"
                      ? "bg-emerald-500"
                      : activeRun.mode === "llm_cascade"
                        ? "bg-violet-500"
                        : "bg-sky-500",
                )}
                style={{ width: `${Math.max(1, progressPct)}%` }}
              />
            </div>
            {activeRun.error && (
              <div className="rounded-md border border-red-500/40 bg-red-500/10 px-3 py-2 text-xs text-red-700 dark:text-red-300">
                异常信息：{activeRun.error}
              </div>
            )}
          </div>

          {/* 5 Core KPI Cards */}
          {metrics && (
            <div className="grid grid-cols-2 gap-3 sm:grid-cols-3 lg:grid-cols-5">
              <div className="bg-muted/25 rounded-lg border p-3">
                <div className="text-muted-foreground text-[11px]">
                  最终准确率 (Exact Acc)
                </div>
                <div className="mt-1 font-mono text-2xl font-bold text-emerald-600 dark:text-emerald-400">
                  {formatPct(metrics.exact_accuracy)}
                </div>
                {activeRun.mode === "llm_cascade" &&
                  metrics.offline_accuracy !== null &&
                  metrics.exact_accuracy !== null && (
                    <div className="text-muted-foreground mt-0.5 font-mono text-[11px]">
                      离线 {formatPct(metrics.offline_accuracy)} (
                      {metrics.exact_accuracy >= metrics.offline_accuracy
                        ? "+"
                        : ""}
                      {(
                        (metrics.exact_accuracy - metrics.offline_accuracy) *
                        100
                      ).toFixed(2)}
                      %)
                    </div>
                  )}
              </div>

              <div className="bg-muted/25 rounded-lg border p-3">
                <div className="text-muted-foreground text-[11px]">
                  10 类违规 Macro F1
                </div>
                <div className="mt-1 font-mono text-2xl font-bold text-sky-600 dark:text-sky-400">
                  {formatPct(metrics.macro_f1)}
                </div>
                <div className="text-muted-foreground mt-0.5 text-[11px]">
                  已标注 {metrics.labeled_count.toLocaleString()} 条
                </div>
              </div>

              <button
                type="button"
                onClick={() => jumpToDrilldown({ status: "wrong" })}
                className="bg-muted/25 hover:bg-muted/50 rounded-lg border p-3 text-left transition-colors"
                title="点击直接查看所有错判样本明细"
              >
                <div className="text-muted-foreground flex items-center justify-between text-[11px]">
                  <span>正确 / 错判（点击看错判）</span>
                  <ExternalLinkIcon className="size-3" />
                </div>
                <div className="mt-1 font-mono text-2xl font-bold">
                  <span className="text-emerald-600 dark:text-emerald-400">
                    {metrics.correct_count.toLocaleString()}
                  </span>
                  <span className="text-muted-foreground mx-1 text-base font-normal">
                    /
                  </span>
                  <span className="text-red-600 dark:text-red-400">
                    {metrics.wrong_count.toLocaleString()}
                  </span>
                </div>
                <div className="text-muted-foreground mt-0.5 text-[11px]">
                  检出违规 {metrics.violation_count.toLocaleString()} · 放行{" "}
                  {metrics.pass_count.toLocaleString()}
                </div>
              </button>

              <button
                type="button"
                onClick={() => jumpToDrilldown({ status: "llm_overridden" })}
                className="bg-muted/25 hover:bg-muted/50 rounded-lg border p-3 text-left transition-colors"
                title="点击直接查看 LLM 改判样本"
              >
                <div className="text-muted-foreground text-[11px]">
                  LLM 触发 / 改判
                </div>
                <div className="mt-1 font-mono text-2xl font-bold text-violet-600 dark:text-violet-400">
                  {metrics.llm_called_count.toLocaleString()}
                  <span className="text-muted-foreground mx-1 text-base font-normal">
                    /
                  </span>
                  {metrics.llm_overridden_count.toLocaleString()}
                </div>
                <div className="text-muted-foreground mt-0.5 font-mono text-[11px]">
                  触发率 {(metrics.llm_trigger_rate * 100).toFixed(1)}%
                </div>
              </button>

              <div className="bg-muted/25 rounded-lg border p-3">
                <div className="text-muted-foreground text-[11px]">
                  单条均耗 / 累计 Token
                </div>
                <div className="mt-1 font-mono text-lg font-bold">
                  {metrics.avg_total_ms.toFixed(1)} ms
                </div>
                <div className="text-muted-foreground mt-0.5 font-mono text-[11px]">
                  离线 {metrics.avg_offline_ms.toFixed(1)}ms ·{" "}
                  {metrics.total_tokens.toLocaleString()} tok
                </div>
              </div>
            </div>
          )}

          {/* 3. Report & Drilldown Sub-tabs */}
          <Tabs value={reportTab} onValueChange={setReportTab}>
            <TabsList>
              <TabsTrigger value="summary" className="gap-1.5 text-xs">
                <BarChart3Icon className="size-3.5" />
                分场景与分类型报表
              </TabsTrigger>
              <TabsTrigger value="details" className="gap-1.5 text-xs">
                <TableIcon className="size-3.5" />
                样本明细与错判下钻
                {metrics && metrics.wrong_count > 0 && (
                  <Badge
                    variant="destructive"
                    className="ml-1 h-4 px-1 font-mono text-[10px]"
                  >
                    错 {metrics.wrong_count}
                  </Badge>
                )}
              </TabsTrigger>
              <TabsTrigger value="history" className="gap-1.5 text-xs">
                <HistoryIcon className="size-3.5" />
                历史批量任务 ({runs.length})
              </TabsTrigger>
            </TabsList>

            {/* Tab 1: Per-Scene + Per-Type + Top Confusions */}
            <TabsContent value="summary" className="mt-4 space-y-4">
              {metrics && (
                <>
                  <div className="grid grid-cols-1 gap-4 xl:grid-cols-2">
                    {/* Per-Scene Table */}
                    <div className="rounded-lg border">
                      <div className="bg-muted/35 flex items-center justify-between border-b px-3.5 py-2.5 text-xs font-semibold">
                        <span>按业务场景准确率（点击场景查看错判）</span>
                        <span className="text-muted-foreground font-normal">
                          共 {metrics.per_scene.length} 类场景
                        </span>
                      </div>
                      <div className="overflow-x-auto">
                        <table className="w-full text-left text-xs">
                          <thead>
                            <tr className="text-muted-foreground border-b bg-muted/20">
                              <th className="px-3 py-2">业务场景</th>
                              <th className="px-3 py-2 text-right">样本</th>
                              <th className="px-3 py-2 text-right">错判</th>
                              <th className="w-40 px-3 py-2">准确率</th>
                            </tr>
                          </thead>
                          <tbody className="divide-y">
                            {metrics.per_scene.map((sc) => {
                              const pct = (sc.accuracy ?? 0) * 100;
                              return (
                                <tr
                                  key={sc.code}
                                  className="hover:bg-muted/35 cursor-pointer transition-colors"
                                  onClick={() =>
                                    jumpToDrilldown({
                                      status: sc.wrong > 0 ? "wrong" : "all",
                                      scene: sc.code,
                                    })
                                  }
                                >
                                  <td className="px-3 py-2 font-medium">
                                    {sc.label}
                                    <span className="text-muted-foreground ml-1.5 font-mono text-[10px] font-normal">
                                      {sc.code}
                                    </span>
                                  </td>
                                  <td className="px-3 py-2 text-right font-mono">
                                    {sc.total}
                                  </td>
                                  <td className="px-3 py-2 text-right font-mono text-red-600 dark:text-red-400">
                                    {sc.wrong}
                                  </td>
                                  <td className="px-3 py-2">
                                    <div className="flex items-center gap-2">
                                      <div className="bg-muted h-1.5 flex-1 overflow-hidden rounded-full">
                                        <div
                                          className={cn(
                                            "h-full rounded-full",
                                            pct >= 90
                                              ? "bg-emerald-500"
                                              : pct >= 85
                                                ? "bg-sky-500"
                                                : "bg-amber-500",
                                          )}
                                          style={{
                                            width: `${Math.min(100, pct)}%`,
                                          }}
                                        />
                                      </div>
                                      <span className="w-12 text-right font-mono font-semibold">
                                        {formatPct(sc.accuracy)}
                                      </span>
                                    </div>
                                  </td>
                                </tr>
                              );
                            })}
                          </tbody>
                        </table>
                      </div>
                    </div>

                    {/* Per-Violation-Type Precision/Recall/F1 */}
                    <div className="rounded-lg border">
                      <div className="bg-muted/35 flex items-center justify-between border-b px-3.5 py-2.5 text-xs font-semibold">
                        <span>按违规类型 P / R / F1（点击查看错判）</span>
                        <span className="text-muted-foreground font-mono font-normal">
                          Macro F1: {formatPct(metrics.macro_f1)}
                        </span>
                      </div>
                      <div className="overflow-x-auto">
                        <table className="w-full text-left text-xs">
                          <thead>
                            <tr className="text-muted-foreground border-b bg-muted/20">
                              <th className="px-3 py-2">违规类别</th>
                              <th className="px-2 py-2 text-right">样本</th>
                              <th className="px-2 py-2 text-right">精确率 P</th>
                              <th className="px-2 py-2 text-right">召回率 R</th>
                              <th className="px-3 py-2 text-right">F1</th>
                            </tr>
                          </thead>
                          <tbody className="divide-y">
                            {metrics.per_type.map((vt) => {
                              const f1Pct = vt.f1 * 100;
                              return (
                                <tr
                                  key={vt.code}
                                  className="hover:bg-muted/35 cursor-pointer transition-colors"
                                  onClick={() =>
                                    jumpToDrilldown({
                                      status: "wrong",
                                      expected: vt.code,
                                    })
                                  }
                                >
                                  <td className="px-3 py-2">
                                    <Badge
                                      variant="outline"
                                      className={cn(
                                        "text-[11px]",
                                        labelBadgeClass(vt.code),
                                      )}
                                    >
                                      {vt.label}
                                    </Badge>
                                  </td>
                                  <td className="px-2 py-2 text-right font-mono">
                                    {vt.support}
                                  </td>
                                  <td className="px-2 py-2 text-right font-mono">
                                    {(vt.precision * 100).toFixed(1)}%
                                  </td>
                                  <td className="px-2 py-2 text-right font-mono">
                                    {(vt.recall * 100).toFixed(1)}%
                                  </td>
                                  <td
                                    className={cn(
                                      "px-3 py-2 text-right font-mono font-semibold",
                                      f1Pct >= 90
                                        ? "text-emerald-600 dark:text-emerald-400"
                                        : f1Pct >= 85
                                          ? "text-sky-600 dark:text-sky-400"
                                          : "text-amber-600 dark:text-amber-400",
                                    )}
                                  >
                                    {f1Pct.toFixed(1)}%
                                  </td>
                                </tr>
                              );
                            })}
                          </tbody>
                        </table>
                      </div>
                    </div>
                  </div>

                  {/* Top Confusion Pairs */}
                  {metrics.confusion_top.length > 0 && (
                    <div className="rounded-lg border p-3.5">
                      <div className="mb-2.5 flex items-center gap-2 text-xs font-semibold">
                        <AlertTriangleIcon className="size-3.5 text-amber-600" />
                        <span>高频误判模式 Top-{metrics.confusion_top.length}（点击筛选对应样本）</span>
                      </div>
                      <div className="flex flex-wrap gap-2">
                        {metrics.confusion_top.map((pair) => (
                          <button
                            key={`${pair.expected}->${pair.predicted}`}
                            type="button"
                            onClick={() =>
                              jumpToDrilldown({
                                status: "wrong",
                                expected: pair.expected,
                                final: pair.predicted,
                              })
                            }
                            className="bg-muted/35 hover:bg-muted flex items-center gap-1.5 rounded-md border px-2.5 py-1.5 text-xs transition-colors"
                          >
                            <span className="font-medium">
                              {pair.expected_zh}
                            </span>
                            <ArrowRightIcon className="text-muted-foreground size-3" />
                            <span className="font-medium text-red-600 dark:text-red-400">
                              {pair.predicted_zh}
                            </span>
                            <Badge
                              variant="secondary"
                              className="ml-1 font-mono text-[10px]"
                            >
                              {pair.count} 条
                            </Badge>
                          </button>
                        ))}
                      </div>
                    </div>
                  )}
                </>
              )}
            </TabsContent>

            {/* Tab 2: Per-Row Drilldown & Error Cases */}
            <TabsContent value="details" className="mt-4 space-y-3">
              {/* Filter Bar */}
              <div className="bg-muted/25 flex flex-wrap items-center gap-2 rounded-lg border p-2.5">
                <div className="bg-background flex flex-wrap items-center gap-1 rounded-md border p-0.5 text-[11px]">
                  {(
                    [
                      ["all", "全部"],
                      ["wrong", "仅看错判"],
                      ["llm_overridden", "LLM 改判"],
                      ["llm_called", "触发 LLM"],
                      ["violation", "检出违规"],
                    ] as Array<[ResultStatusFilter, string]>
                  ).map(([val, lbl]) => (
                    <button
                      key={val}
                      type="button"
                      onClick={() => {
                        setStatusFilter(val);
                        setPageOffset(0);
                      }}
                      className={cn(
                        "rounded px-2 py-1 font-medium transition-colors",
                        statusFilter === val
                          ? val === "wrong"
                            ? "bg-red-600 text-white"
                            : "bg-primary text-primary-foreground"
                          : "text-muted-foreground hover:text-foreground",
                      )}
                    >
                      {lbl}
                    </button>
                  ))}
                </div>

                <Select
                  value={sceneFilter}
                  onValueChange={(v) => {
                    setSceneFilter(v);
                    setPageOffset(0);
                  }}
                >
                  <SelectTrigger className="bg-background h-8 w-[145px] text-xs">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="all">全部场景</SelectItem>
                    {(meta?.data_types ?? [])
                      .filter((d) => d.code !== "auto")
                      .map((d) => (
                        <SelectItem key={d.code} value={d.code}>
                          {d.label}
                        </SelectItem>
                      ))}
                  </SelectContent>
                </Select>

                <Select
                  value={expectedFilter}
                  onValueChange={(v) => {
                    setExpectedFilter(v);
                    setPageOffset(0);
                  }}
                >
                  <SelectTrigger className="bg-background h-8 w-[145px] text-xs">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="all">全部预期标签</SelectItem>
                    {(meta?.violation_types ?? []).map((vt) => (
                      <SelectItem key={vt.code} value={vt.code}>
                        预期：{vt.label}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>

                <Select
                  value={finalFilter}
                  onValueChange={(v) => {
                    setFinalFilter(v);
                    setPageOffset(0);
                  }}
                >
                  <SelectTrigger className="bg-background h-8 w-[145px] text-xs">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="all">全部最终判定</SelectItem>
                    {(meta?.violation_types ?? []).map((vt) => (
                      <SelectItem key={vt.code} value={vt.code}>
                        判定：{vt.label}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>

                <div className="relative min-w-[180px] flex-1">
                  <SearchIcon className="text-muted-foreground absolute top-1/2 left-2.5 size-3.5 -translate-y-1/2" />
                  <Input
                    value={searchText}
                    onChange={(e) => {
                      setSearchText(e.target.value);
                      setPageOffset(0);
                    }}
                    placeholder="搜索样本ID / 文本 / 复判理由..."
                    className="bg-background h-8 pl-8 text-xs"
                  />
                </div>

                <Button
                  type="button"
                  size="sm"
                  variant="outline"
                  className="h-8 text-xs"
                  disabled={resultsLoading}
                  onClick={() => void loadResults()}
                >
                  <RefreshCwIcon
                    className={cn("size-3.5", resultsLoading && "animate-spin")}
                  />
                </Button>
              </div>

              {/* Paginated Table */}
              <div className="overflow-x-auto rounded-lg border">
                {!resultsResp || resultsResp.items.length === 0 ? (
                  <div className="text-muted-foreground py-10 text-center text-xs">
                    {resultsLoading
                      ? "正在加载样本明细..."
                      : "当前筛选条件下暂无样本记录"}
                  </div>
                ) : (
                  <table className="w-full border-collapse text-left text-xs">
                    <thead>
                      <tr className="bg-muted/40 text-muted-foreground border-b font-medium">
                        <th className="w-8 px-2 py-2" />
                        <th className="whitespace-nowrap px-2.5 py-2">#</th>
                        <th className="whitespace-nowrap px-2.5 py-2">
                          闸门 / 场景
                        </th>
                        <th className="min-w-[240px] px-2.5 py-2">内容摘要</th>
                        <th className="whitespace-nowrap px-2.5 py-2">
                          预期标签
                        </th>
                        <th className="whitespace-nowrap px-2.5 py-2">
                          最终判定
                        </th>
                        <th className="whitespace-nowrap px-2.5 py-2">核对</th>
                        <th className="whitespace-nowrap px-2.5 py-2 text-right">
                          耗时 / Token
                        </th>
                        <th className="whitespace-nowrap px-2.5 py-2 text-right">
                          操作
                        </th>
                      </tr>
                    </thead>
                    <tbody className="divide-y">
                      {resultsResp.items.map((row: BatchEvalResultRow) => {
                        const expanded = expandedRowId === row.log_id;
                        return (
                          <Fragment key={row.log_id}>
                            <tr
                              className={cn(
                                "hover:bg-muted/35 cursor-pointer transition-colors",
                                expanded && "bg-muted/30",
                                row.correct === false &&
                                  "bg-red-500/[0.03] hover:bg-red-500/[0.07]",
                              )}
                              onClick={() =>
                                setExpandedRowId(expanded ? null : row.log_id)
                              }
                            >
                              <td className="px-2 py-2 text-center">
                                {expanded ? (
                                  <ChevronDownIcon className="text-muted-foreground size-4" />
                                ) : (
                                  <ChevronRightIcon className="text-muted-foreground size-4" />
                                )}
                              </td>
                              <td className="text-muted-foreground whitespace-nowrap px-2.5 py-2 font-mono text-[11px]">
                                {row.index}
                              </td>
                              <td className="whitespace-nowrap px-2.5 py-2">
                                <div className="font-mono text-[11px] font-medium">
                                  {row.gate}
                                </div>
                                <div className="text-muted-foreground text-[11px]">
                                  {dataTypeMap.get(row.data_type) ??
                                    row.data_type}
                                </div>
                              </td>
                              <td className="max-w-[340px] px-2.5 py-2">
                                <div className="text-muted-foreground font-mono text-[10px]">
                                  {row.sample_id}
                                </div>
                                <div className="line-clamp-2 break-all text-xs leading-snug">
                                  {row.input_preview}
                                </div>
                              </td>
                              <td className="whitespace-nowrap px-2.5 py-2">
                                {row.expected_label ? (
                                  <Badge
                                    variant="outline"
                                    className={cn(
                                      "text-[11px]",
                                      labelBadgeClass(row.expected_label),
                                    )}
                                  >
                                    {row.expected_label_zh ??
                                      row.expected_label}
                                  </Badge>
                                ) : (
                                  <span className="text-muted-foreground">
                                    未标注
                                  </span>
                                )}
                              </td>
                              <td className="whitespace-nowrap px-2.5 py-2">
                                <div className="flex flex-wrap items-center gap-1">
                                  <Badge
                                    variant="outline"
                                    className={cn(
                                      "text-[11px]",
                                      labelBadgeClass(row.final_label),
                                    )}
                                  >
                                    {row.final_label_zh}
                                  </Badge>
                                  {row.llm_overridden && (
                                    <span className="rounded bg-violet-600 px-1.5 py-0.5 text-[10px] text-white">
                                      离线:{row.offline_label_zh} → 改判
                                    </span>
                                  )}
                                </div>
                              </td>
                              <td className="whitespace-nowrap px-2.5 py-2">
                                {row.correct === true ? (
                                  <span className="inline-flex items-center gap-1 font-medium text-emerald-600 dark:text-emerald-400">
                                    <CheckCircle2Icon className="size-3.5" />
                                    正确
                                  </span>
                                ) : row.correct === false ? (
                                  <span className="inline-flex items-center gap-1 font-medium text-red-600 dark:text-red-400">
                                    <XCircleIcon className="size-3.5" />
                                    错判
                                  </span>
                                ) : (
                                  <span className="text-muted-foreground">
                                    —
                                  </span>
                                )}
                              </td>
                              <td className="whitespace-nowrap px-2.5 py-2 text-right font-mono text-[11px]">
                                <div>{row.total_ms.toFixed(1)} ms</div>
                                {row.llm_called && (
                                  <div className="text-violet-600 dark:text-violet-400">
                                    {row.llm_tokens.toLocaleString()} tok
                                  </div>
                                )}
                              </td>
                              <td
                                className="whitespace-nowrap px-2.5 py-2 text-right"
                                onClick={(e) => e.stopPropagation()}
                              >
                                <Button
                                  type="button"
                                  size="sm"
                                  variant="ghost"
                                  className="h-7 px-2 text-[11px]"
                                  onClick={() => onInspectInSingle(row)}
                                >
                                  单条调试
                                </Button>
                              </td>
                            </tr>

                            {expanded && (
                              <tr className="bg-muted/15">
                                <td colSpan={9} className="p-4">
                                  <div className="grid grid-cols-1 gap-4 lg:grid-cols-12">
                                    <div className="space-y-1.5 lg:col-span-5">
                                      <div className="text-muted-foreground text-[11px] font-semibold">
                                        样本原始载荷（{row.sample_id}）
                                      </div>
                                      <pre className="bg-background max-h-[320px] overflow-auto rounded-lg border p-3 font-mono text-[11px] leading-relaxed whitespace-pre-wrap break-all">
                                        {row.input_content || row.input_preview}
                                      </pre>
                                    </div>
                                    <div className="lg:col-span-7">
                                      <ExecutionLogTerminal
                                        record={row}
                                        dataTypeMap={dataTypeMap}
                                        maxHeightClass="max-h-[320px]"
                                      />
                                    </div>
                                  </div>
                                </td>
                              </tr>
                            )}
                          </Fragment>
                        );
                      })}
                    </tbody>
                  </table>
                )}
              </div>

              {/* Pagination Footer */}
              {resultsResp && resultsResp.total > pageSize && (
                <div className="flex items-center justify-between text-xs">
                  <span className="text-muted-foreground">
                    共筛选出{" "}
                    <strong className="text-foreground font-mono">
                      {resultsResp.total.toLocaleString()}
                    </strong>{" "}
                    条 · 当前第 {pageOffset + 1} -{" "}
                    {Math.min(pageOffset + pageSize, resultsResp.total)} 条
                  </span>
                  <div className="flex items-center gap-2">
                    <Button
                      type="button"
                      size="sm"
                      variant="outline"
                      className="h-7 text-xs"
                      disabled={pageOffset === 0}
                      onClick={() =>
                        setPageOffset(Math.max(0, pageOffset - pageSize))
                      }
                    >
                      <ChevronLeftIcon className="mr-1 size-3.5" />
                      上一页
                    </Button>
                    <Button
                      type="button"
                      size="sm"
                      variant="outline"
                      className="h-7 text-xs"
                      disabled={pageOffset + pageSize >= resultsResp.total}
                      onClick={() => setPageOffset(pageOffset + pageSize)}
                    >
                      下一页
                      <ChevronRightIcon className="ml-1 size-3.5" />
                    </Button>
                  </div>
                </div>
              )}
            </TabsContent>

            {/* Tab 3: Historical Batch Runs */}
            <TabsContent value="history" className="mt-4">
              {runs.length === 0 ? (
                <div className="text-muted-foreground rounded-lg border border-dashed py-10 text-center text-xs">
                  暂无历史批量评测记录
                </div>
              ) : (
                <div className="overflow-x-auto rounded-lg border">
                  <table className="w-full text-left text-xs">
                    <thead>
                      <tr className="bg-muted/40 text-muted-foreground border-b">
                        <th className="px-3 py-2">创建时间</th>
                        <th className="px-3 py-2">数据集</th>
                        <th className="px-3 py-2">模式</th>
                        <th className="px-3 py-2">状态</th>
                        <th className="px-3 py-2 text-right">进度</th>
                        <th className="px-3 py-2 text-right">准确率</th>
                        <th className="px-3 py-2 text-right">Macro F1</th>
                        <th className="px-3 py-2 text-right">操作</th>
                      </tr>
                    </thead>
                    <tbody className="divide-y">
                      {runs.map((r) => (
                        <tr
                          key={r.run_id}
                          className={cn(
                            "hover:bg-muted/35 cursor-pointer transition-colors",
                            activeRun.run_id === r.run_id && "bg-primary/5",
                          )}
                          onClick={() => {
                            setActiveRun(r);
                            setReportTab("summary");
                            setPageOffset(0);
                          }}
                        >
                          <td className="text-muted-foreground whitespace-nowrap px-3 py-2 font-mono text-[11px]">
                            {formatTime(r.created_at)}
                          </td>
                          <td className="px-3 py-2 font-medium">
                            {r.dataset_name}
                          </td>
                          <td className="whitespace-nowrap px-3 py-2">
                            <Badge variant="secondary" className="text-[10px]">
                              {r.mode === "llm_cascade" ? "离线+LLM" : "纯离线"}
                            </Badge>
                          </td>
                          <td className="whitespace-nowrap px-3 py-2">
                            {statusBadge(r.status)}
                          </td>
                          <td className="whitespace-nowrap px-3 py-2 text-right font-mono">
                            {r.done}/{r.total}
                          </td>
                          <td className="whitespace-nowrap px-3 py-2 text-right font-mono font-semibold text-emerald-600 dark:text-emerald-400">
                            {formatPct(r.metrics.exact_accuracy)}
                          </td>
                          <td className="whitespace-nowrap px-3 py-2 text-right font-mono">
                            {formatPct(r.metrics.macro_f1)}
                          </td>
                          <td
                            className="whitespace-nowrap px-3 py-2 text-right"
                            onClick={(e) => e.stopPropagation()}
                          >
                            <div className="flex items-center justify-end gap-1">
                              <Button
                                type="button"
                                size="sm"
                                variant="ghost"
                                className="h-7 px-2 text-[11px]"
                                onClick={() => {
                                  setActiveRun(r);
                                  setReportTab("summary");
                                  setPageOffset(0);
                                }}
                              >
                                查看报表
                              </Button>
                              {r.status !== "running" && (
                                <Button
                                  type="button"
                                  size="sm"
                                  variant="ghost"
                                  className="h-7 px-2 text-[11px] text-red-600 hover:text-red-700"
                                  onClick={() => void handleDeleteRun(r.run_id)}
                                >
                                  <Trash2Icon className="size-3.5" />
                                </Button>
                              )}
                            </div>
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              )}
            </TabsContent>
          </Tabs>
        </div>
      ) : (
        <div className="bg-card flex flex-col items-center justify-center gap-3 rounded-xl border border-dashed py-14 text-center">
          <DatabaseIcon className="text-muted-foreground size-8" />
          <div className="space-y-1">
            <div className="text-sm font-semibold">
              尚未运行全量 / 批量评测任务
            </div>
            <p className="text-muted-foreground max-w-md text-xs leading-relaxed">
              上方已预置服务器全量盲测集（4,000 条）、十场景统一库（5,000
              条）、历史冻结回归集（220 条），也支持上传自定义 JSONL。点击「开始全量评测」即可实时查看进度、分场景准确率与错判执行日志。
            </p>
          </div>
        </div>
      )}
    </div>
  );
}
