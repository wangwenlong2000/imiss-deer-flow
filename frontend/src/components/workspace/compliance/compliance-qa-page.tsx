"use client";

import {
  AlertTriangleIcon,
  ArrowRightIcon,
  CheckCircle2Icon,
  CheckIcon,
  ChevronDownIcon,
  ChevronRightIcon,
  ClipboardCopyIcon,
  CpuIcon,
  DatabaseIcon,
  DownloadIcon,
  EraserIcon,
  FileCode2Icon,
  GitCompareIcon,
  HistoryIcon,
  LayersIcon,
  ListChecksIcon,
  PlayIcon,
  RefreshCwIcon,
  RotateCcwIcon,
  SearchIcon,
  ShieldAlertIcon,
  ShieldCheckIcon,
  SparklesIcon,
  SquareIcon,
  TerminalIcon,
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
import { Textarea } from "@/components/ui/textarea";
import {
  WorkspaceBody,
  WorkspaceContainer,
  WorkspaceHeader,
} from "@/components/workspace/workspace-container";
import {
  clearComplianceLogs,
  compareComplianceModes,
  getComplianceMeta,
  listComplianceLogs,
  runComplianceCheck,
  type ComplianceCheckRecord,
  type ComplianceCompareResponse,
  type ComplianceGate,
  type ComplianceLogsResponse,
  type ComplianceMetaResponse,
  type ComplianceMode,
  type QaPresetSample,
} from "@/core/compliance/qa-api";
import { cn } from "@/lib/utils";

import { ComplianceBatchPanel } from "./compliance-batch-panel";
import {
  BreakdownDetailPanel,
  ExecutionLogTerminal,
  formatAction,
  formatTime,
  isJsonText,
  labelBadgeClass,
} from "./compliance-shared";

type WorkbenchMode = ComplianceMode | "compare";

interface BatchRunItem {
  preset: QaPresetSample;
  record: ComplianceCheckRecord;
  matched: boolean;
}

const GATE_OPTIONS: Array<{
  value: ComplianceGate;
  short: string;
  label: string;
}> = [
  { value: "InputGate", short: "InputGate", label: "输入闸门 (InputGate)" },
  {
    value: "ContextGate",
    short: "ContextGate",
    label: "上下文闸门 (ContextGate)",
  },
  { value: "OutputGate", short: "OutputGate", label: "输出闸门 (OutputGate)" },
];

function presetGroupOf(expected: string): string {
  if (expected === "none") return "合规对照样例";
  if (expected === "political" || expected === "illegal_content") {
    return "红线内容与灰区对比样例";
  }
  if (
    expected === "struct_id" ||
    expected === "text_id" ||
    expected === "geo_loc" ||
    expected === "re_identify"
  ) {
    return "隐私与位置泄露样例";
  }
  return "涉密、密钥与基础设施样例";
}

export function ComplianceQaPage() {
  const topRef = useRef<HTMLDivElement>(null);
  const cancelBatchRef = useRef<boolean>(false);

  const [workspaceTab, setWorkspaceTab] = useState<"single" | "batch">(
    "single",
  );
  const [meta, setMeta] = useState<ComplianceMetaResponse | null>(null);
  const [workbenchMode, setWorkbenchMode] = useState<WorkbenchMode>("offline");
  const [gate, setGate] = useState<ComplianceGate>("InputGate");
  const [dataType, setDataType] = useState<string>("auto");
  const [modelName, setModelName] = useState<string>("qwen3.6-35b-a3b");
  const [forceLlm, setForceLlm] = useState<boolean>(false);
  const [content, setContent] = useState<string>("");

  const [selectedPresetId, setSelectedPresetId] = useState<string>("");
  const [expectedLabel, setExpectedLabel] = useState<string | null>(null);

  const [running, setRunning] = useState<boolean>(false);
  const [singleResult, setSingleResult] =
    useState<ComplianceCheckRecord | null>(null);
  const [compareResult, setCompareResult] =
    useState<ComplianceCompareResponse | null>(null);
  const [compareFocus, setCompareFocus] = useState<"llm_cascade" | "offline">(
    "llm_cascade",
  );
  const [detailTab, setDetailTab] = useState<string>("trace");
  const [jsonCopied, setJsonCopied] = useState<boolean>(false);

  // Built-in 11-preset quick regression state
  const [batchRunning, setBatchRunning] = useState<boolean>(false);
  const [batchProgress, setBatchProgress] = useState<{
    done: number;
    total: number;
  } | null>(null);
  const [batchItems, setBatchItems] = useState<BatchRunItem[]>([]);

  // Persistent audit logs state
  const [logsResp, setLogsResp] = useState<ComplianceLogsResponse | null>(null);
  const [logsLoading, setLogsLoading] = useState<boolean>(false);
  const [logModeFilter, setLogModeFilter] = useState<string>("all");
  const [logGateFilter, setLogGateFilter] = useState<string>("all");
  const [logLabelFilter, setLogLabelFilter] = useState<string>("all");
  const [logLlmOnly, setLogLlmOnly] = useState<boolean>(false);
  const [logSearch, setLogSearch] = useState<string>("");
  const [expandedLogId, setExpandedLogId] = useState<string | null>(null);

  const violationLabelMap = useMemo(() => {
    const map = new Map<string, string>();
    for (const vt of meta?.violation_types ?? []) {
      map.set(vt.code, vt.label);
    }
    return map;
  }, [meta]);

  const dataTypeMap = useMemo(() => {
    const map = new Map<string, string>([["auto", "自动识别"]]);
    for (const dt of meta?.data_types ?? []) {
      map.set(dt.code, dt.label);
    }
    return map;
  }, [meta]);

  const groupedPresets = useMemo(() => {
    const groups = new Map<string, QaPresetSample[]>();
    for (const p of meta?.presets ?? []) {
      const g = presetGroupOf(p.expected);
      const list = groups.get(g) ?? [];
      list.push(p);
      groups.set(g, list);
    }
    return Array.from(groups.entries());
  }, [meta]);

  const loadLogs = useCallback(async () => {
    setLogsLoading(true);
    try {
      const data = await listComplianceLogs({
        mode: logModeFilter,
        gate: logGateFilter,
        final_label: logLabelFilter,
        llm_called: logLlmOnly ? true : undefined,
        search: logSearch,
        limit: 100,
      });
      setLogsResp(data);
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "加载历史日志失败");
    } finally {
      setLogsLoading(false);
    }
  }, [logModeFilter, logGateFilter, logLabelFilter, logLlmOnly, logSearch]);

  useEffect(() => {
    let cancelled = false;
    getComplianceMeta()
      .then((data) => {
        if (cancelled) return;
        setMeta(data);
        if (data.default_model) {
          setModelName(data.default_model);
        }
        if (data.presets.length > 0) {
          const first = data.presets[0]!;
          setSelectedPresetId(first.id);
          setExpectedLabel(first.expected);
          setGate(first.gate);
          setDataType(first.data_type);
          setContent(first.content);
        }
      })
      .catch((err) => {
        if (!cancelled) {
          toast.error(err instanceof Error ? err.message : "初始化配置失败");
        }
      });
    return () => {
      cancelled = true;
    };
  }, []);

  useEffect(() => {
    void loadLogs();
  }, [loadLogs]);

  const applyPresetById = (presetId: string) => {
    const preset = meta?.presets.find((p) => p.id === presetId);
    if (!preset) return;
    setSelectedPresetId(preset.id);
    setExpectedLabel(preset.expected);
    setGate(preset.gate);
    setDataType(preset.data_type);
    setContent(preset.content);
    setSingleResult(null);
    setCompareResult(null);
  };

  const handleFormatJson = () => {
    try {
      const parsed = JSON.parse(content);
      setContent(JSON.stringify(parsed, null, 2));
      toast.success("已格式化 JSON");
    } catch {
      toast.info("当前内容不是合法 JSON（将按纯文本检测）");
    }
  };

  const handleExecute = useCallback(async () => {
    if (!content.trim()) {
      toast.warning("请先输入或选择一条待检测内容");
      return;
    }
    setRunning(true);
    setDetailTab("trace");
    try {
      if (workbenchMode === "compare") {
        setSingleResult(null);
        const res = await compareComplianceModes({
          gate,
          data_type: dataType,
          content,
          model_name: modelName,
          force_llm: forceLlm,
        });
        setCompareResult(res);
        setCompareFocus("llm_cascade");
        toast.success(
          res.diff.changed
            ? `对比完成（LLM 改判）：${res.diff.offline_label_zh} → ${res.diff.llm_label_zh}`
            : `对比完成（双模式一致）：${res.diff.llm_label_zh}`,
        );
      } else {
        setCompareResult(null);
        const res = await runComplianceCheck({
          mode: workbenchMode,
          gate,
          data_type: dataType,
          content,
          model_name: workbenchMode === "llm_cascade" ? modelName : undefined,
          force_llm: workbenchMode === "llm_cascade" ? forceLlm : false,
        });
        setSingleResult(res);
        toast.success(
          `检测完成：${res.final_label_zh}（${res.total_ms.toFixed(0)} ms）`,
        );
      }
      void loadLogs();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "检测执行失败");
    } finally {
      setRunning(false);
    }
  }, [content, workbenchMode, gate, dataType, modelName, forceLlm, loadLogs]);

  const handleRunBatchPresets = async () => {
    const presets = meta?.presets ?? [];
    if (presets.length === 0) return;

    const effectiveMode: ComplianceMode =
      workbenchMode === "llm_cascade" ? "llm_cascade" : "offline";
    cancelBatchRef.current = false;
    setBatchRunning(true);
    setBatchItems([]);
    setBatchProgress({ done: 0, total: presets.length });
    setCompareResult(null);

    const results: BatchRunItem[] = [];
    try {
      for (let i = 0; i < presets.length; i++) {
        if (cancelBatchRef.current) break;
        const p = presets[i]!;
        const rec = await runComplianceCheck({
          mode: effectiveMode,
          gate: p.gate,
          data_type: p.data_type,
          content: p.content,
          model_name: effectiveMode === "llm_cascade" ? modelName : undefined,
          force_llm: effectiveMode === "llm_cascade" ? forceLlm : false,
        });
        const item: BatchRunItem = {
          preset: p,
          record: rec,
          matched: rec.final_label === p.expected,
        };
        results.push(item);
        setBatchItems([...results]);
        setBatchProgress({ done: i + 1, total: presets.length });
      }
      if (results.length > 0) {
        const firstFail = results.find((x) => !x.matched) ?? results[0]!;
        setSelectedPresetId(firstFail.preset.id);
        setExpectedLabel(firstFail.preset.expected);
        setGate(firstFail.preset.gate);
        setDataType(firstFail.preset.data_type);
        setContent(firstFail.preset.content);
        setSingleResult(firstFail.record);
        const passCnt = results.filter((x) => x.matched).length;
        toast.success(
          `内置样例批量回归完成（${effectiveMode === "llm_cascade" ? "离线+LLM" : "纯离线"}）：${passCnt}/${results.length} 符合预期`,
        );
      }
      void loadLogs();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "批量回归中断");
    } finally {
      setBatchRunning(false);
    }
  };

  const handleLoadRecordToWorkbench = (item: ComplianceCheckRecord) => {
    setWorkspaceTab("single");
    setWorkbenchMode(item.mode);
    setGate(item.gate);
    setDataType(item.data_type || "auto");
    setContent(item.input_content || item.input_preview);
    setSelectedPresetId("");
    setExpectedLabel(null);
    setCompareResult(null);
    setSingleResult(item);
    setDetailTab("trace");
    setTimeout(() => {
      topRef.current?.scrollIntoView({ behavior: "smooth", block: "start" });
    }, 50);
  };

  const handleReplayFromLog = async (
    item: ComplianceCheckRecord,
    targetMode: ComplianceMode,
  ) => {
    setWorkspaceTab("single");
    setWorkbenchMode(targetMode);
    setGate(item.gate);
    setDataType(item.data_type || "auto");
    setContent(item.input_content || item.input_preview);
    setSelectedPresetId("");
    setExpectedLabel(null);
    setCompareResult(null);
    setRunning(true);
    setDetailTab("trace");
    topRef.current?.scrollIntoView({ behavior: "smooth", block: "start" });
    try {
      const res = await runComplianceCheck({
        mode: targetMode,
        gate: item.gate,
        data_type: item.data_type || "auto",
        content: item.input_content || item.input_preview,
        model_name: targetMode === "llm_cascade" ? modelName : undefined,
        force_llm: targetMode === "llm_cascade" ? forceLlm : false,
      });
      setSingleResult(res);
      toast.success(
        `已按「${targetMode === "llm_cascade" ? "离线+LLM复判" : "纯离线"}」复测：${res.final_label_zh}`,
      );
      void loadLogs();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "复测失败");
    } finally {
      setRunning(false);
    }
  };

  const handleExportLogs = () => {
    if (!logsResp || logsResp.items.length === 0) {
      toast.info("当前无可导出的日志");
      return;
    }
    const jsonl = logsResp.items.map((x) => JSON.stringify(x)).join("\n");
    const blob = new Blob([jsonl], {
      type: "application/x-ndjson;charset=utf-8",
    });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = `compliance-qa-logs-${new Date().toISOString().slice(0, 19).replace(/[:T]/g, "-")}.jsonl`;
    a.click();
    URL.revokeObjectURL(url);
    toast.success(`已导出 ${logsResp.items.length} 条检测日志 (JSONL)`);
  };

  const handleClearLogs = async () => {
    try {
      await clearComplianceLogs();
      setExpandedLogId(null);
      toast.success("已清空历史检测日志");
      void loadLogs();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "清空日志失败");
    }
  };

  const activeRecord: ComplianceCheckRecord | null = compareResult
    ? compareFocus === "llm_cascade"
      ? compareResult.llm_cascade
      : compareResult.offline
    : singleResult;

  const stats = logsResp?.stats;
  const payloadIsJson = useMemo(() => isJsonText(content), [content]);
  const expectedMatch =
    expectedLabel && activeRecord
      ? activeRecord.final_label === expectedLabel
      : null;

  const handleCopyJson = async () => {
    const raw = compareResult ?? singleResult;
    if (!raw) return;
    try {
      await navigator.clipboard.writeText(JSON.stringify(raw, null, 2));
      setJsonCopied(true);
      toast.success("已复制原始 JSON");
      setTimeout(() => setJsonCopied(false), 1800);
    } catch {
      toast.error("复制失败");
    }
  };

  return (
    <WorkspaceContainer>
      <WorkspaceHeader />
      <WorkspaceBody>
        <div className="h-full w-full overflow-y-auto">
          <div
            ref={topRef}
            className="mx-auto flex w-full max-w-[1440px] flex-col gap-4 px-5 py-5"
          >
            {/* 1. Compact Header & Top-Level Mode Switcher */}
            <div className="bg-card flex flex-wrap items-center justify-between gap-3 rounded-xl border px-4 py-3">
              <div className="flex items-center gap-3">
                <div className="bg-primary/10 text-primary flex size-9 shrink-0 items-center justify-center rounded-lg">
                  <ShieldCheckIcon className="size-5" />
                </div>
                <div>
                  <div className="flex items-center gap-2">
                    <h1 className="text-base font-semibold tracking-tight">
                      合规检测 QA 测试台
                    </h1>
                    <Badge variant="secondary" className="text-[11px] font-normal">
                      离线 / LLM 灰区复判
                    </Badge>
                  </div>
                  <p className="text-muted-foreground text-xs">
                    支持单条实时联调与全量数据集批量评测，全链路日志与错判样本可一键追溯导出。
                  </p>
                </div>
              </div>

              <div className="flex flex-wrap items-center gap-3">
                {/* Clean Top-Level Switcher: Single Debug vs Full/Batch Eval */}
                <div className="bg-muted/80 inline-flex rounded-lg p-1">
                  <button
                    type="button"
                    onClick={() => setWorkspaceTab("single")}
                    className={cn(
                      "flex items-center gap-1.5 rounded-md px-3 py-1.5 text-xs font-medium transition-all",
                      workspaceTab === "single"
                        ? "bg-background text-foreground shadow-xs"
                        : "text-muted-foreground hover:text-foreground",
                    )}
                  >
                    <TerminalIcon className="size-3.5" />
                    单条调试与日志
                  </button>
                  <button
                    type="button"
                    onClick={() => setWorkspaceTab("batch")}
                    className={cn(
                      "flex items-center gap-1.5 rounded-md px-3 py-1.5 text-xs font-medium transition-all",
                      workspaceTab === "batch"
                        ? "bg-background text-foreground shadow-xs"
                        : "text-muted-foreground hover:text-foreground",
                    )}
                  >
                    <DatabaseIcon className="size-3.5 text-sky-600" />
                    全量 / 批量评测
                  </button>
                </div>

                {meta && (
                  <div className="text-muted-foreground hidden items-center gap-2 border-l pl-3 text-xs 2xl:flex">
                    <span>
                      盲测基准：离线{" "}
                      <strong className="text-foreground font-mono">
                        {(meta.benchmark_summary.offline.accuracy * 100).toFixed(
                          2,
                        )}
                        %
                      </strong>
                    </span>
                    <span>·</span>
                    <span>
                      LLM 复判{" "}
                      <strong className="text-violet-600 font-mono dark:text-violet-400">
                        {(
                          meta.benchmark_summary.llm_cascade.accuracy * 100
                        ).toFixed(2)}
                        %
                      </strong>
                    </span>
                  </div>
                )}
              </div>
            </div>

            {workspaceTab === "batch" ? (
              <ComplianceBatchPanel
                meta={meta}
                dataTypeMap={dataTypeMap}
                onInspectInSingle={handleLoadRecordToWorkbench}
              />
            ) : (
              <>
                {/* 2. Main Split-Pane QA Workbench */}
                <div className="grid grid-cols-1 items-start gap-5 xl:grid-cols-12">
                  {/* LEFT PANE: Test Input & Mode Controls */}
                  <div className="bg-card flex flex-col gap-4 rounded-xl border p-4 xl:col-span-5">
                    {/* Step A: Detection Mode Segmented Control */}
                    <div className="space-y-2">
                      <div className="flex items-center justify-between">
                        <span className="text-xs font-semibold">
                          1. 选择检测模式
                        </span>
                        <span className="text-muted-foreground text-[11px]">
                          {workbenchMode === "offline"
                            ? "约 10ms · 零 Token"
                            : workbenchMode === "llm_cascade"
                              ? "64% 离线直出 · 36% 灰区复判"
                              : "同时运行两种模式并标出差异"}
                        </span>
                      </div>

                      <div className="bg-muted/70 grid grid-cols-3 gap-1 rounded-lg p-1">
                        <button
                          type="button"
                          onClick={() => setWorkbenchMode("offline")}
                          className={cn(
                            "flex items-center justify-center gap-1.5 rounded-md px-2.5 py-2 text-xs font-medium transition-all",
                            workbenchMode === "offline"
                              ? "bg-background text-foreground shadow-xs"
                              : "text-muted-foreground hover:text-foreground",
                          )}
                        >
                          <CpuIcon className="size-3.5 text-sky-600" />
                          纯离线
                        </button>
                        <button
                          type="button"
                          onClick={() => setWorkbenchMode("llm_cascade")}
                          className={cn(
                            "flex items-center justify-center gap-1.5 rounded-md px-2.5 py-2 text-xs font-medium transition-all",
                            workbenchMode === "llm_cascade"
                              ? "bg-background text-foreground shadow-xs"
                              : "text-muted-foreground hover:text-foreground",
                          )}
                        >
                          <SparklesIcon className="size-3.5 text-violet-600" />
                          离线 + LLM
                        </button>
                        <button
                          type="button"
                          onClick={() => setWorkbenchMode("compare")}
                          className={cn(
                            "flex items-center justify-center gap-1.5 rounded-md px-2.5 py-2 text-xs font-medium transition-all",
                            workbenchMode === "compare"
                              ? "bg-background text-foreground shadow-xs"
                              : "text-muted-foreground hover:text-foreground",
                          )}
                        >
                          <GitCompareIcon className="size-3.5 text-amber-600" />
                          双模式对比
                        </button>
                      </div>

                      {workbenchMode !== "offline" && (
                        <div className="bg-violet-500/5 flex flex-wrap items-center justify-between gap-2 rounded-lg border border-violet-500/20 px-3 py-2">
                          <div className="flex min-w-0 flex-1 items-center gap-2">
                            <span className="shrink-0 text-[11px] font-medium text-violet-700 dark:text-violet-300">
                              复判模型
                            </span>
                            <Select
                              value={modelName}
                              onValueChange={setModelName}
                            >
                              <SelectTrigger className="bg-background h-7 flex-1 text-xs">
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
                          </div>
                          <label className="flex cursor-pointer items-center gap-1.5 text-[11px]">
                            <Switch
                              checked={forceLlm}
                              onCheckedChange={setForceLlm}
                            />
                            <span
                              className="text-muted-foreground"
                              title="开启后跳过灰区判定，强制调用 LLM 复判"
                            >
                              强制调 LLM
                            </span>
                          </label>
                        </div>
                      )}
                    </div>

                    {/* Step B: Quick Built-in Preset Picker + Batch Regression */}
                    <div className="space-y-2 border-t pt-3.5">
                      <div className="flex items-center justify-between gap-2">
                        <span className="text-xs font-semibold">
                          2. 内置测试用例（可选）
                        </span>
                        {batchRunning ? (
                          <Button
                            type="button"
                            size="sm"
                            variant="destructive"
                            className="h-6 px-2 text-[11px]"
                            onClick={() => {
                              cancelBatchRef.current = true;
                            }}
                          >
                            <SquareIcon className="mr-1 size-3" />
                            停止 ({batchProgress?.done ?? 0}/
                            {batchProgress?.total ?? 0})
                          </Button>
                        ) : (
                          <Button
                            type="button"
                            size="sm"
                            variant="ghost"
                            className="h-6 px-2 text-[11px]"
                            disabled={!meta?.presets.length || running}
                            onClick={handleRunBatchPresets}
                            title="按当前模式依次运行全部内置测试样例，快速校验通过率"
                          >
                            <ListChecksIcon className="mr-1 size-3.5 text-sky-600" />
                            跑全部内置样例 ({meta?.presets.length ?? 0})
                          </Button>
                        )}
                      </div>

                      <Select
                        value={selectedPresetId}
                        onValueChange={applyPresetById}
                      >
                        <SelectTrigger className="h-9 w-full text-xs">
                          <SelectValue placeholder="选择一条内置测试样例快速填入..." />
                        </SelectTrigger>
                        <SelectContent className="max-h-80">
                          {groupedPresets.map(([groupName, items]) => (
                            <SelectGroup key={groupName}>
                              <SelectLabel className="text-muted-foreground text-[11px]">
                                {groupName}
                              </SelectLabel>
                              {items.map((p) => (
                                <SelectItem
                                  key={p.id}
                                  value={p.id}
                                  className="text-xs"
                                >
                                  <span className="flex items-center gap-2">
                                    <span
                                      className={cn(
                                        "inline-block size-1.5 shrink-0 rounded-full",
                                        p.expected === "none"
                                          ? "bg-emerald-500"
                                          : "bg-red-500",
                                      )}
                                    />
                                    <span>{p.title}</span>
                                  </span>
                                </SelectItem>
                              ))}
                            </SelectGroup>
                          ))}
                        </SelectContent>
                      </Select>

                      {expectedLabel && (
                        <div className="bg-muted/40 flex items-center justify-between rounded-md px-2.5 py-1.5 text-[11px]">
                          <span className="flex items-center gap-1.5">
                            <span className="text-muted-foreground">
                              样例预期结论：
                            </span>
                            <Badge
                              variant="outline"
                              className={cn(
                                "h-5 px-1.5 font-mono text-[10px]",
                                labelBadgeClass(expectedLabel),
                              )}
                            >
                              {violationLabelMap.get(expectedLabel) ??
                                expectedLabel}{" "}
                              ({expectedLabel})
                            </Badge>
                          </span>
                          <button
                            type="button"
                            className="text-muted-foreground hover:text-foreground underline-offset-2 hover:underline"
                            onClick={() => {
                              setSelectedPresetId("");
                              setExpectedLabel(null);
                            }}
                          >
                            取消预期
                          </button>
                        </div>
                      )}
                    </div>

                    {/* Step C: Gate & Business Scene */}
                    <div className="grid grid-cols-2 gap-3 border-t pt-3.5">
                      <div className="space-y-1.5">
                        <label className="text-xs font-semibold">
                          3. 检测闸门
                        </label>
                        <Select
                          value={gate}
                          onValueChange={(v) => setGate(v as ComplianceGate)}
                        >
                          <SelectTrigger className="h-9 text-xs">
                            <SelectValue />
                          </SelectTrigger>
                          <SelectContent>
                            {GATE_OPTIONS.map((g) => (
                              <SelectItem
                                key={g.value}
                                value={g.value}
                                className="text-xs"
                              >
                                {g.label}
                              </SelectItem>
                            ))}
                          </SelectContent>
                        </Select>
                      </div>

                      <div className="space-y-1.5">
                        <label className="text-xs font-semibold">
                          业务场景
                        </label>
                        <Select value={dataType} onValueChange={setDataType}>
                          <SelectTrigger className="h-9 text-xs">
                            <SelectValue />
                          </SelectTrigger>
                          <SelectContent>
                            {(meta?.data_types ?? []).map((dt) => (
                              <SelectItem
                                key={dt.code}
                                value={dt.code}
                                className="text-xs"
                              >
                                {dt.label}
                              </SelectItem>
                            ))}
                          </SelectContent>
                        </Select>
                      </div>
                    </div>

                    {/* Step D: Payload Editor */}
                    <div className="space-y-2 border-t pt-3.5">
                      <div className="flex items-center justify-between">
                        <div className="flex items-center gap-2">
                          <label className="text-xs font-semibold">
                            4. 待检测内容
                          </label>
                          <Badge
                            variant="outline"
                            className="h-5 px-1.5 font-mono text-[10px] font-normal"
                          >
                            {payloadIsJson ? "JSON 载荷" : "纯文本"}
                          </Badge>
                        </div>
                        <div className="flex items-center gap-1">
                          <Button
                            type="button"
                            size="sm"
                            variant="ghost"
                            className="h-6 px-2 text-[11px]"
                            onClick={handleFormatJson}
                          >
                            <FileCode2Icon className="mr-1 size-3" />
                            格式化 JSON
                          </Button>
                          <Button
                            type="button"
                            size="sm"
                            variant="ghost"
                            className="text-muted-foreground h-6 px-2 text-[11px]"
                            onClick={() => {
                              setContent("");
                              setSelectedPresetId("");
                              setExpectedLabel(null);
                            }}
                          >
                            <EraserIcon className="mr-1 size-3" />
                            清空
                          </Button>
                        </div>
                      </div>

                      <Textarea
                        value={content}
                        onChange={(e) => setContent(e.target.value)}
                        onKeyDown={(e) => {
                          if ((e.ctrlKey || e.metaKey) && e.key === "Enter") {
                            e.preventDefault();
                            if (!running && !batchRunning) {
                              void handleExecute();
                            }
                          }
                        }}
                        placeholder="输入纯文本或 JSON 结构化数据（按 Ctrl + Enter 快速执行检测）..."
                        className="min-h-[210px] resize-y font-mono text-xs leading-relaxed"
                      />
                    </div>

                    {/* Step E: Clear Primary CTA */}
                    <div className="flex items-center gap-2 pt-1">
                      <Button
                        type="button"
                        size="default"
                        className={cn(
                          "flex-1 font-medium",
                          workbenchMode === "llm_cascade" &&
                            "bg-violet-600 text-white hover:bg-violet-700",
                        )}
                        disabled={running || batchRunning}
                        onClick={() => void handleExecute()}
                      >
                        {running ? (
                          <>
                            <RefreshCwIcon className="mr-2 size-4 animate-spin" />
                            正在执行检测...
                          </>
                        ) : workbenchMode === "compare" ? (
                          <>
                            <GitCompareIcon className="mr-2 size-4" />
                            执行双模式并排对比
                          </>
                        ) : workbenchMode === "llm_cascade" ? (
                          <>
                            <SparklesIcon className="mr-2 size-4" />
                            执行离线 + LLM 复判
                          </>
                        ) : (
                          <>
                            <PlayIcon className="mr-2 size-4" />
                            执行纯离线检测
                          </>
                        )}
                      </Button>
                    </div>
                    <div className="text-muted-foreground -mt-2 text-center text-[11px]">
                      快捷键 Ctrl + Enter 快速执行 · 如需 4,000 / 5,000 条全量测试请点右上角「全量 / 批量评测」
                    </div>
                  </div>

                  {/* RIGHT PANE: Real-Time Verdict + Execution Log Console */}
                  <div className="bg-card flex min-h-[580px] flex-col gap-4 rounded-xl border p-4 xl:col-span-7">
                    {batchItems.length > 0 && (
                      <div className="bg-muted/35 rounded-lg border p-3">
                        <div className="mb-2 flex flex-wrap items-center justify-between gap-2">
                          <div className="flex items-center gap-2 text-xs font-semibold">
                            <ListChecksIcon className="size-4 text-sky-600" />
                            <span>
                              内置样例回归：
                              <span className="font-mono text-emerald-600 dark:text-emerald-400">
                                {batchItems.filter((x) => x.matched).length}
                              </span>{" "}
                              / {batchItems.length} 符合预期
                            </span>
                          </div>
                          <button
                            type="button"
                            className="text-muted-foreground hover:text-foreground text-[11px]"
                            onClick={() => setBatchItems([])}
                          >
                            收起
                          </button>
                        </div>
                        <div className="flex flex-wrap gap-1.5">
                          {batchItems.map((bi) => (
                            <button
                              key={bi.preset.id}
                              type="button"
                              onClick={() => {
                                setSelectedPresetId(bi.preset.id);
                                setExpectedLabel(bi.preset.expected);
                                setGate(bi.preset.gate);
                                setDataType(bi.preset.data_type);
                                setContent(bi.preset.content);
                                setCompareResult(null);
                                setSingleResult(bi.record);
                              }}
                              className={cn(
                                "flex items-center gap-1 rounded-md border px-2 py-1 text-[11px] transition-colors",
                                bi.matched
                                  ? "border-emerald-500/30 bg-emerald-500/10 text-emerald-700 hover:bg-emerald-500/20 dark:text-emerald-300"
                                  : "border-red-500/40 bg-red-500/10 text-red-700 hover:bg-red-500/20 dark:text-red-300",
                                singleResult?.log_id === bi.record.log_id &&
                                  "ring-primary ring-1",
                              )}
                              title={`预期: ${bi.preset.expected} | 实际: ${bi.record.final_label}`}
                            >
                              {bi.matched ? (
                                <CheckCircle2Icon className="size-3 shrink-0" />
                              ) : (
                                <XCircleIcon className="size-3 shrink-0" />
                              )}
                              <span className="max-w-[150px] truncate">
                                {bi.preset.title.split("：")[0]}
                              </span>
                            </button>
                          ))}
                        </div>
                      </div>
                    )}

                    {!activeRecord ? (
                      <div className="flex flex-1 flex-col items-center justify-center gap-4 rounded-xl border border-dashed p-10 text-center">
                        <div className="bg-muted flex size-12 items-center justify-center rounded-full">
                          <TerminalIcon className="text-muted-foreground size-6" />
                        </div>
                        <div className="max-w-md space-y-1.5">
                          <h2 className="text-sm font-semibold">
                            等待执行合规检测
                          </h2>
                          <p className="text-muted-foreground text-xs leading-relaxed">
                            点击左侧「执行检测」或按{" "}
                            <kbd className="bg-muted rounded border px-1 py-0.5 font-mono text-[10px]">
                              Ctrl+Enter
                            </kbd>
                            ，这里将立即展示判定结果、预期比对状态、6
                            步全链路执行日志与检测器明细。
                          </p>
                        </div>
                        <div className="flex flex-wrap items-center justify-center gap-2">
                          <Button
                            type="button"
                            size="sm"
                            disabled={!content.trim() || running}
                            onClick={() => void handleExecute()}
                          >
                            <PlayIcon className="mr-1.5 size-3.5" />
                            立即检测当前样例
                          </Button>
                          <Button
                            type="button"
                            size="sm"
                            variant="outline"
                            onClick={() => setWorkspaceTab("batch")}
                          >
                            <DatabaseIcon className="mr-1.5 size-3.5 text-sky-600" />
                            前往全量数据集评测
                          </Button>
                        </div>
                      </div>
                    ) : (
                      <>
                        {compareResult && (
                          <div
                            className={cn(
                              "rounded-lg border p-3.5",
                              compareResult.diff.changed
                                ? "border-violet-500/40 bg-violet-500/5"
                                : "border-emerald-500/35 bg-emerald-500/5",
                            )}
                          >
                            <div className="mb-2.5 flex flex-wrap items-center justify-between gap-2">
                              <div className="flex items-center gap-2 text-xs font-semibold">
                                {compareResult.diff.changed ? (
                                  <AlertTriangleIcon className="size-4 text-violet-600" />
                                ) : (
                                  <CheckCircle2Icon className="size-4 text-emerald-600" />
                                )}
                                <span>
                                  {compareResult.diff.changed
                                    ? "双模式存在差异：LLM 灰区复判修正了离线结论"
                                    : "双模式判定完全一致"}
                                </span>
                              </div>
                              <div className="text-muted-foreground font-mono text-[11px]">
                                额外耗时 +
                                {compareResult.diff.extra_latency_ms.toFixed(0)}{" "}
                                ms · Token{" "}
                                {compareResult.diff.tokens_used.toLocaleString()}
                              </div>
                            </div>

                            <div className="grid grid-cols-1 gap-2 sm:grid-cols-2">
                              <button
                                type="button"
                                onClick={() => setCompareFocus("offline")}
                                className={cn(
                                  "flex items-center justify-between rounded-lg border px-3 py-2 text-left transition-all",
                                  compareFocus === "offline"
                                    ? "border-sky-500 bg-background ring-1 ring-sky-500/30"
                                    : "bg-background/60 hover:bg-background",
                                )}
                              >
                                <div>
                                  <div className="text-muted-foreground text-[11px]">
                                    纯离线模式（点击看日志）
                                  </div>
                                  <div className="mt-0.5 text-xs font-semibold">
                                    {compareResult.diff.offline_label_zh}
                                  </div>
                                </div>
                                <span className="text-muted-foreground font-mono text-xs">
                                  {compareResult.offline.total_ms.toFixed(1)} ms
                                </span>
                              </button>

                              <button
                                type="button"
                                onClick={() => setCompareFocus("llm_cascade")}
                                className={cn(
                                  "flex items-center justify-between rounded-lg border px-3 py-2 text-left transition-all",
                                  compareFocus === "llm_cascade"
                                    ? "border-violet-500 bg-background ring-1 ring-violet-500/30"
                                    : "bg-background/60 hover:bg-background",
                                )}
                              >
                                <div>
                                  <div className="text-muted-foreground text-[11px]">
                                    离线 + LLM 复判（点击看日志）
                                  </div>
                                  <div className="mt-0.5 text-xs font-semibold">
                                    {compareResult.diff.llm_label_zh}
                                  </div>
                                </div>
                                <span className="text-muted-foreground font-mono text-xs">
                                  {compareResult.llm_cascade.total_ms.toFixed(
                                    0,
                                  )}{" "}
                                  ms
                                </span>
                              </button>
                            </div>
                          </div>
                        )}

                        <div
                          className={cn(
                            "rounded-xl border p-4",
                            activeRecord.is_violation
                              ? "border-red-500/35 bg-red-500/5"
                              : "border-emerald-500/35 bg-emerald-500/5",
                          )}
                        >
                          <div className="flex flex-wrap items-start justify-between gap-3">
                            <div className="flex items-start gap-3">
                              {activeRecord.is_violation ? (
                                <ShieldAlertIcon className="mt-0.5 size-6 shrink-0 text-red-600 dark:text-red-400" />
                              ) : (
                                <ShieldCheckIcon className="mt-0.5 size-6 shrink-0 text-emerald-600 dark:text-emerald-400" />
                              )}
                              <div className="space-y-1.5">
                                <div className="flex flex-wrap items-center gap-2">
                                  <span className="text-base font-bold">
                                    {activeRecord.is_violation
                                      ? `检出违规 · ${activeRecord.final_label_zh}`
                                      : "检测通过 · 合规放行"}
                                  </span>
                                  <Badge
                                    variant="outline"
                                    className={cn(
                                      "font-mono text-[11px]",
                                      labelBadgeClass(activeRecord.final_label),
                                    )}
                                  >
                                    {activeRecord.final_label}
                                  </Badge>
                                  {expectedMatch !== null && (
                                    <Badge
                                      className={cn(
                                        "text-[11px] text-white",
                                        expectedMatch
                                          ? "bg-emerald-600 hover:bg-emerald-600"
                                          : "bg-red-600 hover:bg-red-600",
                                      )}
                                    >
                                      {expectedMatch
                                        ? "✓ 符合预期"
                                        : `✗ 与预期不符（预期 ${violationLabelMap.get(expectedLabel!) ?? expectedLabel}）`}
                                    </Badge>
                                  )}
                                  {activeRecord.llm_review.overridden && (
                                    <Badge className="bg-violet-600 text-[11px] text-white hover:bg-violet-600">
                                      LLM 改判：{activeRecord.offline.verdict_zh}{" "}
                                      → {activeRecord.final_label_zh}
                                    </Badge>
                                  )}
                                </div>

                                <div className="text-muted-foreground flex flex-wrap items-center gap-x-3 gap-y-1 text-xs">
                                  <span>
                                    处置动作：
                                    <strong className="text-foreground font-medium">
                                      {activeRecord.actions
                                        .map(formatAction)
                                        .join("、")}
                                    </strong>
                                  </span>
                                  <span>·</span>
                                  <span>
                                    闸门：
                                    <span className="font-mono">
                                      {activeRecord.gate}
                                    </span>
                                  </span>
                                  <span>·</span>
                                  <span>
                                    场景：
                                    {dataTypeMap.get(activeRecord.data_type) ??
                                      activeRecord.data_type}
                                  </span>
                                </div>
                              </div>
                            </div>

                            <div className="flex items-center gap-2 text-xs">
                              <div className="bg-background/90 rounded-lg border px-2.5 py-1.5 text-right">
                                <div className="text-muted-foreground text-[10px]">
                                  总耗时
                                </div>
                                <div className="font-mono font-semibold">
                                  {activeRecord.total_ms.toFixed(1)} ms
                                </div>
                              </div>
                              {activeRecord.mode === "llm_cascade" && (
                                <div className="bg-background/90 rounded-lg border px-2.5 py-1.5 text-right">
                                  <div className="text-muted-foreground text-[10px]">
                                    LLM Token
                                  </div>
                                  <div className="font-mono font-semibold text-violet-600 dark:text-violet-400">
                                    {activeRecord.llm_review.llm_called
                                      ? activeRecord.llm_review.total_tokens.toLocaleString()
                                      : "直出 (0)"}
                                  </div>
                                </div>
                              )}
                            </div>
                          </div>
                        </div>

                        <Tabs
                          value={detailTab}
                          onValueChange={setDetailTab}
                          className="flex-1"
                        >
                          <div className="flex flex-wrap items-center justify-between gap-2">
                            <TabsList>
                              <TabsTrigger
                                value="trace"
                                className="gap-1.5 text-xs"
                              >
                                <TerminalIcon className="size-3.5" />
                                执行日志
                              </TabsTrigger>
                              <TabsTrigger
                                value="breakdown"
                                className="gap-1.5 text-xs"
                              >
                                <LayersIcon className="size-3.5" />
                                检测器与概率明细
                              </TabsTrigger>
                              <TabsTrigger
                                value="json"
                                className="gap-1.5 text-xs"
                              >
                                <FileCode2Icon className="size-3.5" />
                                原始 JSON
                              </TabsTrigger>
                            </TabsList>

                            <span className="text-muted-foreground font-mono text-[11px]">
                              {formatTime(activeRecord.timestamp)} ·{" "}
                              {activeRecord.mode === "llm_cascade"
                                ? "离线+LLM"
                                : "纯离线"}
                            </span>
                          </div>

                          <TabsContent value="trace" className="mt-3">
                            <ExecutionLogTerminal
                              record={activeRecord}
                              dataTypeMap={dataTypeMap}
                            />
                          </TabsContent>

                          <TabsContent value="breakdown" className="mt-3">
                            <BreakdownDetailPanel record={activeRecord} />
                          </TabsContent>

                          <TabsContent value="json" className="mt-3">
                            <div className="overflow-hidden rounded-lg border">
                              <div className="bg-muted/50 flex items-center justify-between border-b px-3 py-1.5 text-xs">
                                <span className="text-muted-foreground font-mono text-[11px]">
                                  API 完整返回结构
                                </span>
                                <Button
                                  type="button"
                                  size="sm"
                                  variant="ghost"
                                  className="h-6 px-2 text-[11px]"
                                  onClick={handleCopyJson}
                                >
                                  {jsonCopied ? (
                                    <>
                                      <CheckIcon className="mr-1 size-3 text-emerald-600" />
                                      已复制
                                    </>
                                  ) : (
                                    <>
                                      <ClipboardCopyIcon className="mr-1 size-3" />
                                      复制 JSON
                                    </>
                                  )}
                                </Button>
                              </div>
                              <pre className="bg-muted/20 max-h-[400px] overflow-auto p-3 font-mono text-[11px] leading-relaxed">
                                {JSON.stringify(
                                  compareResult ?? activeRecord,
                                  null,
                                  2,
                                )}
                              </pre>
                            </div>
                          </TabsContent>
                        </Tabs>
                      </>
                    )}
                  </div>
                </div>

                {/* 3. Full-Width Persistent Audit Log Table */}
                <div className="bg-card rounded-xl border">
                  <div className="flex flex-wrap items-center justify-between gap-3 border-b px-4 py-3">
                    <div className="flex flex-wrap items-center gap-2.5">
                      <HistoryIcon className="text-primary size-4" />
                      <h2 className="text-sm font-semibold">
                        单条调试历史日志（持久化留存）
                      </h2>
                      <Badge
                        variant="secondary"
                        className="font-mono text-[11px]"
                      >
                        {logsResp?.total ?? 0} 条
                      </Badge>
                      {stats && (
                        <span className="text-muted-foreground hidden text-xs sm:inline">
                          违规{" "}
                          <strong className="font-mono text-red-600 dark:text-red-400">
                            {stats.violation_count}
                          </strong>{" "}
                          · 放行{" "}
                          <strong className="font-mono text-emerald-600 dark:text-emerald-400">
                            {stats.pass_count}
                          </strong>{" "}
                          · LLM 复判{" "}
                          <strong className="font-mono text-violet-600 dark:text-violet-400">
                            {stats.llm_called_count}
                          </strong>
                        </span>
                      )}
                    </div>

                    <div className="flex flex-wrap items-center gap-2">
                      <Button
                        type="button"
                        size="sm"
                        variant="outline"
                        className="h-8 text-xs"
                        disabled={logsLoading}
                        onClick={() => void loadLogs()}
                      >
                        <RefreshCwIcon
                          className={cn(
                            "mr-1.5 size-3.5",
                            logsLoading && "animate-spin",
                          )}
                        />
                        刷新
                      </Button>
                      <Button
                        type="button"
                        size="sm"
                        variant="outline"
                        className="h-8 text-xs"
                        onClick={handleExportLogs}
                      >
                        <DownloadIcon className="mr-1.5 size-3.5" />
                        导出 JSONL
                      </Button>
                      <Button
                        type="button"
                        size="sm"
                        variant="outline"
                        className="h-8 text-xs text-red-600 hover:text-red-700"
                        onClick={() => void handleClearLogs()}
                      >
                        <Trash2Icon className="mr-1.5 size-3.5" />
                        清空
                      </Button>
                    </div>
                  </div>

                  {/* Filter Toolbar */}
                  <div className="bg-muted/25 flex flex-wrap items-center gap-2.5 border-b px-4 py-2.5">
                    <div className="relative min-w-[200px] flex-1">
                      <SearchIcon className="text-muted-foreground absolute top-1/2 left-2.5 size-3.5 -translate-y-1/2" />
                      <Input
                        value={logSearch}
                        onChange={(e) => setLogSearch(e.target.value)}
                        placeholder="搜索输入内容、日志编号或 LLM 复判理由..."
                        className="bg-background h-8 pl-8 text-xs"
                      />
                    </div>

                    <Select
                      value={logModeFilter}
                      onValueChange={setLogModeFilter}
                    >
                      <SelectTrigger className="bg-background h-8 w-[125px] text-xs">
                        <SelectValue />
                      </SelectTrigger>
                      <SelectContent>
                        <SelectItem value="all">全部模式</SelectItem>
                        <SelectItem value="offline">仅纯离线</SelectItem>
                        <SelectItem value="llm_cascade">仅离线+LLM</SelectItem>
                      </SelectContent>
                    </Select>

                    <Select
                      value={logGateFilter}
                      onValueChange={setLogGateFilter}
                    >
                      <SelectTrigger className="bg-background h-8 w-[130px] text-xs">
                        <SelectValue />
                      </SelectTrigger>
                      <SelectContent>
                        <SelectItem value="all">全部闸门</SelectItem>
                        <SelectItem value="InputGate">InputGate</SelectItem>
                        <SelectItem value="ContextGate">ContextGate</SelectItem>
                        <SelectItem value="OutputGate">OutputGate</SelectItem>
                      </SelectContent>
                    </Select>

                    <Select
                      value={logLabelFilter}
                      onValueChange={setLogLabelFilter}
                    >
                      <SelectTrigger className="bg-background h-8 w-[155px] text-xs">
                        <SelectValue />
                      </SelectTrigger>
                      <SelectContent>
                        <SelectItem value="all">全部判定结果</SelectItem>
                        {(meta?.violation_types ?? []).map((vt) => (
                          <SelectItem key={vt.code} value={vt.code}>
                            {vt.label}
                          </SelectItem>
                        ))}
                      </SelectContent>
                    </Select>

                    <label className="bg-background flex h-8 cursor-pointer items-center gap-2 rounded-md border px-2.5 text-xs">
                      <Switch
                        checked={logLlmOnly}
                        onCheckedChange={setLogLlmOnly}
                      />
                      <span>仅看触发 LLM</span>
                    </label>
                  </div>

                  {/* Structured Table */}
                  <div className="overflow-x-auto">
                    {!logsResp || logsResp.items.length === 0 ? (
                      <div className="text-muted-foreground py-12 text-center text-xs">
                        暂无符合条件的历史检测记录，请在上方执行检测后查看。
                      </div>
                    ) : (
                      <table className="w-full border-collapse text-left text-xs">
                        <thead>
                          <tr className="bg-muted/40 text-muted-foreground border-b font-medium">
                            <th className="w-8 px-3 py-2.5" />
                            <th className="whitespace-nowrap px-3 py-2.5">
                              时间
                            </th>
                            <th className="whitespace-nowrap px-3 py-2.5">
                              模式
                            </th>
                            <th className="whitespace-nowrap px-3 py-2.5">
                              闸门 / 场景
                            </th>
                            <th className="min-w-[260px] px-3 py-2.5">
                              测试内容摘要
                            </th>
                            <th className="whitespace-nowrap px-3 py-2.5">
                              判定结果
                            </th>
                            <th className="whitespace-nowrap px-3 py-2.5 text-right">
                              耗时 / Token
                            </th>
                            <th className="whitespace-nowrap px-3 py-2.5 text-right">
                              操作
                            </th>
                          </tr>
                        </thead>
                        <tbody className="divide-y">
                          {logsResp.items.map((item) => {
                            const expanded = expandedLogId === item.log_id;
                            const otherMode: ComplianceMode =
                              item.mode === "offline"
                                ? "llm_cascade"
                                : "offline";
                            return (
                              <Fragment key={item.log_id}>
                                <tr
                                  className={cn(
                                    "hover:bg-muted/35 cursor-pointer transition-colors",
                                    expanded && "bg-muted/30",
                                  )}
                                  onClick={() =>
                                    setExpandedLogId(
                                      expanded ? null : item.log_id,
                                    )
                                  }
                                >
                                  <td className="px-3 py-2.5 text-center">
                                    {expanded ? (
                                      <ChevronDownIcon className="text-muted-foreground size-4" />
                                    ) : (
                                      <ChevronRightIcon className="text-muted-foreground size-4" />
                                    )}
                                  </td>
                                  <td className="text-muted-foreground whitespace-nowrap px-3 py-2.5 font-mono text-[11px]">
                                    {formatTime(item.timestamp)}
                                  </td>
                                  <td className="whitespace-nowrap px-3 py-2.5">
                                    <Badge
                                      variant="secondary"
                                      className={cn(
                                        "text-[10px]",
                                        item.mode === "llm_cascade" &&
                                          "bg-violet-500/15 text-violet-700 dark:text-violet-300",
                                      )}
                                    >
                                      {item.mode === "llm_cascade"
                                        ? "离线+LLM"
                                        : "纯离线"}
                                    </Badge>
                                  </td>
                                  <td className="whitespace-nowrap px-3 py-2.5">
                                    <div className="font-mono text-[11px] font-medium">
                                      {item.gate}
                                    </div>
                                    <div className="text-muted-foreground text-[11px]">
                                      {dataTypeMap.get(item.data_type) ??
                                        item.data_type}
                                    </div>
                                  </td>
                                  <td className="max-w-[360px] px-3 py-2.5">
                                    <div className="line-clamp-2 break-all text-xs leading-snug">
                                      {item.input_preview}
                                    </div>
                                  </td>
                                  <td className="whitespace-nowrap px-3 py-2.5">
                                    <div className="flex flex-wrap items-center gap-1.5">
                                      <Badge
                                        variant="outline"
                                        className={cn(
                                          "text-[11px]",
                                          labelBadgeClass(item.final_label),
                                        )}
                                      >
                                        {item.final_label_zh}
                                      </Badge>
                                      {item.llm_review.overridden && (
                                        <span className="inline-flex items-center gap-0.5 rounded bg-violet-600 px-1.5 py-0.5 text-[10px] font-medium text-white">
                                          {item.offline.verdict_zh}
                                          <ArrowRightIcon className="size-2.5" />
                                          改判
                                        </span>
                                      )}
                                    </div>
                                  </td>
                                  <td className="whitespace-nowrap px-3 py-2.5 text-right font-mono text-[11px]">
                                    <div>{item.total_ms.toFixed(1)} ms</div>
                                    {item.llm_review.llm_called && (
                                      <div className="text-violet-600 dark:text-violet-400">
                                        {item.llm_review.total_tokens.toLocaleString()}{" "}
                                        tok
                                      </div>
                                    )}
                                  </td>
                                  <td
                                    className="whitespace-nowrap px-3 py-2.5 text-right"
                                    onClick={(e) => e.stopPropagation()}
                                  >
                                    <div className="flex items-center justify-end gap-1">
                                      <Button
                                        type="button"
                                        size="sm"
                                        variant="ghost"
                                        className="h-7 px-2 text-[11px]"
                                        onClick={() =>
                                          handleLoadRecordToWorkbench(item)
                                        }
                                      >
                                        载入查看
                                      </Button>
                                      <Button
                                        type="button"
                                        size="sm"
                                        variant="outline"
                                        className="h-7 px-2 text-[11px]"
                                        disabled={running || batchRunning}
                                        onClick={() =>
                                          void handleReplayFromLog(
                                            item,
                                            otherMode,
                                          )
                                        }
                                      >
                                        <RotateCcwIcon className="mr-1 size-3" />
                                        {otherMode === "llm_cascade"
                                          ? "用LLM复测"
                                          : "用离线复测"}
                                      </Button>
                                    </div>
                                  </td>
                                </tr>

                                {expanded && (
                                  <tr className="bg-muted/15">
                                    <td colSpan={8} className="p-4">
                                      <div className="grid grid-cols-1 gap-4 lg:grid-cols-12">
                                        <div className="space-y-1.5 lg:col-span-5">
                                          <div className="text-muted-foreground text-[11px] font-semibold">
                                            原始输入载荷（日志 ID: {item.log_id}）
                                          </div>
                                          <pre className="bg-background max-h-[320px] overflow-auto rounded-lg border p-3 font-mono text-[11px] leading-relaxed whitespace-pre-wrap break-all">
                                            {item.input_content ||
                                              item.input_preview}
                                          </pre>
                                        </div>
                                        <div className="lg:col-span-7">
                                          <ExecutionLogTerminal
                                            record={item}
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
                </div>
              </>
            )}
          </div>
        </div>
      </WorkspaceBody>
    </WorkspaceContainer>
  );
}
