"use client";

import {
  ActivityIcon,
  CheckIcon,
  ClipboardCopyIcon,
  CpuIcon,
  SparklesIcon,
  TerminalIcon,
} from "lucide-react";
import { useMemo, useState } from "react";
import { toast } from "sonner";

import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import type { ComplianceCheckRecord } from "@/core/compliance/qa-api";
import { cn } from "@/lib/utils";

export interface TraceLogEntry {
  step: string;
  level: "info" | "ok" | "warn" | "error" | "llm";
  title: string;
  lines: string[];
}

const ACTION_LABELS: Record<string, string> = {
  allow: "正常放行",
  pass: "正常放行",
  block: "阻断拦截",
  refuse: "拒绝请求",
  reject: "拒绝请求",
  redact: "脱敏改写",
  mask: "脱敏掩码",
  warn: "风险告警",
  audit: "记录审计",
  review: "人工复核",
};

export function formatAction(action: string): string {
  const key = action.toLowerCase();
  const zh = ACTION_LABELS[key];
  return zh ? `${zh} (${action})` : action;
}

export function formatTime(iso: string): string {
  try {
    const d = new Date(iso);
    return d.toLocaleString("zh-CN", {
      month: "2-digit",
      day: "2-digit",
      hour: "2-digit",
      minute: "2-digit",
      second: "2-digit",
      hour12: false,
    });
  } catch {
    return iso;
  }
}

export function isJsonText(text: string): boolean {
  const trimmed = text.trim();
  if (
    !(
      (trimmed.startsWith("{") && trimmed.endsWith("}")) ||
      (trimmed.startsWith("[") && trimmed.endsWith("]"))
    )
  ) {
    return false;
  }
  try {
    JSON.parse(trimmed);
    return true;
  } catch {
    return false;
  }
}

export function labelBadgeClass(label: string): string {
  if (label === "none") {
    return "border-emerald-500/30 bg-emerald-500/10 text-emerald-700 dark:text-emerald-300";
  }
  if (label === "political" || label === "illegal_content") {
    return "border-red-500/40 bg-red-500/15 text-red-700 dark:text-red-300";
  }
  if (label === "confidential" || label === "hardcoded_cred") {
    return "border-orange-500/40 bg-orange-500/15 text-orange-700 dark:text-orange-300";
  }
  return "border-amber-500/40 bg-amber-500/15 text-amber-800 dark:text-amber-300";
}

export function buildExecutionTrace(
  record: ComplianceCheckRecord,
  dataTypeMap: Map<string, string>,
): TraceLogEntry[] {
  const { offline, llm_review: llm } = record;
  const sceneName = dataTypeMap.get(record.data_type) ?? record.data_type;
  const payloadFormat = isJsonText(record.input_content)
    ? "JSON 结构化载荷"
    : "纯文本";

  const step1Lines = [
    `时间=${formatTime(record.timestamp)} · 模式=${record.mode === "llm_cascade" ? "离线 + LLM 灰区复判" : "纯离线模式"}`,
    `闸门=${record.gate} · 场景=${sceneName} (${record.data_type}) · 输入格式=${payloadFormat} (${record.input_content.length} 字符)`,
  ];

  const step2Lines: string[] = [
    `离线引擎耗时 ${offline.elapsed_ms.toFixed(1)} ms · 原始命中 ${offline.raw_hits.length} 条 · 离线初筛结论：${offline.verdict_zh} (${offline.verdict})`,
  ];
  if (offline.linear_top3.length > 0) {
    const topStr = offline.linear_top3
      .map((x) => `${x.label_zh}(${(x.probability * 100).toFixed(1)}%)`)
      .join(" / ");
    step2Lines.push(`语义分类器 Top-3：${topStr}`);
  }
  for (const h of offline.hits) {
    const loc =
      h.risk_locations.length > 0
        ? ` · 定位=${h.risk_locations
            .slice(0, 2)
            .map((r) => r.locator || r.text || r.kind)
            .join(", ")}`
        : "";
    step2Lines.push(
      `[保留命中] ${h.violation_label} (${h.violation_type}) · conf=${h.confidence.toFixed(2)} · detector=${h.detector_id} · reason=${h.reason_code}${loc}`,
    );
  }
  if (offline.hits.length === 0) {
    step2Lines.push("离线规则与语义初筛未命中违规项。");
  }

  const step3Lines: string[] = [];
  if (offline.downgraded_hits.length > 0) {
    step3Lines.push(
      `冲突消解生效：原始 ${offline.raw_hits.length} 条 → 保留 ${offline.hits.length} 条，吸收/降级 ${offline.downgraded_hits.length} 条`,
    );
    for (const dh of offline.downgraded_hits) {
      step3Lines.push(
        `[已降级] ${dh.violation_label} (${dh.violation_type}) · conf=${dh.confidence.toFixed(2)} · ${dh.detector_id} (${dh.reason_code})`,
      );
    }
  } else {
    step3Lines.push("未发生多规则冲突降级，直接保留离线初筛结果。");
  }
  for (const w of offline.warnings) {
    step3Lines.push(`[诊断] ${w}`);
  }

  const step4Lines: string[] = [
    `灰区判定：${llm.triggered ? "命中灰区 / 需要复核" : "高置信样本 / 无需复核"}（${llm.trigger_reason_zh}）`,
    `路由规则码：${llm.trigger_reason}`,
  ];

  const step5Lines: string[] = [];
  let step5Level: TraceLogEntry["level"] = "info";
  if (!llm.enabled) {
    step5Lines.push(
      llm.triggered
        ? "当前为纯离线模式，未调用外部大模型（提示：该样本命中了灰区，切至「离线 + LLM 复判」可观察复判效果）。"
        : "当前为纯离线模式，跳过 LLM 复判，零 Token 消耗。",
    );
  } else if (!llm.llm_called) {
    step5Level = "ok";
    step5Lines.push(
      "离线高置信直出：跳过 LLM 调用，节省约 1.1s 耗时与 Token 成本。",
    );
  } else {
    step5Level = llm.error ? "error" : "llm";
    step5Lines.push(
      `调用模型=${llm.model_name ?? "-"} · LLM 耗时=${llm.latency_ms.toFixed(0)} ms · Token=${llm.total_tokens.toLocaleString()} (in=${llm.prompt_tokens}, out=${llm.completion_tokens})`,
    );
    step5Lines.push(
      `LLM 复判结果：${llm.llm_label_zh ?? llm.llm_label ?? "-"}` +
        (llm.llm_confidence !== null
          ? ` (置信度 ${(llm.llm_confidence * 100).toFixed(0)}%)`
          : "") +
        ` · 是否改判=${llm.overridden ? `是（${offline.verdict_zh} → ${record.final_label_zh}）` : "否（维持离线结论）"}`,
    );
    if (llm.llm_reason) {
      step5Lines.push(`复判理由：${llm.llm_reason}`);
    }
    if (llm.error) {
      step5Lines.push(`[调用异常，已安全回退离线结论] ${llm.error}`);
    }
  }

  const step6Lines = [
    `最终裁决：${record.is_violation ? "检出违规" : "合规放行"} → ${record.final_label_zh} (${record.final_label})`,
    `处置动作：${record.actions.map(formatAction).join("、")} · 总耗时 ${record.total_ms.toFixed(1)} ms · 日志 ID=${record.log_id}`,
  ];

  return [
    {
      step: "STEP 1",
      level: "info",
      title: "请求接收与载荷解析",
      lines: step1Lines,
    },
    {
      step: "STEP 2",
      level: offline.hits.length > 0 ? "warn" : "ok",
      title: "离线规则与语义初筛",
      lines: step2Lines,
    },
    {
      step: "STEP 3",
      level: offline.downgraded_hits.length > 0 ? "warn" : "info",
      title: "多检测器冲突消解",
      lines: step3Lines,
    },
    {
      step: "STEP 4",
      level: llm.triggered ? "warn" : "ok",
      title: "灰区路由评估",
      lines: step4Lines,
    },
    {
      step: "STEP 5",
      level: step5Level,
      title: "LLM 灰区复判",
      lines: step5Lines,
    },
    {
      step: "STEP 6",
      level: record.is_violation ? "error" : "ok",
      title: "最终裁决与日志落盘",
      lines: step6Lines,
    },
  ];
}

function formatTracePlainText(entries: TraceLogEntry[]): string {
  return entries
    .map(
      (e) =>
        `[${e.step}] ${e.title}\n${e.lines.map((l) => `  ${l}`).join("\n")}`,
    )
    .join("\n\n");
}

export function ExecutionLogTerminal({
  record,
  dataTypeMap,
  maxHeightClass = "max-h-[430px]",
}: {
  record: ComplianceCheckRecord;
  dataTypeMap: Map<string, string>;
  maxHeightClass?: string;
}) {
  const [copied, setCopied] = useState(false);
  const entries = useMemo(
    () => buildExecutionTrace(record, dataTypeMap),
    [record, dataTypeMap],
  );

  const handleCopy = async () => {
    try {
      await navigator.clipboard.writeText(formatTracePlainText(entries));
      setCopied(true);
      toast.success("已复制全链路执行日志");
      setTimeout(() => setCopied(false), 1800);
    } catch {
      toast.error("复制失败，请手动选中复制");
    }
  };

  const stepBadgeColor = (level: TraceLogEntry["level"]) => {
    switch (level) {
      case "ok":
        return "bg-emerald-500/20 text-emerald-300 border-emerald-500/40";
      case "warn":
        return "bg-amber-500/20 text-amber-300 border-amber-500/40";
      case "error":
        return "bg-red-500/20 text-red-300 border-red-500/40";
      case "llm":
        return "bg-violet-500/20 text-violet-300 border-violet-500/40";
      default:
        return "bg-sky-500/20 text-sky-300 border-sky-500/40";
    }
  };

  return (
    <div className="overflow-hidden rounded-lg border border-zinc-800 bg-zinc-950 text-zinc-100">
      <div className="flex items-center justify-between border-b border-zinc-800 bg-zinc-900/90 px-3 py-2">
        <div className="flex items-center gap-2 text-xs text-zinc-300">
          <TerminalIcon className="size-3.5 text-emerald-400" />
          <span className="font-medium">全链路执行日志</span>
          <span className="font-mono text-[11px] text-zinc-500">
            #{record.log_id}
          </span>
        </div>
        <Button
          type="button"
          size="sm"
          variant="ghost"
          className="h-6 px-2 text-[11px] text-zinc-300 hover:bg-zinc-800 hover:text-white"
          onClick={handleCopy}
        >
          {copied ? (
            <>
              <CheckIcon className="mr-1 size-3 text-emerald-400" />
              已复制
            </>
          ) : (
            <>
              <ClipboardCopyIcon className="mr-1 size-3" />
              复制日志
            </>
          )}
        </Button>
      </div>
      <div
        className={cn(
          "space-y-3 overflow-y-auto p-3.5 font-mono text-[12px] leading-relaxed",
          maxHeightClass,
        )}
      >
        {entries.map((entry) => (
          <div
            key={entry.step}
            className="border-l-2 border-zinc-800 pl-3 transition-colors hover:border-zinc-600"
          >
            <div className="mb-1 flex items-center gap-2">
              <span
                className={cn(
                  "rounded border px-1.5 py-0.5 text-[10px] font-semibold tracking-wide",
                  stepBadgeColor(entry.level),
                )}
              >
                {entry.step}
              </span>
              <span className="font-sans text-xs font-semibold text-zinc-100">
                {entry.title}
              </span>
            </div>
            <div className="space-y-0.5 text-zinc-300">
              {entry.lines.map((line, idx) => (
                <div key={idx} className="break-words whitespace-pre-wrap">
                  {line}
                </div>
              ))}
            </div>
          </div>
        ))}
      </div>
    </div>
  );
}

export function BreakdownDetailPanel({
  record,
}: {
  record: ComplianceCheckRecord;
}) {
  const { offline, llm_review: llm } = record;
  const sortedTimings = useMemo(
    () =>
      Object.entries(offline.detector_timings_ms).sort((a, b) => b[1] - a[1]),
    [offline.detector_timings_ms],
  );
  const maxTiming = sortedTimings[0]?.[1] || 1;

  return (
    <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
      <div className="space-y-4">
        <div className="bg-card rounded-lg border p-3.5">
          <div className="mb-2.5 flex items-center justify-between text-xs font-semibold">
            <span className="flex items-center gap-1.5">
              <CpuIcon className="size-3.5 text-sky-600" />
              离线语义模型 Top-3 概率
            </span>
            <span className="text-muted-foreground font-mono font-normal">
              离线结论：{offline.verdict_zh}
            </span>
          </div>
          {offline.linear_top3.length > 0 ? (
            <div className="space-y-2.5 text-xs">
              {offline.linear_top3.map((item) => (
                <div key={item.label} className="space-y-1">
                  <div className="flex items-center justify-between">
                    <span className="font-medium">
                      {item.label_zh}{" "}
                      <span className="text-muted-foreground font-mono text-[11px] font-normal">
                        ({item.label})
                      </span>
                    </span>
                    <span className="font-mono font-semibold">
                      {(item.probability * 100).toFixed(1)}%
                    </span>
                  </div>
                  <div className="bg-muted h-2 w-full overflow-hidden rounded-full">
                    <div
                      className={cn(
                        "h-full rounded-full transition-all",
                        item.label === "none" ? "bg-emerald-500" : "bg-sky-500",
                      )}
                      style={{
                        width: `${Math.min(100, Math.max(2, item.probability * 100))}%`,
                      }}
                    />
                  </div>
                </div>
              ))}
            </div>
          ) : (
            <div className="text-muted-foreground py-3 text-center text-xs">
              无语义模型输出
            </div>
          )}
        </div>

        <div className="bg-card rounded-lg border p-3.5">
          <div className="mb-2.5 flex items-center justify-between text-xs font-semibold">
            <span className="flex items-center gap-1.5">
              <ActivityIcon className="size-3.5 text-amber-600" />
              各检测器耗时分布
            </span>
            <span className="text-muted-foreground font-mono font-normal">
              总计 {offline.elapsed_ms.toFixed(1)} ms
            </span>
          </div>
          {sortedTimings.length > 0 ? (
            <div className="space-y-1.5 text-xs">
              {sortedTimings.map(([detId, ms]) => (
                <div key={detId} className="flex items-center gap-2">
                  <span
                    className="text-muted-foreground w-40 shrink-0 truncate font-mono text-[11px]"
                    title={detId}
                  >
                    {detId}
                  </span>
                  <div className="bg-muted h-1.5 flex-1 overflow-hidden rounded-full">
                    <div
                      className="h-full rounded-full bg-amber-500/80"
                      style={{
                        width: `${Math.min(100, Math.max(4, (ms / maxTiming) * 100))}%`,
                      }}
                    />
                  </div>
                  <span className="w-14 shrink-0 text-right font-mono text-[11px]">
                    {ms.toFixed(2)}ms
                  </span>
                </div>
              ))}
            </div>
          ) : (
            <div className="text-muted-foreground py-3 text-center text-xs">
              暂无检测器耗时数据
            </div>
          )}
        </div>
      </div>

      <div className="space-y-4">
        <div className="bg-card rounded-lg border p-3.5">
          <div className="mb-2.5 flex items-center justify-between text-xs font-semibold">
            <span>规则命中与冲突消解</span>
            <span className="text-muted-foreground font-mono font-normal">
              保留 {offline.hits.length} · 降级 {offline.downgraded_hits.length}
            </span>
          </div>

          <div className="space-y-2 text-xs">
            {offline.hits.length > 0 ? (
              offline.hits.map((h, i) => (
                <div
                  key={`hit-${h.detector_id}-${i}`}
                  className="bg-muted/35 rounded-md border p-2.5"
                >
                  <div className="flex items-center justify-between gap-2">
                    <Badge
                      variant="outline"
                      className={cn(
                        "text-[11px]",
                        labelBadgeClass(h.violation_type),
                      )}
                    >
                      {h.violation_label}
                    </Badge>
                    <span className="font-mono text-[11px] font-medium">
                      置信度 {(h.confidence * 100).toFixed(0)}%
                    </span>
                  </div>
                  <div className="text-muted-foreground mt-1.5 font-mono text-[11px] break-all">
                    {h.detector_id} · {h.reason_code}
                  </div>
                  {h.risk_locations.length > 0 && (
                    <div className="text-muted-foreground mt-1 text-[11px]">
                      定位：
                      {h.risk_locations
                        .slice(0, 3)
                        .map((r) => r.locator || r.text || r.kind)
                        .join("；")}
                    </div>
                  )}
                </div>
              ))
            ) : (
              <div className="text-muted-foreground rounded-md border border-dashed py-3 text-center">
                离线阶段无有效违规命中
              </div>
            )}

            {offline.downgraded_hits.length > 0 && (
              <div className="pt-1">
                <div className="text-muted-foreground mb-1.5 text-[11px] font-medium">
                  已被冲突消解降级/吸收 ({offline.downgraded_hits.length})
                </div>
                <div className="space-y-1.5">
                  {offline.downgraded_hits.map((h, i) => (
                    <div
                      key={`dg-${h.detector_id}-${i}`}
                      className="bg-muted/20 rounded-md border border-dashed p-2 opacity-80"
                    >
                      <div className="flex items-center justify-between">
                        <span className="line-through">
                          {h.violation_label} ({h.violation_type})
                        </span>
                        <span className="font-mono text-[11px]">
                          {(h.confidence * 100).toFixed(0)}%
                        </span>
                      </div>
                      <div className="text-muted-foreground font-mono text-[10px] break-all">
                        {h.detector_id} · {h.reason_code}
                      </div>
                    </div>
                  ))}
                </div>
              </div>
            )}
          </div>
        </div>

        <div className="bg-card rounded-lg border p-3.5">
          <div className="mb-2.5 flex items-center justify-between text-xs font-semibold">
            <span className="flex items-center gap-1.5">
              <SparklesIcon className="size-3.5 text-violet-600" />
              灰区路由与 LLM 复判
            </span>
            <Badge
              variant={llm.llm_called ? "default" : "secondary"}
              className={cn(
                "text-[11px]",
                llm.llm_called &&
                  "bg-violet-600 text-white hover:bg-violet-600",
              )}
            >
              {!llm.enabled ? "未开启" : llm.llm_called ? "已调用" : "离线直出"}
            </Badge>
          </div>
          <div className="space-y-2 text-xs">
            <div className="bg-muted/35 rounded-md border p-2.5">
              <div className="text-muted-foreground text-[11px]">路由判定</div>
              <div className="mt-0.5 font-medium">{llm.trigger_reason_zh}</div>
            </div>
            {llm.llm_called && (
              <div className="bg-muted/35 space-y-1.5 rounded-md border p-2.5">
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <span className="text-muted-foreground">模型 / 判定</span>
                  <span className="font-mono font-medium">
                    {llm.model_name} → {llm.llm_label_zh ?? llm.llm_label}
                    {llm.llm_confidence !== null
                      ? ` (${(llm.llm_confidence * 100).toFixed(0)}%)`
                      : ""}
                  </span>
                </div>
                {llm.llm_reason && (
                  <div className="border-t pt-1.5 leading-relaxed">
                    <span className="text-muted-foreground">复判理由：</span>
                    {llm.llm_reason}
                  </div>
                )}
                <div className="text-muted-foreground border-t pt-1.5 font-mono text-[11px]">
                  耗时 {llm.latency_ms.toFixed(0)} ms · Token{" "}
                  {llm.total_tokens.toLocaleString()} (in={llm.prompt_tokens},
                  out={llm.completion_tokens})
                </div>
              </div>
            )}
            {llm.error && (
              <div className="rounded-md border border-red-500/40 bg-red-500/10 p-2 text-red-700 dark:text-red-300">
                调用异常（已回退离线）：{llm.error}
              </div>
            )}
          </div>
        </div>
      </div>
    </div>
  );
}
