import { getBackendBaseURL } from "../config";

export type ComplianceMode = "offline" | "llm_cascade";
export type ComplianceGate = "InputGate" | "ContextGate" | "OutputGate";

export interface ComplianceModeMeta {
  code: ComplianceMode;
  label: string;
  badge: string;
  description: string;
}

export interface ViolationTypeMeta {
  code: string;
  label: string;
  category: string;
  description: string;
}

export interface DataTypeMeta {
  code: string;
  label: string;
}

export interface AvailableModelMeta {
  name: string;
  display_name: string;
  model: string;
}

export interface QaPresetSample {
  id: string;
  title: string;
  expected: string;
  gate: ComplianceGate;
  data_type: string;
  content: string;
}

export interface ComplianceMetaResponse {
  modes: ComplianceModeMeta[];
  gates: ComplianceGate[];
  violation_types: ViolationTypeMeta[];
  data_types: DataTypeMeta[];
  available_models: AvailableModelMeta[];
  default_model: string;
  gray_zone_reasons: Record<string, string>;
  benchmark_summary: {
    dataset: string;
    offline: {
      accuracy: number;
      macro_f1: number;
      avg_ms: number;
      llm_trigger_rate: number;
    };
    llm_cascade: {
      accuracy: number;
      macro_f1: number;
      avg_llm_ms: number;
      llm_trigger_rate: number;
      model: string;
    };
  };
  presets: QaPresetSample[];
}

export interface SerializedHit {
  detector_id: string;
  violation_type: string;
  violation_label: string;
  confidence: number;
  severity: string;
  reason_code: string;
  risk_locations: Array<{
    kind: string;
    locator: string;
    text?: string | null;
    entity_type?: string | null;
  }>;
  evidence: Record<string, unknown>;
}

export interface LinearTopItem {
  label: string;
  label_zh: string;
  probability: number;
}

export interface LlmReviewTrace {
  enabled: boolean;
  triggered: boolean;
  trigger_reason: string;
  trigger_reason_zh: string;
  llm_called: boolean;
  model_name: string | null;
  offline_label: string;
  llm_label: string | null;
  llm_label_zh: string | null;
  llm_confidence: number | null;
  llm_reason: string | null;
  overridden: boolean;
  final_label: string;
  latency_ms: number;
  prompt_tokens: number;
  completion_tokens: number;
  total_tokens: number;
  error: string | null;
}

export interface ComplianceCheckRecord {
  log_id: string;
  timestamp: string;
  mode: ComplianceMode;
  gate: ComplianceGate;
  data_type: string;
  input_preview: string;
  input_content: string;
  final_label: string;
  final_label_zh: string;
  is_violation: boolean;
  decision_status: "violation" | "passed";
  actions: string[];
  total_ms: number;
  offline: {
    verdict: string;
    verdict_zh: string;
    elapsed_ms: number;
    hits: SerializedHit[];
    raw_hits: SerializedHit[];
    downgraded_hits: SerializedHit[];
    warnings: string[];
    detector_timings_ms: Record<string, number>;
    linear_top3: LinearTopItem[];
  };
  llm_review: LlmReviewTrace;
}

export interface ComplianceCompareResponse {
  offline: ComplianceCheckRecord;
  llm_cascade: ComplianceCheckRecord;
  diff: {
    changed: boolean;
    offline_label: string;
    offline_label_zh: string;
    llm_label: string;
    llm_label_zh: string;
    extra_latency_ms: number;
    tokens_used: number;
  };
}

export interface ComplianceLogsStats {
  total_runs: number;
  offline_runs: number;
  llm_mode_runs: number;
  violation_count: number;
  pass_count: number;
  llm_called_count: number;
  llm_overridden_count: number;
  total_tokens: number;
  avg_offline_ms: number;
  avg_llm_ms: number;
}

export interface ComplianceLogsResponse {
  total: number;
  offset: number;
  limit: number;
  items: ComplianceCheckRecord[];
  stats: ComplianceLogsStats;
}

// ---------- Batch / Full-Dataset Evaluation Types ----------

export interface BatchDatasetInfo {
  id: string;
  name: string;
  category: "core" | "scene";
  description: string;
  row_count: number;
  est_offline_sec: number;
  est_llm_calls: number;
}

export interface BatchSceneMetric {
  code: string;
  label: string;
  total: number;
  labeled: number;
  correct: number;
  wrong: number;
  accuracy: number | null;
  offline_accuracy: number | null;
  llm_called: number;
  llm_overridden: number;
}

export interface BatchTypeMetric {
  code: string;
  label: string;
  support: number;
  predicted: number;
  tp: number;
  fp: number;
  fn: number;
  precision: number;
  recall: number;
  f1: number;
}

export interface BatchConfusionPair {
  expected: string;
  expected_zh: string;
  predicted: string;
  predicted_zh: string;
  count: number;
}

export interface BatchEvalMetrics {
  done: number;
  labeled_count: number;
  correct_count: number;
  wrong_count: number;
  violation_count: number;
  pass_count: number;
  exact_accuracy: number | null;
  offline_accuracy: number | null;
  macro_f1: number | null;
  llm_called_count: number;
  llm_trigger_rate: number;
  llm_overridden_count: number;
  total_tokens: number;
  avg_total_ms: number;
  avg_offline_ms: number;
  avg_llm_ms: number;
  per_scene: BatchSceneMetric[];
  per_type: BatchTypeMetric[];
  confusion_top: BatchConfusionPair[];
}

export interface BatchEvalRun {
  run_id: string;
  status: "running" | "completed" | "cancelled" | "failed" | "interrupted";
  created_at: string;
  finished_at: string | null;
  dataset_id: string;
  dataset_name: string;
  mode: ComplianceMode;
  model_name: string | null;
  concurrency: number;
  force_llm: boolean;
  sample_strategy: string;
  scene_filter: string;
  total: number;
  done: number;
  elapsed_sec: number;
  eta_sec: number | null;
  throughput_rps: number;
  error: string | null;
  metrics: BatchEvalMetrics;
}

export interface BatchEvalResultRow extends ComplianceCheckRecord {
  index: number;
  sample_id: string;
  expected_label: string | null;
  expected_label_zh: string | null;
  offline_label: string;
  offline_label_zh: string;
  correct: boolean | null;
  offline_ms: number;
  llm_called: boolean;
  llm_overridden: boolean;
  llm_latency_ms: number;
  llm_tokens: number;
  llm_reason: string | null;
}

export interface BatchEvalResultsResponse {
  total: number;
  offset: number;
  limit: number;
  items: BatchEvalResultRow[];
}

async function readErrorDetail(
  response: Response,
  fallback: string,
): Promise<string> {
  const body = await response.json().catch(() => ({ detail: fallback }));
  return typeof body?.detail === "string" ? body.detail : fallback;
}

export async function getComplianceMeta(): Promise<ComplianceMetaResponse> {
  const res = await fetch(`${getBackendBaseURL()}/api/compliance/meta`, {
    cache: "no-store",
  });
  if (!res.ok) {
    throw new Error(await readErrorDetail(res, "获取合规检测配置失败"));
  }
  return res.json();
}

export async function runComplianceCheck(payload: {
  mode: ComplianceMode;
  gate: ComplianceGate;
  data_type: string;
  content: unknown;
  model_name?: string;
  confidence_threshold?: number;
  force_llm?: boolean;
}): Promise<ComplianceCheckRecord> {
  const res = await fetch(`${getBackendBaseURL()}/api/compliance/check`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
  if (!res.ok) {
    throw new Error(await readErrorDetail(res, "合规检测执行失败"));
  }
  return res.json();
}

export async function compareComplianceModes(payload: {
  gate: ComplianceGate;
  data_type: string;
  content: unknown;
  model_name?: string;
  confidence_threshold?: number;
  force_llm?: boolean;
}): Promise<ComplianceCompareResponse> {
  const res = await fetch(`${getBackendBaseURL()}/api/compliance/compare`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
  if (!res.ok) {
    throw new Error(await readErrorDetail(res, "双模式对比执行失败"));
  }
  return res.json();
}

export async function listComplianceLogs(params: {
  mode?: string;
  gate?: string;
  final_label?: string;
  llm_called?: boolean;
  search?: string;
  limit?: number;
  offset?: number;
}): Promise<ComplianceLogsResponse> {
  const qs = new URLSearchParams();
  if (params.mode && params.mode !== "all") qs.set("mode", params.mode);
  if (params.gate && params.gate !== "all") qs.set("gate", params.gate);
  if (params.final_label && params.final_label !== "all") {
    qs.set("final_label", params.final_label);
  }
  if (params.llm_called !== undefined) {
    qs.set("llm_called", String(params.llm_called));
  }
  if (params.search?.trim()) qs.set("search", params.search.trim());
  qs.set("limit", String(params.limit ?? 100));
  qs.set("offset", String(params.offset ?? 0));

  const res = await fetch(
    `${getBackendBaseURL()}/api/compliance/logs?${qs.toString()}`,
    { cache: "no-store" },
  );
  if (!res.ok) {
    throw new Error(await readErrorDetail(res, "获取检测日志失败"));
  }
  return res.json();
}

export async function clearComplianceLogs(): Promise<{ cleared: boolean }> {
  const res = await fetch(`${getBackendBaseURL()}/api/compliance/logs`, {
    method: "DELETE",
  });
  if (!res.ok) {
    throw new Error(await readErrorDetail(res, "清空日志失败"));
  }
  return res.json();
}

export async function listBatchDatasets(): Promise<{
  datasets: BatchDatasetInfo[];
}> {
  const res = await fetch(
    `${getBackendBaseURL()}/api/compliance/batch/datasets`,
    { cache: "no-store" },
  );
  if (!res.ok) {
    throw new Error(await readErrorDetail(res, "获取内置评测数据集失败"));
  }
  return res.json();
}

export async function startBatchEvalRun(payload: {
  dataset_id?: string;
  uploaded_jsonl?: string;
  uploaded_name?: string;
  mode: ComplianceMode;
  model_name?: string;
  limit?: number;
  sample_strategy?: "stratified" | "head";
  scene_filter?: string;
  concurrency?: number;
  force_llm?: boolean;
}): Promise<BatchEvalRun> {
  const res = await fetch(`${getBackendBaseURL()}/api/compliance/batch/runs`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
  if (!res.ok) {
    throw new Error(await readErrorDetail(res, "启动全量评测任务失败"));
  }
  return res.json();
}

export async function listBatchEvalRuns(
  limit = 25,
): Promise<{ runs: BatchEvalRun[] }> {
  const res = await fetch(
    `${getBackendBaseURL()}/api/compliance/batch/runs?limit=${limit}`,
    { cache: "no-store" },
  );
  if (!res.ok) {
    throw new Error(await readErrorDetail(res, "获取历史批量任务失败"));
  }
  return res.json();
}

export async function getBatchEvalRun(runId: string): Promise<BatchEvalRun> {
  const res = await fetch(
    `${getBackendBaseURL()}/api/compliance/batch/runs/${encodeURIComponent(runId)}`,
    { cache: "no-store" },
  );
  if (!res.ok) {
    throw new Error(await readErrorDetail(res, "获取批量评测进度失败"));
  }
  return res.json();
}

export async function cancelBatchEvalRun(runId: string): Promise<BatchEvalRun> {
  const res = await fetch(
    `${getBackendBaseURL()}/api/compliance/batch/runs/${encodeURIComponent(runId)}/cancel`,
    { method: "POST" },
  );
  if (!res.ok) {
    throw new Error(await readErrorDetail(res, "停止评测任务失败"));
  }
  return res.json();
}

export async function deleteBatchEvalRun(
  runId: string,
): Promise<{ deleted: boolean; run_id: string }> {
  const res = await fetch(
    `${getBackendBaseURL()}/api/compliance/batch/runs/${encodeURIComponent(runId)}`,
    { method: "DELETE" },
  );
  if (!res.ok) {
    throw new Error(await readErrorDetail(res, "删除批量任务失败"));
  }
  return res.json();
}

export async function listBatchEvalResults(
  runId: string,
  params: {
    status?:
      | "all"
      | "wrong"
      | "correct"
      | "llm_overridden"
      | "llm_called"
      | "violation";
    scene?: string;
    expected_label?: string;
    final_label?: string;
    search?: string;
    limit?: number;
    offset?: number;
  },
): Promise<BatchEvalResultsResponse> {
  const qs = new URLSearchParams();
  if (params.status && params.status !== "all") qs.set("status", params.status);
  if (params.scene && params.scene !== "all") qs.set("scene", params.scene);
  if (params.expected_label && params.expected_label !== "all") {
    qs.set("expected_label", params.expected_label);
  }
  if (params.final_label && params.final_label !== "all") {
    qs.set("final_label", params.final_label);
  }
  if (params.search?.trim()) qs.set("search", params.search.trim());
  qs.set("limit", String(params.limit ?? 50));
  qs.set("offset", String(params.offset ?? 0));

  const res = await fetch(
    `${getBackendBaseURL()}/api/compliance/batch/runs/${encodeURIComponent(runId)}/results?${qs.toString()}`,
    { cache: "no-store" },
  );
  if (!res.ok) {
    throw new Error(await readErrorDetail(res, "加载批量评测明细失败"));
  }
  return res.json();
}

export function getBatchExportUrl(
  runId: string,
  format: "csv" | "jsonl",
  onlyWrong = false,
): string {
  const qs = new URLSearchParams({
    format,
    only_wrong: String(onlyWrong),
  });
  return `${getBackendBaseURL()}/api/compliance/batch/runs/${encodeURIComponent(runId)}/export?${qs.toString()}`;
}
