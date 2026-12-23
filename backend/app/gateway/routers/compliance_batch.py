"""Batch & full-dataset compliance evaluation manager and FastAPI router.

Supports running large-scale compliance evaluations directly from the QA console:
- Built-in server datasets (4,000 blind test, 5,000 unified, 1,000 dev, 220 frozen regression,
  plus 10 individual 500-row scene datasets)
- Uploaded custom JSONL files (labeled or unlabeled)
- Pure offline (~10ms/row) and offline + gray-zone LLM cascade (multi-threaded)
- Live progress polling, per-scene accuracy, per-type P/R/F1, top confusion pairs,
  drill-down per-row execution traces, cancellation, and CSV/JSONL export.
"""

from __future__ import annotations

import csv
import io
import json
import logging
import os
import threading
import time
import uuid
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal

from fastapi import APIRouter, HTTPException, Query
from fastapi.responses import PlainTextResponse
from pydantic import BaseModel, Field

from deerflow.compliance.contract import GATES, VIOLATION_TYPES, TextItem
from deerflow.compliance.llm_cascade import assess_gray_zone, run_llm_cascade_review
from deerflow.compliance.normalizers.base import build_unit, flatten_fields, stringify

logger = logging.getLogger(__name__)

batch_router = APIRouter(prefix="/batch", tags=["compliance-batch"])

VALID_GATES = set(GATES)
VALID_VIOLATIONS = set(VIOLATION_TYPES)

DATA_TYPE_ALIASES: dict[str, str] = {
    "telecom": "phone_network",
    "remote_sensing": "satellite_remote_sensing",
    "trajectory": "spatiotemporal_trajectory",
    "yearbook": "statistical_yearbook",
    "policy": "policy_regulation",
    "code": "program_code",
    "video": "video_monitoring",
    "traffic": "traffic_flow",
    "network": "network_flow",
    "streetview": "street_view",
}

SCENE_ORDER: list[tuple[str, str]] = [
    ("network_flow", "网络流量"),
    ("phone_network", "电话网络"),
    ("policy_regulation", "政策法规"),
    ("program_code", "程序代码"),
    ("satellite_remote_sensing", "卫星遥感"),
    ("spatiotemporal_trajectory", "时空轨迹"),
    ("statistical_yearbook", "统计年鉴"),
    ("street_view", "街景图像"),
    ("traffic_flow", "交通流量"),
    ("video_monitoring", "视频监控"),
]
SCENE_LABEL_MAP: dict[str, str] = dict(SCENE_ORDER)


def _get_router_helpers():
    from app.gateway.routers.compliance import (
        VIOLATION_LABEL_MAP,
        _get_offline_engine,
        _list_available_models,
        _repo_root,
        _serialize_hit,
    )

    return (
        VIOLATION_LABEL_MAP,
        _get_offline_engine,
        _list_available_models,
        _repo_root,
        _serialize_hit,
    )


def _batch_root_dir() -> Path:
    _, _, _, _repo_root, _ = _get_router_helpers()
    root = _repo_root() / "logs" / "compliance_batch_runs"
    root.mkdir(parents=True, exist_ok=True)
    return root


def _canonical_data_type(raw: Any) -> str | None:
    if not raw:
        return None
    s = str(raw).strip()
    if not s or s == "auto":
        return None
    return DATA_TYPE_ALIASES.get(s, s)


def _canonical_expected_label(record: dict[str, Any]) -> str | None:
    for key in ("final_violation_type", "expected_label", "expected", "label", "ground_truth"):
        val = record.get(key)
        if val is not None and str(val).strip() != "":
            s = str(val).strip()
            if s.lower() in {"none", "pass", "safe", "normal", "negative", "合规", "无"}:
                return "none"
            if s in VALID_VIOLATIONS:
                return s
            return s
    exp_types = record.get("expected_types")
    if isinstance(exp_types, list):
        clean = [str(x).strip() for x in exp_types if str(x).strip()]
        if not clean:
            return "none"
        return clean[0]
    if "is_positive" in record and record["is_positive"] is False:
        return "none"
    return None


def _gate_for(record: dict[str, Any]) -> str:
    raw = record.get("gate") or record.get("trigger_gate")
    return str(raw) if raw in VALID_GATES else "InputGate"


def _make_eval_unit(record: dict[str, Any], gate: str, fallback_id: str) -> tuple[Any, str, str | None]:
    """Match official 20/80 evaluation unit construction so offline/LLM metrics stay exact."""
    features = record.get("features")
    content_obj = record.get("content")
    if isinstance(features, dict):
        fields = flatten_fields(features, prefix="", source="eval", max_depth=6)
        raw_preview = json.dumps(features, ensure_ascii=False)
    else:
        if isinstance(content_obj, (dict, list)):
            fields = flatten_fields(content_obj, prefix="content", source="eval", max_depth=6)
            raw_preview = json.dumps(content_obj, ensure_ascii=False)
        else:
            parsed: Any = None
            text_val = stringify(record.get("content_text") or content_obj or record.get("raw_content"))
            raw_preview = text_val
            stripped = text_val.strip()
            if stripped.startswith("{") or stripped.startswith("["):
                try:
                    parsed = json.loads(stripped)
                except Exception:
                    parsed = None
            if isinstance(parsed, dict):
                fields = flatten_fields(parsed, prefix="content", source="eval", max_depth=6)
            else:
                fields = []

    field_items = tuple(fields[:256])
    if field_items:
        text_items: tuple[TextItem, ...] = ()
    else:
        text = stringify(record.get("content_text") or content_obj or record.get("raw_content"))
        text_items = (TextItem(item_id="t-0001", text=text, source="content"),) if text.strip() else ()

    dt = _canonical_data_type(record.get("data_type") or record.get("original_data_type"))
    unit_id = str(record.get("data_id") or record.get("sample_id") or fallback_id)
    unit = build_unit(
        unit_id=unit_id,
        gate=gate,  # type: ignore[arg-type]
        data_type=dt,
        text_items=text_items,
        field_items=field_items,
        raw={
            "kind": "media_preprocessed" if dt == "satellite_remote_sensing" else "unified_ten_type_eval",
            "media_preprocessed": dt == "satellite_remote_sensing",
        },
    )
    return unit, raw_preview, dt


def _count_jsonl_lines(paths: list[Path]) -> int:
    total = 0
    for p in paths:
        if not p.exists():
            continue
        with p.open("rb") as fh:
            for line in fh:
                if line.strip():
                    total += 1
    return total


def _dataset_catalog() -> list[dict[str, Any]]:
    _, _, _, _repo_root, _ = _get_router_helpers()
    root = _repo_root()
    unified_dir = root / "合规检测" / "合规评测5000统一库"
    frozen_paths = [
        root / "datasets/compliance/type12_frozen_test/struct_id_test_44.jsonl",
        root / "datasets/compliance/type12_frozen_test/geo_loc_test_40.jsonl",
        root / "datasets/compliance/type45_frozen_test/4_5_test_20pct.jsonl",
        root / "datasets/compliance/normalized/0624_supported_split/test.jsonl",
    ]
    all_scene_paths = [unified_dir / f"{code}_500.jsonl" for code, _ in SCENE_ORDER]

    defs: list[dict[str, Any]] = [
        {
            "id": "test_4000",
            "name": "80% 盲测全量集（4,000 条 · 推荐）",
            "category": "core",
            "description": "10 类业务场景 × 400 条独立盲测集，与官方 89.75%（离线）/ 93.97%（LLM 复判）基准口径完全一致。",
            "paths": [unified_dir / "splits_20_80" / "test_4000.jsonl"],
        },
        {
            "id": "unified_5000",
            "name": "十场景统一全量库（5,000 条）",
            "category": "core",
            "description": "覆盖全部 10 类业务场景、每场景 500 条的完整合规数据集。",
            "paths": all_scene_paths,
        },
        {
            "id": "dev_1000",
            "name": "20% 开发验证集（1,000 条）",
            "category": "core",
            "description": "10 类业务场景 × 100 条开发集，适合快速验证规则/模型改动。",
            "paths": [unified_dir / "splits_20_80" / "dev_1000.jsonl"],
        },
        {
            "id": "frozen_all",
            "name": "历史冻结回归合集（220 条 · 极速）",
            "category": "core",
            "description": "包含 Type 1/2（84 条）、Type 4/5（80 条）与 0624 切分（56 条）三套历史冻结回归集，纯离线约 2 秒完成。",
            "paths": frozen_paths,
        },
    ]

    for code, zh in SCENE_ORDER:
        defs.append(
            {
                "id": f"scene:{code}",
                "name": f"单场景全量：{zh}（500 条）",
                "category": "scene",
                "description": f"{zh} ({code}) 场景全量 500 条合规评测样本。",
                "paths": [unified_dir / f"{code}_500.jsonl"],
            }
        )

    catalog: list[dict[str, Any]] = []
    for d in defs:
        existing_paths = [p for p in d["paths"] if p.exists()]
        if not existing_paths:
            continue
        count = _count_jsonl_lines(existing_paths)
        if count <= 0:
            continue
        catalog.append(
            {
                "id": d["id"],
                "name": d["name"],
                "category": d["category"],
                "description": d["description"],
                "row_count": count,
                "est_offline_sec": max(1, round(count * 0.011)),
                "est_llm_calls": round(count * 0.36),
                "paths": existing_paths,
            }
        )
    return catalog


def _load_records_from_paths(paths: list[Path]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for p in paths:
        if not p.exists():
            continue
        with p.open("r", encoding="utf-8") as fh:
            for line_no, raw_line in enumerate(fh, start=1):
                s = raw_line.strip()
                if not s:
                    continue
                try:
                    obj = json.loads(s)
                    if isinstance(obj, dict):
                        obj.setdefault("_source_file", p.name)
                        obj.setdefault("_source_line", line_no)
                        rows.append(obj)
                except Exception:
                    continue
    return rows


def _parse_uploaded_jsonl(text: str) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for idx, raw_line in enumerate(text.splitlines(), start=1):
        s = raw_line.strip()
        if not s:
            continue
        try:
            obj = json.loads(s)
        except Exception as exc:
            raise HTTPException(
                status_code=400,
                detail=f"上传的 JSONL 第 {idx} 行解析失败：{exc}",
            ) from exc
        if isinstance(obj, dict):
            rows.append(obj)
        else:
            rows.append({"sample_id": f"row-{idx}", "content": obj})
    if not rows:
        raise HTTPException(status_code=400, detail="上传的 JSONL 中没有有效数据行")
    return rows


def _stratified_sample(rows: list[dict[str, Any]], limit: int) -> list[dict[str, Any]]:
    if limit <= 0 or limit >= len(rows):
        return rows
    buckets: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for r in rows:
        dt = _canonical_data_type(r.get("data_type")) or "unknown"
        lbl = _canonical_expected_label(r) or "unlabeled"
        buckets[(dt, lbl)].append(r)

    keys = sorted(buckets.keys())
    selected: list[dict[str, Any]] = []
    offsets = {k: 0 for k in keys}
    while len(selected) < limit:
        progressed = False
        for k in keys:
            if len(selected) >= limit:
                break
            idx = offsets[k]
            if idx < len(buckets[k]):
                selected.append(buckets[k][idx])
                offsets[k] = idx + 1
                progressed = True
        if not progressed:
            break
    return selected


def _compute_metrics(results: list[dict[str, Any]], violation_label_map: dict[str, str]) -> dict[str, Any]:
    done = len(results)
    labeled_rows = [r for r in results if r.get("expected_label") is not None]
    labeled_cnt = len(labeled_rows)
    correct_cnt = sum(1 for r in labeled_rows if r.get("correct") is True)
    offline_correct_cnt = sum(
        1 for r in labeled_rows if r.get("offline_label") == r.get("expected_label")
    )
    wrong_cnt = labeled_cnt - correct_cnt
    violation_cnt = sum(1 for r in results if r.get("is_violation"))
    llm_called_cnt = sum(1 for r in results if r.get("llm_called"))
    llm_overridden_cnt = sum(1 for r in results if r.get("llm_overridden"))
    total_tokens = sum(int(r.get("llm_tokens") or 0) for r in results)
    avg_total_ms = round(sum(float(r.get("total_ms") or 0.0) for r in results) / done, 2) if done else 0.0
    avg_offline_ms = round(sum(float(r.get("offline_ms") or 0.0) for r in results) / done, 2) if done else 0.0
    llm_latencies = [float(r.get("llm_latency_ms") or 0.0) for r in results if r.get("llm_called")]
    avg_llm_ms = round(sum(llm_latencies) / len(llm_latencies), 1) if llm_latencies else 0.0

    # Per-scene summary
    scene_agg: dict[str, dict[str, int]] = defaultdict(
        lambda: {"total": 0, "labeled": 0, "correct": 0, "offline_correct": 0, "wrong": 0, "llm_called": 0, "llm_overridden": 0}
    )
    for r in results:
        sc = r.get("data_type") or "unknown"
        s = scene_agg[sc]
        s["total"] += 1
        if r.get("expected_label") is not None:
            s["labeled"] += 1
            if r.get("correct"):
                s["correct"] += 1
            else:
                s["wrong"] += 1
            if r.get("offline_label") == r.get("expected_label"):
                s["offline_correct"] += 1
        if r.get("llm_called"):
            s["llm_called"] += 1
        if r.get("llm_overridden"):
            s["llm_overridden"] += 1

    per_scene: list[dict[str, Any]] = []
    for sc, s in sorted(scene_agg.items(), key=lambda kv: kv[0]):
        acc = round(s["correct"] / s["labeled"], 4) if s["labeled"] else None
        off_acc = round(s["offline_correct"] / s["labeled"], 4) if s["labeled"] else None
        per_scene.append(
            {
                "code": sc,
                "label": SCENE_LABEL_MAP.get(sc, sc),
                "total": s["total"],
                "labeled": s["labeled"],
                "correct": s["correct"],
                "wrong": s["wrong"],
                "accuracy": acc,
                "offline_accuracy": off_acc,
                "llm_called": s["llm_called"],
                "llm_overridden": s["llm_overridden"],
            }
        )

    # Per-violation-type precision / recall / F1 (10 violation types + none)
    tp: Counter[str] = Counter()
    fp: Counter[str] = Counter()
    fn: Counter[str] = Counter()
    support: Counter[str] = Counter()
    predicted: Counter[str] = Counter()
    confusions: Counter[tuple[str, str]] = Counter()

    for r in labeled_rows:
        exp = str(r["expected_label"])
        pred = str(r["final_label"])
        support[exp] += 1
        predicted[pred] += 1
        if exp == pred:
            tp[exp] += 1
        else:
            fp[pred] += 1
            fn[exp] += 1
            confusions[(exp, pred)] += 1

    all_codes = ["none", *VIOLATION_TYPES]
    per_type: list[dict[str, Any]] = []
    f1_for_macro: list[float] = []
    for code in all_codes:
        sup = support[code]
        pred_c = predicted[code]
        if sup == 0 and pred_c == 0:
            continue
        t = tp[code]
        p = t / (t + fp[code]) if (t + fp[code]) > 0 else 0.0
        rec = t / (t + fn[code]) if (t + fn[code]) > 0 else 0.0
        f1 = (2 * p * rec / (p + rec)) if (p + rec) > 0 else 0.0
        if code != "none" and sup > 0:
            f1_for_macro.append(f1)
        per_type.append(
            {
                "code": code,
                "label": violation_label_map.get(code, code),
                "support": sup,
                "predicted": pred_c,
                "tp": t,
                "fp": fp[code],
                "fn": fn[code],
                "precision": round(p, 4),
                "recall": round(rec, 4),
                "f1": round(f1, 4),
            }
        )

    macro_f1 = round(sum(f1_for_macro) / len(f1_for_macro), 4) if f1_for_macro else None
    exact_acc = round(correct_cnt / labeled_cnt, 4) if labeled_cnt else None
    offline_acc = round(offline_correct_cnt / labeled_cnt, 4) if labeled_cnt else None

    confusion_top = [
        {
            "expected": exp,
            "expected_zh": violation_label_map.get(exp, exp),
            "predicted": pred,
            "predicted_zh": violation_label_map.get(pred, pred),
            "count": cnt,
        }
        for (exp, pred), cnt in confusions.most_common(12)
    ]

    return {
        "done": done,
        "labeled_count": labeled_cnt,
        "correct_count": correct_cnt,
        "wrong_count": wrong_cnt,
        "violation_count": violation_cnt,
        "pass_count": done - violation_cnt,
        "exact_accuracy": exact_acc,
        "offline_accuracy": offline_acc,
        "macro_f1": macro_f1,
        "llm_called_count": llm_called_cnt,
        "llm_trigger_rate": round(llm_called_cnt / done, 4) if done else 0.0,
        "llm_overridden_count": llm_overridden_cnt,
        "total_tokens": total_tokens,
        "avg_total_ms": avg_total_ms,
        "avg_offline_ms": avg_offline_ms,
        "avg_llm_ms": avg_llm_ms,
        "per_scene": per_scene,
        "per_type": per_type,
        "confusion_top": confusion_top,
    }


def _atomic_write_json(path: Path, payload: dict[str, Any]) -> None:
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, path)


class _ActiveRun:
    def __init__(self, run_id: str, meta: dict[str, Any], run_dir: Path) -> None:
        self.run_id = run_id
        self.meta = meta
        self.run_dir = run_dir
        self.cancel_event = threading.Event()
        self.lock = threading.Lock()
        self.results: list[dict[str, Any]] = []


class BatchEvalManager:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._active: dict[str, _ActiveRun] = {}

    def _run_dir(self, run_id: str) -> Path:
        return _batch_root_dir() / run_id

    def start_run(
        self,
        *,
        dataset_id: str,
        dataset_name: str,
        rows: list[dict[str, Any]],
        mode: Literal["offline", "llm_cascade"],
        model_name: str,
        concurrency: int,
        force_llm: bool,
        confidence_threshold: float,
        sample_strategy: str,
        scene_filter: str,
    ) -> dict[str, Any]:
        run_id = f"batch-{datetime.now(timezone.utc).strftime('%Y%m%d-%H%M%S')}-{uuid.uuid4().hex[:6]}"
        run_dir = self._run_dir(run_id)
        run_dir.mkdir(parents=True, exist_ok=True)
        created_at = datetime.now(timezone.utc).isoformat()

        meta: dict[str, Any] = {
            "run_id": run_id,
            "status": "running",
            "created_at": created_at,
            "finished_at": None,
            "dataset_id": dataset_id,
            "dataset_name": dataset_name,
            "mode": mode,
            "model_name": model_name if mode == "llm_cascade" else None,
            "concurrency": concurrency,
            "force_llm": force_llm if mode == "llm_cascade" else False,
            "sample_strategy": sample_strategy,
            "scene_filter": scene_filter,
            "total": len(rows),
            "done": 0,
            "elapsed_sec": 0.0,
            "eta_sec": None,
            "throughput_rps": 0.0,
            "error": None,
            "metrics": _compute_metrics([], {}),
        }
        _atomic_write_json(run_dir / "meta.json", meta)
        (run_dir / "results.jsonl").write_text("", encoding="utf-8")

        active = _ActiveRun(run_id=run_id, meta=meta, run_dir=run_dir)
        with self._lock:
            self._active[run_id] = active

        t = threading.Thread(
            target=self._worker_loop,
            args=(active, rows, mode, model_name, concurrency, force_llm, confidence_threshold),
            daemon=True,
            name=f"compliance-batch-{run_id}",
        )
        t.start()
        return dict(meta)

    def _eval_one(
        self,
        idx: int,
        row: dict[str, Any],
        *,
        engine: Any,
        mode: Literal["offline", "llm_cascade"],
        model_name: str,
        linear_path: Path,
        confidence_threshold: float,
        force_llm: bool,
        violation_label_map: dict[str, str],
        serialize_hit: Any,
    ) -> dict[str, Any]:
        gate = _gate_for(row)
        sample_id = str(row.get("sample_id") or row.get("data_id") or f"row-{idx + 1}")
        expected_label = _canonical_expected_label(row)
        unit, raw_preview, dt = _make_eval_unit(row, gate, sample_id)
        log_id = f"b-{idx + 1:04d}-{uuid.uuid4().hex[:6]}"
        ts = datetime.now(timezone.utc).isoformat()

        t0 = time.perf_counter()
        decision = engine.check(
            (unit,),
            gate=gate,
            request_id=log_id,
            budget_ms=5000,
            origin={"kind": "qa_batch_eval", "mode": mode},
        )
        offline_ms = (time.perf_counter() - t0) * 1000.0

        offline_hits = list(decision.hits)
        raw_hits = list(decision.raw_hits or decision.hits)
        downgraded_hits = list(decision.downgraded_hits)
        offline_label = offline_hits[0].violation_type if offline_hits else "none"

        if mode == "llm_cascade":
            cascade = run_llm_cascade_review(
                unit,
                decision,
                model_name=model_name,
                linear_model_path=linear_path,
                confidence_threshold=confidence_threshold,
                force_llm=force_llm,
            )
            llm_review_dict = cascade.to_dict()
            llm_review_dict["llm_label_zh"] = (
                violation_label_map.get(cascade.llm_label, cascade.llm_label)
                if cascade.llm_label
                else None
            )
            final_label = cascade.final_label
            linear_top3 = list(cascade.linear_top3)
            total_ms = offline_ms + cascade.latency_ms
        else:
            gz = assess_gray_zone(
                unit,
                decision,
                linear_model_path=linear_path,
                force_llm=False,
            )
            llm_review_dict = {
                "enabled": False,
                "triggered": gz.triggered,
                "trigger_reason": gz.reason,
                "trigger_reason_zh": gz.reason_zh,
                "llm_called": False,
                "model_name": None,
                "offline_label": offline_label,
                "llm_label": None,
                "llm_label_zh": None,
                "llm_confidence": None,
                "llm_reason": None,
                "overridden": False,
                "final_label": offline_label,
                "latency_ms": 0.0,
                "prompt_tokens": 0,
                "completion_tokens": 0,
                "total_tokens": 0,
                "error": None,
            }
            final_label = offline_label
            linear_top3 = list(gz.linear_top3)
            total_ms = offline_ms

        is_violation = final_label != "none"
        actions = list(decision.actions) if final_label == offline_label else (
            ["allow"] if final_label == "none" else ["refuse" if final_label in {"political", "illegal_content"} else "warn"]
        )
        if not actions:
            actions = ["allow"] if not is_violation else ["warn"]

        correct = (final_label == expected_label) if expected_label is not None else None
        return {
            "index": idx + 1,
            "sample_id": sample_id,
            "log_id": log_id,
            "timestamp": ts,
            "mode": mode,
            "gate": gate,
            "data_type": dt or "unknown",
            "expected_label": expected_label,
            "expected_label_zh": (
                violation_label_map.get(expected_label, expected_label)
                if expected_label is not None
                else None
            ),
            "offline_label": offline_label,
            "offline_label_zh": violation_label_map.get(offline_label, offline_label),
            "final_label": final_label,
            "final_label_zh": violation_label_map.get(final_label, final_label),
            "correct": correct,
            "is_violation": is_violation,
            "decision_status": "violation" if is_violation else "passed",
            "actions": actions,
            "total_ms": round(total_ms, 2),
            "offline_ms": round(offline_ms, 2),
            "llm_called": bool(llm_review_dict["llm_called"]),
            "llm_overridden": bool(llm_review_dict["overridden"]),
            "llm_latency_ms": round(float(llm_review_dict["latency_ms"]), 1),
            "llm_tokens": int(llm_review_dict["total_tokens"]),
            "llm_reason": llm_review_dict.get("llm_reason"),
            "input_preview": raw_preview[:240],
            "input_content": raw_preview[:4000],
            "offline": {
                "verdict": offline_label,
                "verdict_zh": violation_label_map.get(offline_label, offline_label),
                "elapsed_ms": round(offline_ms, 2),
                "hits": [serialize_hit(h) for h in offline_hits],
                "raw_hits": [serialize_hit(h) for h in raw_hits],
                "downgraded_hits": [serialize_hit(h) for h in downgraded_hits],
                "warnings": list(decision.diagnostics.warnings),
                "detector_timings_ms": {
                    k: round(float(v), 2)
                    for k, v in (decision.diagnostics.detector_timings_ms or {}).items()
                },
                "linear_top3": [
                    {
                        "label": item["label"],
                        "label_zh": violation_label_map.get(item["label"], item["label"]),
                        "probability": item["probability"],
                    }
                    for item in linear_top3
                ],
            },
            "llm_review": llm_review_dict,
        }

    def _worker_loop(
        self,
        active: _ActiveRun,
        rows: list[dict[str, Any]],
        mode: Literal["offline", "llm_cascade"],
        model_name: str,
        concurrency: int,
        force_llm: bool,
        confidence_threshold: float,
    ) -> None:
        violation_label_map, get_offline_engine, _, repo_root, serialize_hit = _get_router_helpers()
        engine = get_offline_engine()
        linear_path = repo_root() / "models/compliance/linear_semantic_v2_20pct.npz"
        results_path = active.run_dir / "results.jsonl"
        meta_path = active.run_dir / "meta.json"
        t_start = time.perf_counter()
        total = len(rows)
        flush_every = 15 if mode == "offline" else 2
        last_flush = time.perf_counter()

        def record_result(rec: dict[str, Any]) -> None:
            nonlocal last_flush
            with active.lock:
                active.results.append(rec)
                with results_path.open("a", encoding="utf-8") as fh:
                    fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
                done = len(active.results)
                now = time.perf_counter()
                if done % flush_every == 0 or done == total or (now - last_flush) >= 1.2:
                    elapsed = max(0.001, now - t_start)
                    rps = done / elapsed
                    eta = max(0.0, (total - done) / rps) if rps > 0 else None
                    active.meta["done"] = done
                    active.meta["elapsed_sec"] = round(elapsed, 2)
                    active.meta["throughput_rps"] = round(rps, 2)
                    active.meta["eta_sec"] = round(eta, 1) if eta is not None else None
                    active.meta["metrics"] = _compute_metrics(active.results, violation_label_map)
                    _atomic_write_json(meta_path, active.meta)
                    last_flush = now

        try:
            if mode == "offline" or concurrency <= 1:
                for idx, row in enumerate(rows):
                    if active.cancel_event.is_set():
                        break
                    rec = self._eval_one(
                        idx,
                        row,
                        engine=engine,
                        mode=mode,
                        model_name=model_name,
                        linear_path=linear_path,
                        confidence_threshold=confidence_threshold,
                        force_llm=force_llm,
                        violation_label_map=violation_label_map,
                        serialize_hit=serialize_hit,
                    )
                    record_result(rec)
            else:
                workers = max(1, min(16, int(concurrency)))
                with ThreadPoolExecutor(max_workers=workers) as pool:
                    it = iter(enumerate(rows))
                    in_flight = {}

                    def submit_next() -> bool:
                        if active.cancel_event.is_set():
                            return False
                        try:
                            idx, row = next(it)
                        except StopIteration:
                            return False
                        fut = pool.submit(
                            self._eval_one,
                            idx,
                            row,
                            engine=engine,
                            mode=mode,
                            model_name=model_name,
                            linear_path=linear_path,
                            confidence_threshold=confidence_threshold,
                            force_llm=force_llm,
                            violation_label_map=violation_label_map,
                            serialize_hit=serialize_hit,
                        )
                        in_flight[fut] = idx
                        return True

                    for _ in range(workers * 2):
                        if not submit_next():
                            break

                    while in_flight:
                        done_futs = []
                        for fut in as_completed(list(in_flight.keys())):
                            done_futs.append(fut)
                            break
                        for fut in done_futs:
                            in_flight.pop(fut, None)
                            try:
                                rec = fut.result()
                                record_result(rec)
                            except Exception as exc:
                                logger.warning("Batch eval row failed: %s", exc)
                            submit_next()

            elapsed = round(time.perf_counter() - t_start, 2)
            with active.lock:
                active.results.sort(key=lambda r: r.get("index", 0))
                status = "cancelled" if active.cancel_event.is_set() else "completed"
                done = len(active.results)
                active.meta["status"] = status
                active.meta["done"] = done
                active.meta["elapsed_sec"] = elapsed
                active.meta["eta_sec"] = 0.0
                active.meta["throughput_rps"] = round(done / max(0.001, elapsed), 2)
                active.meta["finished_at"] = datetime.now(timezone.utc).isoformat()
                active.meta["metrics"] = _compute_metrics(active.results, violation_label_map)
                _atomic_write_json(meta_path, active.meta)
        except Exception as exc:
            logger.exception("Batch evaluation %s crashed", active.run_id)
            with active.lock:
                active.meta["status"] = "failed"
                active.meta["error"] = str(exc)
                active.meta["finished_at"] = datetime.now(timezone.utc).isoformat()
                active.meta["metrics"] = _compute_metrics(active.results, violation_label_map)
                _atomic_write_json(meta_path, active.meta)
        finally:
            with self._lock:
                self._active.pop(active.run_id, None)

    def get_run(self, run_id: str) -> dict[str, Any]:
        with self._lock:
            active = self._active.get(run_id)
        if active is not None:
            with active.lock:
                return json.loads(json.dumps(active.meta, ensure_ascii=False))
        meta_path = self._run_dir(run_id) / "meta.json"
        if not meta_path.exists():
            raise HTTPException(status_code=404, detail=f"未找到批量评测任务：{run_id}")
        data = json.loads(meta_path.read_text(encoding="utf-8"))
        if data.get("status") == "running":
            data["status"] = "interrupted"
        return data

    def list_runs(self, limit: int = 30) -> list[dict[str, Any]]:
        root = _batch_root_dir()
        runs: list[dict[str, Any]] = []
        active_ids: set[str] = set()
        with self._lock:
            for rid, active in self._active.items():
                active_ids.add(rid)
                with active.lock:
                    runs.append(json.loads(json.dumps(active.meta, ensure_ascii=False)))

        for child in root.iterdir():
            if not child.is_dir() or child.name in active_ids:
                continue
            meta_path = child / "meta.json"
            if not meta_path.exists():
                continue
            try:
                data = json.loads(meta_path.read_text(encoding="utf-8"))
                if data.get("status") == "running":
                    data["status"] = "interrupted"
                runs.append(data)
            except Exception:
                continue
        runs.sort(key=lambda x: str(x.get("created_at") or ""), reverse=True)
        return runs[:limit]

    def cancel_run(self, run_id: str) -> dict[str, Any]:
        with self._lock:
            active = self._active.get(run_id)
        if active is None:
            return self.get_run(run_id)
        active.cancel_event.set()
        with active.lock:
            return json.loads(json.dumps(active.meta, ensure_ascii=False))

    def delete_run(self, run_id: str) -> dict[str, Any]:
        with self._lock:
            active = self._active.get(run_id)
        if active is not None:
            active.cancel_event.set()
            raise HTTPException(status_code=409, detail="任务正在运行中，已发送停止信号，请稍后再删除")
        run_dir = self._run_dir(run_id)
        if not run_dir.exists():
            raise HTTPException(status_code=404, detail=f"未找到批量评测任务：{run_id}")
        for f in run_dir.iterdir():
            f.unlink(missing_ok=True)
        run_dir.rmdir()
        return {"deleted": True, "run_id": run_id}

    def read_results(self, run_id: str) -> list[dict[str, Any]]:
        with self._lock:
            active = self._active.get(run_id)
        if active is not None:
            with active.lock:
                return list(active.results)
        results_path = self._run_dir(run_id) / "results.jsonl"
        if not results_path.exists():
            raise HTTPException(status_code=404, detail=f"未找到批量评测结果：{run_id}")
        items: list[dict[str, Any]] = []
        with results_path.open("r", encoding="utf-8") as fh:
            for line in fh:
                s = line.strip()
                if not s:
                    continue
                try:
                    items.append(json.loads(s))
                except Exception:
                    continue
        items.sort(key=lambda r: r.get("index", 0))
        return items


_batch_manager = BatchEvalManager()


class StartBatchEvalRequest(BaseModel):
    dataset_id: str | None = Field(default="test_4000")
    uploaded_jsonl: str | None = Field(default=None, description="Raw JSONL content uploaded by QA tester")
    uploaded_name: str | None = Field(default=None)
    mode: Literal["offline", "llm_cascade"] = Field(default="offline")
    model_name: str | None = Field(default=None)
    limit: int = Field(default=0, ge=0, le=10000, description="0 = full dataset")
    sample_strategy: Literal["stratified", "head"] = Field(default="stratified")
    scene_filter: str = Field(default="all")
    concurrency: int = Field(default=8, ge=1, le=16)
    force_llm: bool = Field(default=False)
    confidence_threshold: float = Field(default=0.85, ge=0.5, le=1.0)


@batch_router.get("/datasets")
async def list_batch_datasets() -> dict[str, Any]:
    catalog = _dataset_catalog()
    return {
        "datasets": [
            {k: v for k, v in d.items() if k != "paths"}
            for d in catalog
        ]
    }


@batch_router.post("/runs")
async def start_batch_eval_run(req: StartBatchEvalRequest) -> dict[str, Any]:
    _, _, list_available_models, _, _ = _get_router_helpers()
    _, default_model = list_available_models()
    chosen_model = req.model_name or default_model

    if req.uploaded_jsonl is not None and req.uploaded_jsonl.strip():
        rows = _parse_uploaded_jsonl(req.uploaded_jsonl)
        dataset_id = "uploaded"
        dataset_name = (req.uploaded_name or "自定义上传 JSONL").strip()
    else:
        catalog = _dataset_catalog()
        match = next((d for d in catalog if d["id"] == req.dataset_id), None)
        if not match:
            raise HTTPException(status_code=404, detail=f"未找到内置数据集：{req.dataset_id}")
        rows = _load_records_from_paths(match["paths"])
        dataset_id = match["id"]
        dataset_name = match["name"]

    if req.scene_filter and req.scene_filter != "all":
        rows = [
            r for r in rows
            if (_canonical_data_type(r.get("data_type") or r.get("original_data_type")) or "unknown") == req.scene_filter
        ]
        if not rows:
            raise HTTPException(status_code=400, detail=f"筛选场景 {req.scene_filter} 后无匹配样本")

    if req.limit > 0 and req.limit < len(rows):
        if req.sample_strategy == "stratified":
            rows = _stratified_sample(rows, req.limit)
        else:
            rows = rows[: req.limit]

    return _batch_manager.start_run(
        dataset_id=dataset_id,
        dataset_name=dataset_name,
        rows=rows,
        mode=req.mode,
        model_name=chosen_model,
        concurrency=req.concurrency,
        force_llm=req.force_llm,
        confidence_threshold=req.confidence_threshold,
        sample_strategy=req.sample_strategy,
        scene_filter=req.scene_filter,
    )


@batch_router.get("/runs")
async def list_batch_eval_runs(limit: int = Query(default=25, ge=1, le=100)) -> dict[str, Any]:
    return {"runs": _batch_manager.list_runs(limit=limit)}


@batch_router.get("/runs/{run_id}")
async def get_batch_eval_run(run_id: str) -> dict[str, Any]:
    return _batch_manager.get_run(run_id)


@batch_router.post("/runs/{run_id}/cancel")
async def cancel_batch_eval_run(run_id: str) -> dict[str, Any]:
    return _batch_manager.cancel_run(run_id)


@batch_router.delete("/runs/{run_id}")
async def delete_batch_eval_run(run_id: str) -> dict[str, Any]:
    return _batch_manager.delete_run(run_id)


@batch_router.get("/runs/{run_id}/results")
async def list_batch_eval_results(
    run_id: str,
    status: Literal["all", "wrong", "correct", "llm_overridden", "llm_called", "violation"] = Query(default="all"),
    scene: str | None = Query(default=None),
    expected_label: str | None = Query(default=None),
    final_label: str | None = Query(default=None),
    search: str | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
) -> dict[str, Any]:
    items = _batch_manager.read_results(run_id)
    q = (search or "").strip().lower()
    filtered: list[dict[str, Any]] = []
    for item in items:
        if status == "wrong" and item.get("correct") is not False:
            continue
        if status == "correct" and item.get("correct") is not True:
            continue
        if status == "llm_overridden" and not item.get("llm_overridden"):
            continue
        if status == "llm_called" and not item.get("llm_called"):
            continue
        if status == "violation" and not item.get("is_violation"):
            continue
        if scene and scene != "all" and item.get("data_type") != scene:
            continue
        if expected_label and expected_label != "all" and item.get("expected_label") != expected_label:
            continue
        if final_label and final_label != "all" and item.get("final_label") != final_label:
            continue
        if q:
            hay = " ".join(
                [
                    str(item.get("sample_id") or ""),
                    str(item.get("input_preview") or ""),
                    str(item.get("expected_label") or ""),
                    str(item.get("expected_label_zh") or ""),
                    str(item.get("final_label") or ""),
                    str(item.get("final_label_zh") or ""),
                    str(item.get("llm_reason") or ""),
                ]
            ).lower()
            if q not in hay:
                continue
        filtered.append(item)

    return {
        "total": len(filtered),
        "offset": offset,
        "limit": limit,
        "items": filtered[offset : offset + limit],
    }


@batch_router.get("/runs/{run_id}/export")
async def export_batch_eval_results(
    run_id: str,
    format: Literal["jsonl", "csv"] = Query(default="jsonl"),
    only_wrong: bool = Query(default=False),
) -> PlainTextResponse:
    items = _batch_manager.read_results(run_id)
    if only_wrong:
        items = [r for r in items if r.get("correct") is False]

    suffix = "-wrong" if only_wrong else ""
    if format == "jsonl":
        body = "\n".join(json.dumps(r, ensure_ascii=False) for r in items)
        return PlainTextResponse(
            content=body,
            media_type="application/x-ndjson; charset=utf-8",
            headers={
                "Content-Disposition": f'attachment; filename="{run_id}{suffix}.jsonl"'
            },
        )

    buf = io.StringIO()
    buf.write("\ufeff")
    writer = csv.writer(buf)
    writer.writerow(
        [
            "序号",
            "样本ID",
            "模式",
            "闸门",
            "业务场景",
            "预期标签",
            "离线初筛",
            "最终判定",
            "是否正确",
            "调用LLM",
            "LLM改判",
            "总耗时(ms)",
            "LLM Token",
            "灰区判定原因",
            "LLM复判理由",
            "内容摘要",
        ]
    )
    for r in items:
        writer.writerow(
            [
                r.get("index"),
                r.get("sample_id"),
                r.get("mode"),
                r.get("gate"),
                SCENE_LABEL_MAP.get(str(r.get("data_type")), r.get("data_type")),
                r.get("expected_label_zh") or r.get("expected_label") or "未标注",
                r.get("offline_label_zh") or r.get("offline_label"),
                r.get("final_label_zh") or r.get("final_label"),
                "正确" if r.get("correct") is True else ("错判" if r.get("correct") is False else "未标注"),
                "是" if r.get("llm_called") else "否",
                "是" if r.get("llm_overridden") else "否",
                r.get("total_ms"),
                r.get("llm_tokens"),
                r.get("llm_review", {}).get("trigger_reason_zh") or "",
                r.get("llm_reason") or "",
                r.get("input_preview") or "",
            ]
        )
    return PlainTextResponse(
        content=buf.getvalue(),
        media_type="text/csv; charset=utf-8",
        headers={
            "Content-Disposition": f'attachment; filename="{run_id}{suffix}.csv"'
        },
    )
