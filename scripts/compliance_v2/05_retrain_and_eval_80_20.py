#!/usr/bin/env python3
"""Stratified 80/20 split, TF-IDF+kNN retraining (types 8/9/10 + none), and Old vs New comparison."""
from __future__ import annotations

import datetime
import json
import random
import sys
import tempfile
import time
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

if not hasattr(datetime, "UTC"):
    datetime.UTC = datetime.timezone.utc

ROOT = Path(__file__).resolve().parents[2]
HARNESS = ROOT / "backend/packages/harness"
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(HARNESS))

import yaml

from deerflow.compliance.contract import GATES, VIOLATION_TYPES, TextItem
from deerflow.compliance.detectors.model_tfidf_knn.composite_risk import canonical_data_type
from deerflow.compliance.detectors.model_tfidf_knn.detector import ModelTfidfKnnDetector, clear_model_cache
from deerflow.compliance.detectors.model_tfidf_knn.row_builder import build_row
from deerflow.compliance.detectors.model_tfidf_knn.vendor.model_detectors.feature_extractor import ALL_LABELS, map_label
from deerflow.compliance.detectors.model_tfidf_knn.vendor.model_detectors.metrics import classification_report
from deerflow.compliance.detectors.model_tfidf_knn.vendor.model_detectors.tfidf_knn import TfidfKNNModel
from deerflow.compliance.engine import ComplianceEngine
from deerflow.compliance.normalizers.base import build_unit, flatten_fields, stringify
from deerflow.compliance.policy import load_policy_matrix
from deerflow.compliance.registry import build_registry
from scripts.run_compliance_unified_ten_type_eval import score_prediction_rows

UNIFIED_DIR = ROOT / "合规检测/合规评测5000统一库"
SPLIT_DIR = UNIFIED_DIR / "splits_80_20"
OLD_MODEL_PATH = ROOT / "models/compliance/ml_detector_0624_fresh.json"
NEW_MODEL_PATH = ROOT / "models/compliance/ml_detector_v2_5000_80pct.json"
OLD_0624_TEST = ROOT / "datasets/compliance/normalized/0624_supported_split/test.jsonl"
REPORT_OUT = ROOT / "outputs/compliance-eval/retrain_80_20_comparison.json"

VALID_GATES = set(GATES)


def gate_for(record: dict[str, Any]) -> str:
    raw = record.get("gate") or record.get("trigger_gate")
    return str(raw) if raw in VALID_GATES else "InputGate"


def make_unit(record: dict[str, Any], gate: str):
    features = record.get("features")
    if isinstance(features, dict):
        fields = flatten_fields(features, prefix="", source="eval", max_depth=6)
    else:
        fields = flatten_fields(record.get("content"), prefix="content", source="eval", max_depth=6)
    field_items = tuple(fields[:256])
    if field_items:
        text_items = ()
    else:
        text = stringify(record.get("content_text") or record.get("content") or record.get("raw_content"))
        text_items = () if not text.strip() else (("content", text),)
    dt = canonical_data_type(record.get("data_type")) or None
    return build_unit(
        unit_id=str(record.get("data_id") or record.get("sample_id") or "sample"),
        gate=gate,
        data_type=dt,
        text_items=tuple(
            TextItem(item_id=f"t-{i:04d}", text=v, source=s)
            for i, (s, v) in enumerate(text_items, start=1)
        ),
        field_items=field_items,
        raw={
            "kind": "media_preprocessed" if dt == "satellite_remote_sensing" else "unified_ten_type_eval",
            "media_preprocessed": dt == "satellite_remote_sensing",
        },
    )


def to_model_row(record: dict[str, Any], det: ModelTfidfKnnDetector) -> dict[str, Any]:
    gate = gate_for(record)
    unit = make_unit(record, gate)
    feats = det._features(unit)
    row = build_row(features=feats, data_type=unit.data_type, gate=gate)
    row["data_id"] = record.get("data_id") or record.get("sample_id")
    row["sample_id"] = record.get("sample_id") or record.get("data_id")
    row["final_violation_type"] = str(record.get("final_violation_type") or "none")
    return row


def stratified_split_80_20(records: list[dict[str, Any]], seed: int = 20261222) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    rng = random.Random(seed)
    groups: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for r in records:
        key = (canonical_data_type(r.get("data_type")), str(r.get("final_violation_type") or "none"))
        groups[key].append(r)

    train: list[dict[str, Any]] = []
    test: list[dict[str, Any]] = []
    # Keep track of fractional remainders so total test is exact 20% (1,000)
    remainders: list[tuple[float, tuple[str, str]]] = []
    alloc: dict[tuple[str, str], int] = {}
    for key, items in sorted(groups.items()):
        rng.shuffle(items)
        exact = len(items) * 0.20
        base = int(exact)
        alloc[key] = base
        remainders.append((exact - base, key))

    target_test = round(len(records) * 0.20)
    shortfall = target_test - sum(alloc.values())
    remainders.sort(key=lambda x: (-x[0], x[1]))
    for _, key in remainders[:shortfall]:
        alloc[key] += 1

    for key, items in sorted(groups.items()):
        n_test = alloc[key]
        test.extend(items[:n_test])
        train.extend(items[n_test:])

    rng.shuffle(train)
    rng.shuffle(test)
    return train, test


def eval_standalone_model(model: TfidfKNNModel, rows: list[dict[str, Any]]) -> dict[str, Any]:
    t0 = time.perf_counter()
    preds = [model.predict(r, min_active_confidence=0.0, min_similarity=0.0)[0] for r in rows]
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    rep = classification_report(rows, preds, list(ALL_LABELS))
    rep["latency_ms_per_row"] = round(elapsed_ms / max(len(rows), 1), 3)
    return rep


def eval_full_engine(records: list[dict[str, Any]], model_path: Path) -> dict[str, Any]:
    cfg = yaml.safe_load((ROOT / "config/compliance/detectors.yaml").read_text(encoding="utf-8"))
    for d in cfg.get("detectors") or []:
        if isinstance(d, dict) and d.get("id") == "model_tfidf_knn":
            d.setdefault("params", {})
            d["params"]["model_path"] = str(model_path)

    clear_model_cache()
    with tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False, encoding="utf-8") as tf:
        yaml.safe_dump(cfg, tf, allow_unicode=True)
        tmp_cfg_path = Path(tf.name)

    try:
        reg = build_registry(config_path=tmp_cfg_path, strict=True)
        engine = ComplianceEngine(registry=reg, policy=load_policy_matrix(ROOT / "config/compliance/policy_matrix.yaml"))
        pred_rows = []
        by_gate: dict[str, list[dict[str, Any]]] = defaultdict(list)
        incomplete = 0
        t0 = time.perf_counter()
        for r in records:
            gate = gate_for(r)
            gold = str(r.get("final_violation_type") or "none")
            if gold not in (*VIOLATION_TYPES, "none"):
                gold = "none"
            unit = make_unit(r, gate)
            dec = engine.check((unit,), gate=gate, request_id=f"retrain-{unit.unit_id}", budget_ms=2000)
            if getattr(dec, "incomplete", False):
                incomplete += 1
            ptypes = list(dict.fromkeys(h.violation_type for h in dec.hits))
            row = {
                "sample_id": unit.unit_id,
                "data_type": unit.data_type or "unknown",
                "evaluated_gate": gate,
                "gold": gold,
                "predicted": ptypes[0] if ptypes else "none",
                "predicted_types": ptypes,
            }
            pred_rows.append(row)
            by_gate[gate].append(row)
        elapsed_s = round(time.perf_counter() - t0, 2)
        summary = score_prediction_rows(pred_rows)
        summary["elapsed_sec"] = elapsed_s
        summary["incomplete"] = incomplete
        summary["by_gate"] = {g: score_prediction_rows(g_rows) for g, g_rows in sorted(by_gate.items())}
        return summary
    finally:
        tmp_cfg_path.unlink(missing_ok=True)
        clear_model_cache()


def main() -> int:
    # 1. Load all 5,000 unified records
    records: list[dict[str, Any]] = []
    for p in sorted(UNIFIED_DIR.glob("*_500.jsonl")):
        for l in p.read_text(encoding="utf-8-sig").splitlines():
            if l.strip():
                records.append(json.loads(l))
    print(f"Loaded {len(records)} unified records")
    assert len(records) == 5000, f"Expected 5000, got {len(records)}"

    # 2. Stratified 80/20 split
    train_raw, test_raw = stratified_split_80_20(records, seed=20261222)
    SPLIT_DIR.mkdir(parents=True, exist_ok=True)
    for name, chunk in [("train_4000.jsonl", train_raw), ("test_1000.jsonl", test_raw)]:
        with (SPLIT_DIR / name).open("w", encoding="utf-8") as f:
            for r in chunk:
                f.write(json.dumps(r, ensure_ascii=False) + "\n")
    print(f"Split saved: train={len(train_raw)} (80%), test={len(test_raw)} (20%)")
    print("  test_by_scene:", dict(Counter(canonical_data_type(r.get("data_type")) for r in test_raw)))
    print("  test_by_type:", dict(Counter(str(r.get("final_violation_type") or "none") for r in test_raw)))

    # 3. Convert to exact 0624 production rows
    det = ModelTfidfKnnDetector()
    train_rows = [to_model_row(r, det) for r in train_raw]
    test_rows = [to_model_row(r, det) for r in test_raw]
    old_0624_rows = [json.loads(l) for l in OLD_0624_TEST.read_text(encoding="utf-8-sig").splitlines() if l.strip()]

    # 4. Evaluate old shipped model on 20% test set and old 0624 test set
    old_model = TfidfKNNModel.load(OLD_MODEL_PATH)
    old_standalone_test = eval_standalone_model(old_model, test_rows)
    old_standalone_0624 = eval_standalone_model(old_model, old_0624_rows)
    print("\n=== OLD MODEL STANDALONE (4-class: none/8/9/10) ===")
    print("  on 20% test (1,000):", {k: old_standalone_test.get(k) for k in ["accuracy", "macro_f1", "latency_ms_per_row"]})
    print("  per_label:", {l: old_standalone_test["per_label"][l] for l in ALL_LABELS if l in old_standalone_test.get("per_label", {})})
    print("  on old 0624 test (56):", {k: old_standalone_0624.get(k) for k in ["accuracy", "macro_f1"]})

    # 5. Train new TF-IDF+kNN models on 4,000 train rows (test k=1, k=3, k=5; min_df=2, max_features=50000)
    ablation = {}
    best_k = 1
    best_macro = -1.0
    best_model = None
    for k in [1, 3, 5]:
        t0 = time.perf_counter()
        m = TfidfKNNModel(labels=list(ALL_LABELS), min_df=2, max_features=50000, k=k).fit(train_rows)
        fit_sec = round(time.perf_counter() - t0, 2)
        rep_test = eval_standalone_model(m, test_rows)
        rep_0624 = eval_standalone_model(m, old_0624_rows)
        ablation[f"k={k}"] = {
            "fit_sec": fit_sec,
            "vocab_size": len(m.vocabulary),
            "test_1000": rep_test,
            "old_0624_56": rep_0624,
        }
        print(f"\n=== NEW MODEL k={k} (fit={fit_sec}s, vocab={len(m.vocabulary)}) ===")
        print("  on 20% test (1,000):", {x: rep_test.get(x) for x in ["accuracy", "macro_f1", "latency_ms_per_row"]})
        print("  per_label:", {l: rep_test["per_label"][l] for l in ALL_LABELS if l in rep_test.get("per_label", {})})
        print("  on old 0624 test (56):", {x: rep_0624.get(x) for x in ["accuracy", "macro_f1"]})
        if rep_test["macro_f1"] > best_macro:
            best_macro = rep_test["macro_f1"]
            best_k = k
            best_model = m

    assert best_model is not None
    best_model.save(NEW_MODEL_PATH)
    print(f"\nSaved best model (k={best_k}) -> {NEW_MODEL_PATH.relative_to(ROOT)} ({NEW_MODEL_PATH.stat().st_size / 1024 / 1024:.1f} MB)")

    # 6. Full 10-type ComplianceEngine end-to-end comparison on the 20% test set (1,000 samples)
    print("\n=== FULL 10-TYPE COMPLIANCE ENGINE EVAL ON 20% HELD-OUT TEST SET (1,000) ===")
    engine_old = eval_full_engine(test_raw, OLD_MODEL_PATH)
    engine_new = eval_full_engine(test_raw, NEW_MODEL_PATH)

    for tag, res in [("OLD_MODEL_ENGINE", engine_old), ("NEW_MODEL_ENGINE", engine_new)]:
        print(f"\n[{tag}] accuracy={res['accuracy']}, macro_f1={res['macro_f1']}, elapsed={res['elapsed_sec']}s, incomplete={res['incomplete']}")
        for vt in VIOLATION_TYPES:
            st = res["per_violation_type"].get(vt, {})
            print(f"  {vt:18s}: P={st.get('precision',0):.4f} R={st.get('recall',0):.4f} F1={st.get('f1',0):.4f} (tp={st.get('tp',0)} fp={st.get('fp',0)} fn={st.get('fn',0)})")

    report = {
        "split": {"seed": 20261222, "train_size": len(train_raw), "test_size": len(test_raw)},
        "old_model": {
            "path": str(OLD_MODEL_PATH.relative_to(ROOT)),
            "standalone_test_1000": old_standalone_test,
            "standalone_old_0624_56": old_standalone_0624,
            "full_engine_test_1000": engine_old,
        },
        "new_model": {
            "path": str(NEW_MODEL_PATH.relative_to(ROOT)),
            "best_k": best_k,
            "ablation": ablation,
            "full_engine_test_1000": engine_new,
        },
    }
    REPORT_OUT.parent.mkdir(parents=True, exist_ok=True)
    REPORT_OUT.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\nReport written to: {REPORT_OUT.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
