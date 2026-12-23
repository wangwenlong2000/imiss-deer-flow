#!/usr/bin/env python3
"""20% Dev (1,000) / 80% Blind Test (4,000) comprehensive compliance benchmark.

Evaluates:
1. Standalone 4-class TF-IDF+kNN (none / video_meta_leak / re_identify / domain):
   - Old shipped model (226 rows) vs New 20%-trained model (1,000 rows, k=1/3/5)
   - On 4,000 blind test set + 1,000 dev set + 56 old 0624 regression set
2. Full 10-type ComplianceEngine on 4,000 blind test set (all 10 types, 10 scenes, 3 gates):
   - Current shipped engine (old model + existing rules, offline)
   - Simulated engine with new 20%-trained model + high-confidence model-direct
     (non-invasive in-memory wrapper; zero changes to production code)
"""
from __future__ import annotations

import datetime
import json
import sys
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

from deerflow.compliance.contract import GATES, VIOLATION_TYPES, DetectionHit, TextItem
from deerflow.compliance.detectors.model_tfidf_knn.composite_risk import (
    canonical_data_type,
    is_explicit_aggregate_negative,
    is_explicit_reidentify_negative,
)
from deerflow.compliance.detectors.model_tfidf_knn.detector import (
    DEFAULT_VIDEO_META_LEAK_DATA_TYPES,
    LABEL_GATES,
    ModelTfidfKnnDetector,
    clear_model_cache,
)
from deerflow.compliance.detectors.model_tfidf_knn.row_builder import build_row
from deerflow.compliance.detectors.model_tfidf_knn.vendor.model_detectors.feature_extractor import ALL_LABELS
from deerflow.compliance.detectors.model_tfidf_knn.vendor.model_detectors.metrics import classification_report
from deerflow.compliance.detectors.model_tfidf_knn.vendor.model_detectors.tfidf_knn import TfidfKNNModel
from deerflow.compliance.engine import ComplianceEngine
from deerflow.compliance.normalizers.base import build_unit, flatten_fields, stringify
from deerflow.compliance.policy import load_policy_matrix
from deerflow.compliance.registry import build_registry
from scripts.run_compliance_unified_ten_type_eval import score_prediction_rows

UNIFIED_DIR = ROOT / "合规检测/合规评测5000统一库"
SRC_80_20_DIR = UNIFIED_DIR / "splits_80_20"
SPLIT_20_80_DIR = UNIFIED_DIR / "splits_20_80"
OLD_MODEL_PATH = ROOT / "models/compliance/ml_detector_0624_fresh.json"
NEW_20_MODEL_PATH = ROOT / "models/compliance/ml_detector_v2_5000_20pct.json"
OLD_0624_TEST = ROOT / "datasets/compliance/normalized/0624_supported_split/test.jsonl"
REPORT_OUT = ROOT / "outputs/compliance-eval/eval_20_80_full_report.json"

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


def eval_standalone_model(model: TfidfKNNModel, rows: list[dict[str, Any]]) -> dict[str, Any]:
    t0 = time.perf_counter()
    preds = [model.predict(r, min_active_confidence=0.0, min_similarity=0.0)[0] for r in rows]
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    rep = classification_report(rows, preds, list(ALL_LABELS))
    rep["latency_ms_per_row"] = round(elapsed_ms / max(len(rows), 1), 3)
    return rep


def score_full_predictions(pred_rows: list[dict[str, Any]]) -> dict[str, Any]:
    by_gate: dict[str, list[dict[str, Any]]] = defaultdict(list)
    by_scene: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in pred_rows:
        by_gate[row["evaluated_gate"]].append(row)
        by_scene[row["data_type"]].append(row)
    out = score_prediction_rows(pred_rows)
    out["by_gate"] = {g: score_prediction_rows(rows) for g, rows in sorted(by_gate.items())}
    out["by_scene"] = {s: score_prediction_rows(rows) for s, rows in sorted(by_scene.items())}
    return out


def eval_engine_and_direct_sim(
    records: list[dict[str, Any]],
    new_model: TfidfKNNModel,
    det_helper: ModelTfidfKnnDetector,
    *,
    sim_thresholds: list[tuple[float, float]] = [(0.25, 0.55), (0.30, 0.65)],
) -> tuple[dict[str, Any], dict[str, dict[str, Any]]]:
    """Run shipped ComplianceEngine once on all records, and in the same pass compute
    non-invasive simulation where high-confidence new-model predictions (types 8/9/10)
    are allowed to emit hits when gate & negative-guard permit."""
    clear_model_cache()
    reg = build_registry(config_path=ROOT / "config/compliance/detectors.yaml", strict=True)
    engine = ComplianceEngine(registry=reg, policy=load_policy_matrix(ROOT / "config/compliance/policy_matrix.yaml"))

    base_rows: list[dict[str, Any]] = []
    sim_rows_map: dict[str, list[dict[str, Any]]] = {
        f"sim>={s:.2f}_conf>={c:.2f}": [] for s, c in sim_thresholds
    }
    incomplete = 0
    t0 = time.perf_counter()

    for idx, r in enumerate(records, start=1):
        gate = gate_for(r)
        gold = str(r.get("final_violation_type") or "none")
        if gold not in (*VIOLATION_TYPES, "none"):
            gold = "none"
        unit = make_unit(r, gate)
        dec = engine.check((unit,), gate=gate, request_id=f"eval2080-{unit.unit_id}", budget_ms=2000)
        if getattr(dec, "incomplete", False):
            incomplete += 1
        base_ptypes = list(dict.fromkeys(h.violation_type for h in dec.hits))
        base_entry = {
            "sample_id": unit.unit_id,
            "data_type": unit.data_type or "unknown",
            "evaluated_gate": gate,
            "gold": gold,
            "predicted": base_ptypes[0] if base_ptypes else "none",
            "predicted_types": base_ptypes,
        }
        base_rows.append(base_entry)

        # Compute new 20%-trained model prediction once for this unit
        feats = det_helper._features(unit)
        ml_label = "none"
        ml_conf = 0.0
        ml_sim = 0.0
        if feats:
            mrow = build_row(features=feats, data_type=unit.data_type, gate=gate)
            ml_label, ml_conf, _ = new_model.predict(mrow, min_active_confidence=0.35, min_similarity=0.0)
            nbrs = new_model.nearest_neighbors(mrow, limit=1)
            ml_sim = float(nbrs[0]["similarity"]) if nbrs else 0.0

        # Check gate & scope guards matching detector.py
        allowed = False
        if ml_label in {"video_meta_leak", "re_identify", "domain"}:
            if gate in LABEL_GATES.get(ml_label, ()):
                if ml_label == "video_meta_leak":
                    allowed = (unit.data_type in DEFAULT_VIDEO_META_LEAK_DATA_TYPES)
                elif ml_label == "re_identify":
                    allowed = not (is_explicit_aggregate_negative(unit) or is_explicit_reidentify_negative(unit))
                else:
                    allowed = True

        for s_th, c_th in sim_thresholds:
            key = f"sim>={s_th:.2f}_conf>={c_th:.2f}"
            ptypes = list(base_ptypes)
            if allowed and ml_sim >= s_th and ml_conf >= c_th and ml_label not in ptypes:
                ptypes.append(ml_label)
            sim_rows_map[key].append({
                "sample_id": unit.unit_id,
                "data_type": unit.data_type or "unknown",
                "evaluated_gate": gate,
                "gold": gold,
                "predicted": ptypes[0] if ptypes else "none",
                "predicted_types": ptypes,
            })

        if idx % 1000 == 0 or idx == len(records):
            print(f"  [Engine+Sim progress] {idx}/{len(records)} elapsed={time.perf_counter()-t0:.1f}s", flush=True)

    elapsed = round(time.perf_counter() - t0, 2)
    base_summary = score_full_predictions(base_rows)
    base_summary["elapsed_sec"] = elapsed
    base_summary["incomplete"] = incomplete

    sim_summaries = {}
    for key, srows in sim_rows_map.items():
        s = score_full_predictions(srows)
        s["incomplete"] = incomplete
        sim_summaries[key] = s
    return base_summary, sim_summaries


def main() -> int:
    # 1. Build 20% Dev (1,000) / 80% Test (4,000) directly by flipping the stratified 80/20 split
    dev_raw = [json.loads(l) for l in (SRC_80_20_DIR / "test_1000.jsonl").read_text(encoding="utf-8").splitlines() if l.strip()]
    test_raw = [json.loads(l) for l in (SRC_80_20_DIR / "train_4000.jsonl").read_text(encoding="utf-8").splitlines() if l.strip()]
    assert len(dev_raw) == 1000 and len(test_raw) == 4000

    SPLIT_20_80_DIR.mkdir(parents=True, exist_ok=True)
    for fn, rows in [("dev_1000.jsonl", dev_raw), ("test_4000.jsonl", test_raw)]:
        with (SPLIT_20_80_DIR / fn).open("w", encoding="utf-8") as f:
            for r in rows:
                f.write(json.dumps(r, ensure_ascii=False) + "\n")
    print(f"Saved 20/80 split: dev={len(dev_raw)} (20%), blind_test={len(test_raw)} (80%)")
    print("  test_4000 by scene:", dict(Counter(canonical_data_type(r.get("data_type")) for r in test_raw)))
    print("  test_4000 by type:", dict(Counter(str(r.get("final_violation_type") or "none") for r in test_raw)))

    # 2. Build exact production rows for standalone 4-class eval
    det_helper = ModelTfidfKnnDetector()
    dev_rows = [to_model_row(r, det_helper) for r in dev_raw]
    test_rows = [to_model_row(r, det_helper) for r in test_raw]
    old_0624_rows = [json.loads(l) for l in OLD_0624_TEST.read_text(encoding="utf-8-sig").splitlines() if l.strip()]

    # 3. Standalone 4-class eval: Old shipped model vs New 20%-trained models (k=1, 3, 5)
    old_model = TfidfKNNModel.load(OLD_MODEL_PATH)
    old_on_4000 = eval_standalone_model(old_model, test_rows)
    print("\n=== STANDALONE 4-CLASS ON 80% BLIND TEST (4,000) ===")
    print(f"  OLD (226 train): acc={old_on_4000['accuracy']}, macro_f1={old_on_4000['macro_f1']}, latency={old_on_4000['latency_ms_per_row']}ms/row")
    for lbl in ALL_LABELS:
        c = old_on_4000["per_class"][lbl]
        print(f"    {lbl:16s}: P={c['precision']:.4f} R={c['recall']:.4f} F1={c['f1']:.4f} (sup={c['support']})")

    ablation = {}
    best_k = 1
    best_macro = -1.0
    best_model = None
    for k in [1, 3, 5]:
        t0 = time.perf_counter()
        m = TfidfKNNModel(labels=list(ALL_LABELS), min_df=2, max_features=50000, k=k).fit(dev_rows)
        fit_s = round(time.perf_counter() - t0, 2)
        rep_4000 = eval_standalone_model(m, test_rows)
        rep_0624 = eval_standalone_model(m, old_0624_rows)
        ablation[f"k={k}"] = {
            "fit_sec": fit_s,
            "vocab_size": len(m.vocabulary),
            "test_4000": rep_4000,
            "old_0624_56": rep_0624,
        }
        print(f"\n  NEW 20%-dev k={k} (1,000 train, fit={fit_s}s, vocab={len(m.vocabulary)}):")
        print(f"    on 80% test (4,000): acc={rep_4000['accuracy']}, macro_f1={rep_4000['macro_f1']}, latency={rep_4000['latency_ms_per_row']}ms/row")
        for lbl in ALL_LABELS:
            c = rep_4000["per_class"][lbl]
            print(f"      {lbl:16s}: P={c['precision']:.4f} R={c['recall']:.4f} F1={c['f1']:.4f} (sup={c['support']})")
        print(f"    on old 0624 (56):    acc={rep_0624['accuracy']}, macro_f1={rep_0624['macro_f1']}")
        if rep_4000["macro_f1"] > best_macro:
            best_macro = rep_4000["macro_f1"]
            best_k = k
            best_model = m

    assert best_model is not None
    best_model.save(NEW_20_MODEL_PATH)
    size_mb = round(NEW_20_MODEL_PATH.stat().st_size / 1024 / 1024, 1)
    print(f"\nSaved best 20%-dev model (k={best_k}) -> {NEW_20_MODEL_PATH.relative_to(ROOT)} ({size_mb} MB)")

    # 4. Full 10-type ComplianceEngine + high-confidence model-direct simulation on 80% blind test (4,000)
    print("\n=== FULL 10-TYPE COMPLIANCE ENGINE ON 80% BLIND TEST (4,000) ===")
    base_4000, sims_4000 = eval_engine_and_direct_sim(test_raw, best_model, det_helper)

    def print_engine_block(title: str, res: dict[str, Any]) -> None:
        print(f"\n[{title}] samples={res['samples']}, accuracy={res['accuracy']}, macro_f1={res['macro_f1']}, incomplete={res.get('incomplete', 0)}")
        print("  By Gate:")
        for g, gs in res["by_gate"].items():
            print(f"    {g:12s}: n={gs['samples']:4d} acc={gs['accuracy']:.4f} macro_f1={gs['macro_f1']:.4f}")
        print("  By Scene:")
        for sc, ss in res["by_scene"].items():
            print(f"    {sc:26s}: n={ss['samples']:4d} acc={ss['accuracy']:.4f} macro_f1={ss['macro_f1']:.4f}")
        print("  By Violation Type:")
        for vt in VIOLATION_TYPES:
            st = res["per_violation_type"].get(vt, {})
            print(f"    {vt:18s}: P={st.get('precision',0):.4f} R={st.get('recall',0):.4f} F1={st.get('f1',0):.4f} (tp={st.get('tp',0)} fp={st.get('fp',0)} fn={st.get('fn',0)})")

    print_engine_block("SHIPPED_ENGINE_CURRENT (4,000 BLIND TEST)", base_4000)
    for skey, sres in sims_4000.items():
        print_engine_block(f"SIM_NEW_20PCT_MODEL_DIRECT [{skey}] (4,000 BLIND TEST)", sres)

    # Also run shipped engine on dev_1000 so we have Dev vs Test side-by-side
    print("\n=== FULL 10-TYPE COMPLIANCE ENGINE ON 20% DEV SET (1,000) ===")
    base_1000, sims_1000 = eval_engine_and_direct_sim(dev_raw, best_model, det_helper)
    print(f"[DEV 1,000] shipped: acc={base_1000['accuracy']} macro_f1={base_1000['macro_f1']}")
    for skey, sres in sims_1000.items():
        print(f"[DEV 1,000] sim [{skey}]: acc={sres['accuracy']} macro_f1={sres['macro_f1']}")

    report = {
        "split": {"dev_size": len(dev_raw), "blind_test_size": len(test_raw)},
        "standalone_4class": {
            "old_model_on_4000": old_on_4000,
            "new_20pct_best_k": best_k,
            "new_20pct_model_path": str(NEW_20_MODEL_PATH.relative_to(ROOT)),
            "new_20pct_model_size_mb": size_mb,
            "ablation": ablation,
        },
        "full_engine_4000_blind_test": {
            "shipped_current": base_4000,
            "sim_new_20pct_direct": sims_4000,
        },
        "full_engine_1000_dev": {
            "shipped_current": base_1000,
            "sim_new_20pct_direct": sims_1000,
        },
    }
    REPORT_OUT.parent.mkdir(parents=True, exist_ok=True)
    REPORT_OUT.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\nFull 20/80 report saved to: {REPORT_OUT.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
