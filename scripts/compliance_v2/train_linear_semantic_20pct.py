#!/usr/bin/env python3
"""Train LinearSemanticClassifier strictly on the 20% dev split (dev_1000.jsonl)."""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "backend/packages/harness"))
sys.path.insert(0, str(REPO_ROOT / "scripts"))

import run_compliance_unified_ten_type_eval as ev
from deerflow.compliance.linear_semantic import (
    LinearSemanticClassifier,
    extract_rich_features_from_unit,
    load_linear_model,
)


def main() -> None:
    dev_path = REPO_ROOT / "合规检测/合规评测5000统一库/splits_20_80/dev_1000.jsonl"
    out_path = REPO_ROOT / "models/compliance/linear_semantic_v2_20pct.npz"

    records = [json.loads(line) for line in dev_path.read_text(encoding="utf-8").splitlines() if line.strip()]
    raw_feats = []
    labels = []
    for rec in records:
        gate, _ = ev.gate_for(rec)
        unit = ev.unit_for(rec, gate)
        gold = rec.get("target_violation_type") or rec.get("final_violation_type") or "none"
        if not bool(rec.get("is_positive", True)):
            gold = "none"
        raw_feats.append(extract_rich_features_from_unit(unit))
        labels.append(gold)

    t0 = time.perf_counter()
    model = LinearSemanticClassifier.fit_from_feature_counters(
        raw_feats,
        labels,
        C=28.0,
        alpha_weight=0.50,
        epochs=200,
        lr=5.0,
        min_df=2,
        max_df_ratio=0.60,
        max_features=35000,
    )
    model.save(out_path)
    size_mb = out_path.stat().st_size / (1024 * 1024)
    print(f"Trained strictly on {len(records)} dev rows in {time.perf_counter()-t0:.2f}s -> {out_path} ({size_mb:.2f} MB, vocab={len(model.vocabulary)})")

    t1 = time.perf_counter()
    loaded = load_linear_model(out_path)
    t_load = (time.perf_counter() - t1) * 1000
    t2 = time.perf_counter()
    for rec in records[:200]:
        g, _ = ev.gate_for(rec)
        loaded.predict_unit(ev.unit_for(rec, g))
    t_inf = (time.perf_counter() - t2) * 1000 / 200
    print(f"Cold load: {t_load:.1f} ms | Steady-state inference: {t_inf:.2f} ms/row")


if __name__ == "__main__":
    main()
