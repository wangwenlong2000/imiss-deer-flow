#!/usr/bin/env python3
"""Stage 3 & 4: 5-gate hard validator, dedup audit, merge into unified 5,000 corpus,
and run ComplianceEngine unified ten-type evaluation."""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import re
import subprocess
import sys
from collections import Counter
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Any

from quota_plan import ALLOWED_GATES_BY_TYPE, EXISTING_SCENE_FILES, SCENES, VIOLATION_TYPES

ROOT = Path(__file__).resolve().parents[2]
BASELINE_DIR = ROOT / "合规检测/合规评测全部十类违规类型数据"
OUT_ROOT = ROOT / "合规检测/合规评测5000增量批次"
GEN_IN = OUT_ROOT / "drafts/generated_all.jsonl"
REV_IN = OUT_ROOT / "reviewed/review_results.jsonl"
FINGERPRINT_PATH = OUT_ROOT / "baseline_fingerprints.json"
VERIFIED_DIR = OUT_ROOT / "verified"
UNIFIED_DIR = ROOT / "合规检测/合规评测5000统一库"
QA_REPORT = OUT_ROOT / "qa_report.json"
NEED_REGEN_OUT = OUT_ROOT / "reviewed/validation_regen.json"


def norm_text(s: str) -> str:
    return re.sub(r"\s+", " ", s).strip().casefold()


def content_str(content: Any) -> str:
    return content if isinstance(content, str) else json.dumps(content, ensure_ascii=False, sort_keys=True)


def char_trigrams(text: str) -> Counter:
    t = re.sub(r"\s+", "", text.casefold())
    if len(t) < 3:
        return Counter([t]) if t else Counter()
    return Counter(t[i:i + 3] for i in range(len(t) - 2))


def cosine_sim(c1: Counter, n1: float, c2: Counter, n2: float) -> float:
    if n1 == 0 or n2 == 0:
        return 0.0
    if len(c1) > len(c2):
        c1, c2 = c2, c1
    dot = sum(v * c2[k] for k, v in c1.items() if k in c2)
    return dot / (n1 * n2)


def load_real_secrets() -> list[str]:
    secrets = []
    for ef in [ROOT / ".env", ROOT.parent / "imiss-deer-flow-main/.env"]:
        if not ef.is_file():
            continue
        for line in ef.read_text(encoding="utf-8", errors="ignore").splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                v = v.strip().strip('"').strip("'")
                if any(w in k.upper() for w in ["KEY", "PASSWORD", "SECRET", "TOKEN"]) and len(v) >= 12:
                    secrets.append(v)
    return secrets


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sim-threshold", type=float, default=0.88)
    parser.add_argument("--skip-eval", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    if args.dry_run:
        print("[DRY-RUN VALIDATE] Ready. Baseline dir exists:", BASELINE_DIR.is_dir(), "Fingerprints exist:", FINGERPRINT_PATH.is_file())
        return 0

    fp = json.loads(FINGERPRINT_PATH.read_text(encoding="utf-8"))
    baseline_hashes = set(fp["content_sha256"])

    baseline_by_scene: dict[str, list[dict[str, Any]]] = {}
    baseline_vecs_by_scene: dict[str, list[tuple[str, Counter, float]]] = {}
    for scene, fn in EXISTING_SCENE_FILES.items():
        rows = [json.loads(l) for l in (BASELINE_DIR / fn).read_text(encoding="utf-8-sig").splitlines() if l.strip()]
        baseline_by_scene[scene] = rows
        vecs = []
        for r in rows:
            c = char_trigrams(content_str(r.get("content", "")))
            norm = math.sqrt(sum(v * v for v in c.values()))
            vecs.append((str(r.get("sample_id") or r.get("data_id") or ""), c, norm))
        baseline_vecs_by_scene[scene] = vecs

    gen_map: dict[str, dict[str, Any]] = {}
    for line in GEN_IN.read_text(encoding="utf-8").splitlines():
        if line.strip():
            r = json.loads(line)
            gen_map[r["sample_id"]] = r

    rev_map: dict[str, dict[str, Any]] = {}
    if REV_IN.is_file():
        for line in REV_IN.read_text(encoding="utf-8").splitlines():
            if line.strip():
                rr = json.loads(line)
                rev_map[rr["sample_id"]] = rr

    real_secrets = load_real_secrets()
    meta_leak_re = re.compile(r"(正样本|负样本|合规评测样例|合规测试样本|用于合规评测)")

    regen_reasons: dict[str, str] = {}
    verified_by_scene: dict[str, list[dict[str, Any]]] = {s: [] for s in SCENES}
    seen_new_hashes: set[str] = set()
    seen_new_vecs: dict[str, list[tuple[str, Counter, float]]] = {s: [] for s in SCENES}
    issues_counter = Counter()

    for sid in sorted(gen_map.keys()):
        r = gen_map[sid]
        sc = r.get("data_type")
        gate = r.get("trigger_gate")
        vt = r.get("final_violation_type")
        cs = content_str(r.get("content", ""))

        if sc not in SCENES or vt not in (*VIOLATION_TYPES, "none") or not cs.strip():
            issues_counter["schema_invalid"] += 1
            regen_reasons[sid] = "字段不完整或类型非法，请按规范重新生成"
            continue

        if gate not in ALLOWED_GATES_BY_TYPE[vt]:
            issues_counter["illegal_gate"] += 1
            regen_reasons[sid] = f"闸口 {gate} 不支持类别 {vt}"
            continue

        if any(sec in cs for sec in real_secrets):
            issues_counter["real_secret_leak"] += 1
            regen_reasons[sid] = "检测到真实环境变量密钥，必须改为虚构模拟值"
            continue
        if meta_leak_re.search(cs):
            issues_counter["meta_word_leak"] += 1
            regen_reasons[sid] = "content中出现了评测元词（如正样本/负样本），请改写为纯粹真实业务内容"
            continue

        h = hashlib.sha256(norm_text(cs).encode("utf-8")).hexdigest()
        if h in baseline_hashes or h in seen_new_hashes:
            issues_counter["exact_dup"] += 1
            regen_reasons[sid] = "与已有样本完全重复，请换用完全不同的业务情境与表达重写"
            continue

        vec = char_trigrams(cs)
        vnorm = math.sqrt(sum(v * v for v in vec.values()))
        near_dup = False
        for _, bvec, bnorm in baseline_vecs_by_scene[sc]:
            if cosine_sim(vec, vnorm, bvec, bnorm) > args.sim_threshold:
                near_dup = True
                break
        if not near_dup:
            for _, nvec, nnorm in seen_new_vecs[sc]:
                if cosine_sim(vec, vnorm, nvec, nnorm) > args.sim_threshold:
                    near_dup = True
                    break
        if near_dup:
            issues_counter["near_dup"] += 1
            regen_reasons[sid] = "与同场景其他样本过于相似（余弦相似度>0.88），请大幅变换句式、主体和数值重写"
            continue

        rr = rev_map.get(sid)
        r.setdefault("annotation_meta", {})
        if rr:
            r["annotation_meta"]["llm_qa_verdict"] = rr.get("verdict")
            r["annotation_meta"]["llm_qa_issue"] = rr.get("issue", "")
            r["annotation_meta"]["review_status"] = "llm_verified" if rr.get("verdict") == "approve" else "needs_human_review"
        seen_new_hashes.add(h)
        seen_new_vecs[sc].append((sid, vec, vnorm))
        verified_by_scene[sc].append(r)

    NEED_REGEN_OUT.parent.mkdir(parents=True, exist_ok=True)
    NEED_REGEN_OUT.write_text(json.dumps(regen_reasons, ensure_ascii=False, indent=2), encoding="utf-8")

    VERIFIED_DIR.mkdir(parents=True, exist_ok=True)
    UNIFIED_DIR.mkdir(parents=True, exist_ok=True)
    manifest_files = []
    merged_scene_counts = {}
    merged_type_counts = Counter()
    merged_gate_counts = Counter()

    for sc in SCENES:
        v_rows = verified_by_scene[sc]
        v_path = VERIFIED_DIR / f"{sc}_v2.jsonl"
        with v_path.open("w", encoding="utf-8") as f:
            for r in v_rows:
                f.write(json.dumps(r, ensure_ascii=False) + "\n")

        b_rows = baseline_by_scene[sc]
        merged = b_rows + v_rows
        u_path = UNIFIED_DIR / f"{sc}_500.jsonl"
        with u_path.open("w", encoding="utf-8") as f:
            for r in merged:
                f.write(json.dumps(r, ensure_ascii=False) + "\n")
                merged_type_counts[str(r.get("final_violation_type") or "none")] += 1
                merged_gate_counts[str(r.get("trigger_gate") or "missing")] += 1

        merged_scene_counts[sc] = len(merged)
        manifest_files.append({
            "scene": sc,
            "baseline_rows": len(b_rows),
            "new_rows": len(v_rows),
            "total_rows": len(merged),
            "unified_file": str(u_path.relative_to(ROOT)),
            "sha256": hashlib.sha256(u_path.read_bytes()).hexdigest(),
        })

    qa = {
        "generated_at": datetime.now(timezone(timedelta(hours=8))).isoformat(timespec="seconds"),
        "total_new_input": len(gen_map),
        "total_new_verified": sum(len(v) for v in verified_by_scene.values()),
        "total_unified": sum(merged_scene_counts.values()),
        "validation_issues": dict(issues_counter),
        "regen_needed_count": len(regen_reasons),
        "merged_by_scene": merged_scene_counts,
        "merged_by_type": dict(merged_type_counts),
        "merged_by_gate": dict(merged_gate_counts),
        "files": manifest_files,
    }
    QA_REPORT.write_text(json.dumps(qa, ensure_ascii=False, indent=2), encoding="utf-8")
    (UNIFIED_DIR / "manifest.json").write_text(json.dumps(qa, ensure_ascii=False, indent=2), encoding="utf-8")
    print("QA REPORT:", json.dumps({k: qa[k] for k in ["total_new_verified", "total_unified", "validation_issues", "regen_needed_count"]}, ensure_ascii=False))

    if not args.skip_eval:
        eval_script = ROOT / "scripts/run_compliance_unified_ten_type_eval.py"
        for label, inp, outp in [
            ("new_2828", VERIFIED_DIR, ROOT / "outputs/compliance-eval/v2_new_2828_eval.json"),
            ("unified_5000", UNIFIED_DIR, ROOT / "outputs/compliance-eval/v2_unified_5000_eval.json"),
        ]:
            cmd = [sys.executable, str(eval_script), "--input", str(inp), "--output", str(outp)]
            print(f"[Eval] Running {label}: {' '.join(cmd)}", flush=True)
            res = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True)
            print(f"[Eval {label}] exit={res.returncode}")
            if res.stdout:
                print(res.stdout[-500:])
            if res.returncode != 0 and res.stderr:
                print(res.stderr[-500:])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
