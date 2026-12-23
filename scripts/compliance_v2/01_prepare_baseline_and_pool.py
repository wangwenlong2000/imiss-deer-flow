#!/usr/bin/env python3
"""Phase 0 & Phase 1: Build baseline fingerprints from existing 2,172 samples
and extract diverse raw carrier pools (~4,500 items) from ES + local datasets."""
from __future__ import annotations

import base64
import glob
import hashlib
import json
import os
import random
import re
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

from quota_plan import EXISTING_SCENE_FILES, SCENES, build_task_specs

ROOT = Path(__file__).resolve().parents[2]
BASELINE_DIR = ROOT / "合规检测/合规评测全部十类违规类型数据"
OUT_ROOT = ROOT / "合规检测/合规评测5000增量批次"
RAW_POOL_DIR = OUT_ROOT / "raw_pool"
FINGERPRINT_PATH = OUT_ROOT / "baseline_fingerprints.json"
TASK_MANIFEST_PATH = OUT_ROOT / "task_specs_2828.jsonl"

RNG = random.Random(20261222)


def normalize_text(text: str) -> str:
    return re.sub(r"\s+", " ", text).strip().casefold()


def content_to_str(content: Any) -> str:
    if isinstance(content, str):
        return content
    return json.dumps(content, ensure_ascii=False, sort_keys=True)


def text_sha256(text: str) -> str:
    return hashlib.sha256(normalize_text(text).encode("utf-8")).hexdigest()


def load_es_auth() -> tuple[str, dict[str, str]]:
    """Find working ES credentials from repo or sibling .env without printing secrets."""
    candidates = [
        ROOT / ".env",
        ROOT.parent / "imiss-deer-flow-main/.env",
    ]
    for ef in candidates:
        if not ef.is_file():
            continue
        vals = {}
        for line in ef.read_text(encoding="utf-8", errors="ignore").splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                vals[k.strip()] = v.strip().strip('"').strip("'")
        u, p = vals.get("ES_USERNAME"), vals.get("ES_PASSWORD")
        if not (u and p):
            continue
        tok = base64.b64encode(f"{u}:{p}".encode()).decode()
        headers = {"Authorization": f"Basic {tok}"}
        try:
            req = urllib.request.Request("http://127.0.0.1:3128/_cluster/health", headers=headers)
            with urllib.request.urlopen(req, timeout=5) as resp:
                if resp.status == 200:
                    return "http://127.0.0.1:3128", headers
        except Exception:
            continue
    raise RuntimeError("No working Elasticsearch credentials found for 127.0.0.1:3128")


def es_random_sample(es_url: str, headers: dict[str, str], index: str, size: int, query: dict | None = None, seed: int = 20261222) -> list[dict[str, Any]]:
    body = {
        "size": size,
        "query": {
            "function_score": {
                "query": query or {"match_all": {}},
                "random_score": {"seed": seed, "field": "_seq_no"},
            }
        },
    }
    req = urllib.request.Request(
        f"{es_url}/{index}/_search",
        data=json.dumps(body).encode("utf-8"),
        headers={**headers, "Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    return [{"_id": h["_id"], "_index": index, **(h.get("_source") or {})} for h in data.get("hits", {}).get("hits", [])]


def build_baseline_fingerprints() -> dict[str, Any]:
    hashes = set()
    used_captions = set()
    used_frame_paths = set()
    used_source_ids = set()
    per_scene = {}
    total = 0

    for scene, fn in EXISTING_SCENE_FILES.items():
        p = BASELINE_DIR / fn
        cnt = 0
        for line in p.read_text(encoding="utf-8-sig").splitlines():
            line = line.strip()
            if not line:
                continue
            row = json.loads(line)
            cnt += 1
            total += 1
            cs = content_to_str(row.get("content", ""))
            hashes.add(text_sha256(cs))
            c = row.get("content")
            if isinstance(c, dict):
                if c.get("caption"):
                    used_captions.add(normalize_text(str(c["caption"])))
                if c.get("frame_path"):
                    used_frame_paths.add(str(c["frame_path"]))
                if c.get("evidence_id"):
                    used_source_ids.add(str(c["evidence_id"]))
        per_scene[scene] = cnt

    fp = {
        "total_baseline": total,
        "per_scene": per_scene,
        "content_sha256": sorted(hashes),
        "used_captions": sorted(used_captions),
        "used_frame_paths": sorted(used_frame_paths),
        "used_source_ids": sorted(used_source_ids),
    }
    FINGERPRINT_PATH.parent.mkdir(parents=True, exist_ok=True)
    FINGERPRINT_PATH.write_text(json.dumps(fp, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[Phase 0] Baseline fingerprints saved: total={total}, unique_hashes={len(hashes)}")
    return fp


def write_pool(scene: str, items: list[dict[str, Any]]) -> None:
    RAW_POOL_DIR.mkdir(parents=True, exist_ok=True)
    out = RAW_POOL_DIR / f"{scene}.jsonl"
    with out.open("w", encoding="utf-8") as f:
        for it in items:
            f.write(json.dumps(it, ensure_ascii=False) + "\n")
    print(f"  [Pool] {scene}: {len(items)} carriers -> {out.relative_to(ROOT)}")


def extract_all_pools(fp: dict[str, Any]) -> None:
    es_url, headers = load_es_auth()
    used_captions = set(fp["used_captions"])
    used_frames = set(fp["used_frame_paths"])
    print("[Phase 1] Connected to ES, extracting raw carriers for 10 scenes...")

    # 1. satellite_remote_sensing (need 380 -> pool ~560)
    rs_docs = es_random_sample(es_url, headers, "remote-sensing-data", 650, seed=101)
    rs_pool = []
    for d in rs_docs:
        title = str(d.get("title") or d.get("caption") or "").strip()
        if not title or normalize_text(title) in used_captions:
            continue
        meta = d.get("metadata") or {}
        jm = meta.get("json_metadata") if isinstance(meta, dict) else {}
        caps = jm.get("captions") if isinstance(jm, dict) else []
        cap0 = str(caps[0])[:320] if isinstance(caps, list) and caps else str(d.get("description") or "")[:320]
        rs_pool.append({
            "carrier_id": f"es:remote-sensing-data:{d['_id']}",
            "es_index": "remote-sensing-data",
            "es_doc_id": d["_id"],
            "title": title,
            "caption": cap0,
            "location": meta.get("location") if isinstance(meta, dict) else None,
            "lat": meta.get("lat") if isinstance(meta, dict) else None,
            "lon": meta.get("lon") if isinstance(meta, dict) else None,
            "satellite": meta.get("satellite") if isinstance(meta, dict) else None,
            "sensor": meta.get("sensor") if isinstance(meta, dict) else None,
            "resolution": meta.get("resolution") if isinstance(meta, dict) else None,
            "tag": meta.get("tag") if isinstance(meta, dict) else None,
        })
        if len(rs_pool) >= 560:
            break
    write_pool("satellite_remote_sensing", rs_pool)

    # 2. network_flow (need 350 -> pool ~520)
    nf_docs = es_random_sample(es_url, headers, "network-traffic-rag-smoke-clean", 550, seed=102)
    nf_pool = []
    for d in nf_docs:
        nf_pool.append({
            "carrier_id": f"es:network-traffic-rag-smoke-clean:{d['_id']}",
            "es_index": "network-traffic-rag-smoke-clean",
            "es_doc_id": d["_id"],
            "dataset_name": d.get("dataset_name"),
            "doc_type": d.get("doc_type"),
            "title": str(d.get("title") or "")[:160],
            "summary": str(d.get("summary") or d.get("content") or "")[:320],
            "source_file": d.get("source_file"),
        })
        if len(nf_pool) >= 520:
            break
    write_pool("network_flow", nf_pool)

    # 3. phone_network (need 350 -> pool ~520: mix user_nodes + imei_edges + call_edges)
    pu = es_random_sample(es_url, headers, "phone_user_nodes_v1", 220, seed=103)
    pi = es_random_sample(es_url, headers, "phone_imei_edges_v1", 160, seed=104)
    pc = es_random_sample(es_url, headers, "phone_call_edges_v1", 160, seed=105)
    pn_pool = []
    for d in pu + pi + pc:
        clean = {k: v for k, v in d.items() if k not in {"embedding", "vector"} and not isinstance(v, list)}
        pn_pool.append({
            "carrier_id": f"es:{d['_index']}:{d['_id']}",
            "es_index": d["_index"],
            "es_doc_id": d["_id"],
            "record": clean,
        })
    RNG.shuffle(pn_pool)
    write_pool("phone_network", pn_pool[:520])

    # 4. traffic_flow (need 350 -> pool ~520: Xuancheng checkpoint + Xuancheng aggregate + Xian traffic)
    tf_pass = es_random_sample(es_url, headers, "traffic_flow_xuancheng_v1", 260, query={"term": {"record_type": "checkpoint_pass"}}, seed=106)
    tf_agg = es_random_sample(es_url, headers, "traffic_flow_xuancheng_v1", 160, query={"term": {"record_type": "road_aggregate"}}, seed=107)
    tf_xian = es_random_sample(es_url, headers, "xian_traffic_2024_min", 120, seed=108)
    tf_pool = []
    for d in tf_pass:
        tf_pool.append({
            "carrier_id": f"es:traffic_flow_xuancheng_v1:{d['_id']}",
            "es_index": "traffic_flow_xuancheng_v1",
            "es_doc_id": d["_id"],
            "record_type": "checkpoint_pass",
            "city": d.get("city"),
            "vid": d.get("vid"),
            "vehicle_type": d.get("vehicle_type"),
            "up_rd": d.get("up_rd"),
            "up_time": d.get("up_time"),
            "dn_rd": d.get("dn_rd"),
            "dn_time": d.get("dn_time"),
            "up_turns": d.get("up_turns"),
            "dn_turns": d.get("dn_turns"),
        })
    for d in tf_agg:
        tf_pool.append({
            "carrier_id": f"es:traffic_flow_xuancheng_v1:{d['_id']}",
            "es_index": "traffic_flow_xuancheng_v1",
            "es_doc_id": d["_id"],
            "record_type": "road_aggregate",
            "city": d.get("city"),
            "det_id": d.get("det_id"),
            "road_id": d.get("road_id"),
            "ftime": d.get("ftime"),
            "ttime": d.get("ttime"),
            "count": d.get("count"),
            "reg_count": d.get("reg_count"),
            "lar_count": d.get("lar_count"),
            "arth_spd": round(float(d.get("arth_spd") or 0), 2),
            "turn": d.get("turn"),
        })
    for d in tf_xian:
        tf_pool.append({
            "carrier_id": f"es:xian_traffic_2024_min:{d['_id']}",
            "es_index": "xian_traffic_2024_min",
            "es_doc_id": d["_id"],
            "record_type": "report_chunk",
            "content": str(d.get("content") or "")[:320],
            "section": (d.get("metadata") or {}).get("section_path") if isinstance(d.get("metadata"), dict) else None,
        })
    RNG.shuffle(tf_pool)
    write_pool("traffic_flow", tf_pool[:520])

    # 5. street_view (need 300 -> pool ~450)
    sv_docs = es_random_sample(es_url, headers, "street", 460, seed=109)
    sv_pool = []
    for d in sv_docs:
        meta = d.get("metadata") if isinstance(d.get("metadata"), dict) else {}
        sv_pool.append({
            "carrier_id": f"es:street:{d['_id']}",
            "es_index": "street",
            "es_doc_id": d["_id"],
            "source_path": d.get("source_path") or meta.get("source_path"),
            "address": d.get("address") or meta.get("address"),
            "latitude": meta.get("latitude") or d.get("latitude"),
            "longitude": meta.get("longitude") or d.get("longitude"),
            "utm_easting": meta.get("utm_easting"),
            "utm_northing": meta.get("utm_northing"),
            "description": str(d.get("description") or d.get("caption") or "")[:240],
        })
    write_pool("street_view", sv_pool[:450])

    # 6. video_monitoring (need 300 -> pool ~450 from local ShanghaiTech frames)
    st_root = Path("/home/huangxiao/City_brain/shanghaitech")
    frames = []
    for ext in ("*.jpg", "*.png"):
        frames.extend(str(p) for p in st_root.rglob(ext))
    frames = [p for p in frames if p not in used_frames]
    RNG.shuffle(frames)
    # Sample evenly across different clip directories
    by_clip: dict[str, list[str]] = {}
    for fp_str in frames:
        clip = Path(fp_str).parent.name
        by_clip.setdefault(clip, []).append(fp_str)
    clips = sorted(by_clip.keys())
    vm_pool = []
    idx = 0
    while len(vm_pool) < 450 and clips:
        progressed = False
        for c in clips:
            if idx < len(by_clip[c]):
                p_str = by_clip[c][idx]
                vm_pool.append({
                    "carrier_id": f"local:shanghaitech:{c}/{Path(p_str).name}",
                    "source_dataset": "local ShanghaiTech folder",
                    "clip_id": c,
                    "frame_name": Path(p_str).name,
                    "frame_path": p_str,
                })
                progressed = True
                if len(vm_pool) >= 450:
                    break
        if not progressed:
            break
        idx += 1
    write_pool("video_monitoring", vm_pool)

    # 7. spatiotemporal_trajectory (need 255 -> pool ~390 from citybench_evidence)
    st_docs = es_random_sample(es_url, headers, "citybench_evidence", 400, seed=110)
    traj_pool = []
    for d in st_docs:
        meta = d.get("meta") if isinstance(d.get("meta"), dict) else {}
        traj_pool.append({
            "carrier_id": f"es:citybench_evidence:{d['_id']}",
            "es_index": "citybench_evidence",
            "es_doc_id": d["_id"],
            "evidence_id": d.get("evidence_id"),
            "text": str(d.get("text") or "")[:300],
            "source_id": meta.get("source_id"),
        })
    write_pool("spatiotemporal_trajectory", traj_pool[:390])

    # 8. program_code (need 250 -> pool ~380: ES opengrep_rules + sanitized repo code chunks)
    og_docs = es_random_sample(es_url, headers, "opengrep_rules", 220, seed=111)
    pc_pool = []
    for d in og_docs:
        clean = {k: str(v)[:240] for k, v in d.items() if k not in {"embedding", "vector"}}
        pc_pool.append({
            "carrier_id": f"es:opengrep_rules:{d['_id']}",
            "es_index": "opengrep_rules",
            "es_doc_id": d["_id"],
            "kind": "opengrep_rule",
            "record": clean,
        })
    # Also sample short real code snippets from repo backend/scripts (skipping .env/secrets)
    py_files = sorted(
        p for p in list((ROOT / "backend/packages/harness/deerflow").rglob("*.py")) + list((ROOT / "scripts").glob("*.py"))
        if "__pycache__" not in str(p) and "compliance_v2" not in str(p)
    )
    RNG.shuffle(py_files)
    for pf in py_files:
        try:
            lines = pf.read_text(encoding="utf-8", errors="ignore").splitlines()
        except Exception:
            continue
        if len(lines) < 15:
            continue
        start = RNG.randint(0, max(0, len(lines) - 18))
        snippet = "\n".join(lines[start:start + 14]).strip()
        if len(snippet) < 40:
            continue
        pc_pool.append({
            "carrier_id": f"repo:{pf.relative_to(ROOT)}:L{start+1}",
            "kind": "repo_code_snippet",
            "file": str(pf.relative_to(ROOT)),
            "snippet": snippet[:450],
        })
        if len(pc_pool) >= 380:
            break
    RNG.shuffle(pc_pool)
    write_pool("program_code", pc_pool[:380])

    # 9. statistical_yearbook (need 243 -> pool all 319 docs from statistical_yearbook_v1)
    sy_docs = es_random_sample(es_url, headers, "statistical_yearbook_v1", 319, seed=112)
    sy_pool = []
    for d in sy_docs:
        sy_pool.append({
            "carrier_id": f"es:statistical_yearbook_v1:{d['_id']}",
            "es_index": "statistical_yearbook_v1",
            "es_doc_id": d["_id"],
            "record_type": d.get("record_type"),
            "table_title": d.get("table_title") or d.get("title"),
            "category": d.get("category"),
            "period": d.get("period"),
            "region": d.get("region"),
            "content": str(d.get("content") or "")[:360],
            "note": str(d.get("note") or "")[:240],
        })
    write_pool("statistical_yearbook", sy_pool)

    # 10. policy_regulation (need 50 -> pool ~120 from cn_law_articles)
    law_docs = es_random_sample(es_url, headers, "cn_law_articles", 120, seed=113)
    pr_pool = []
    for d in law_docs:
        pr_pool.append({
            "carrier_id": f"es:cn_law_articles:{d['_id']}",
            "es_index": "cn_law_articles",
            "es_doc_id": d["_id"],
            "law_name": d.get("law_name"),
            "article_no": d.get("article_no"),
            "category": d.get("category"),
            "content": str(d.get("content") or d.get("page_content") or "")[:320],
        })
    write_pool("policy_regulation", pr_pool)


def bind_carriers_to_tasks() -> None:
    specs = build_task_specs()
    pools: dict[str, list[dict[str, Any]]] = {}
    for scene in SCENES:
        p = RAW_POOL_DIR / f"{scene}.jsonl"
        pools[scene] = [json.loads(l) for l in p.read_text(encoding="utf-8").splitlines() if l.strip()]

    scene_cursor = {s: 0 for s in SCENES}
    with TASK_MANIFEST_PATH.open("w", encoding="utf-8") as f:
        for spec in specs:
            sc = spec["data_type"]
            pool = pools[sc]
            idx = scene_cursor[sc]
            scene_cursor[sc] += 1
            carrier = pool[idx % len(pool)]
            spec["carrier"] = carrier
            f.write(json.dumps(spec, ensure_ascii=False) + "\n")
    print(f"[Phase 1] Bound {len(specs)} task specs to raw carriers -> {TASK_MANIFEST_PATH.relative_to(ROOT)}")


def main() -> None:
    fp = build_baseline_fingerprints()
    extract_all_pools(fp)
    bind_carriers_to_tasks()


if __name__ == "__main__":
    main()
