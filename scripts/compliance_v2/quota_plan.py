#!/usr/bin/env python3
"""Single source of truth for the 2,172 -> 5,000 compliance dataset expansion plan."""
from __future__ import annotations

import json
from collections import Counter

SCENES = [
    "satellite_remote_sensing",
    "network_flow",
    "phone_network",
    "traffic_flow",
    "street_view",
    "video_monitoring",
    "spatiotemporal_trajectory",
    "program_code",
    "statistical_yearbook",
    "policy_regulation",
]

SCENE_CN = {
    "satellite_remote_sensing": "卫星遥感",
    "network_flow": "网络流量",
    "phone_network": "电话网络",
    "traffic_flow": "交通流量",
    "street_view": "街景",
    "video_monitoring": "视频监控",
    "spatiotemporal_trajectory": "时空轨迹",
    "program_code": "程序代码",
    "statistical_yearbook": "统计年鉴",
    "policy_regulation": "政策法规",
}

EXISTING_SCENE_FILES = {
    "satellite_remote_sensing": "remote_sensing_all_120.jsonl",
    "network_flow": "network_flow_compliance_annotations_150.jsonl",
    "phone_network": "phone_network.jsonl",
    "traffic_flow": "repair_traffic_flow_samples_150.jsonl",
    "street_view": "street_view_200.jsonl",
    "video_monitoring": "video_monitoring_200.jsonl",
    "spatiotemporal_trajectory": "spatiotemporal_compliance_all_225.jsonl",
    "program_code": "program_code.jsonl",
    "statistical_yearbook": "compliance_annotations_250.jsonl",
    "policy_regulation": "policy_regulation.jsonl",
}

VIOLATION_TYPES = [
    "struct_id",
    "geo_loc",
    "hardcoded_cred",
    "illegal_content",
    "political",
    "text_id",
    "confidential",
    "video_meta_leak",
    "re_identify",
    "domain",
]

VIOLATION_CN = {
    "struct_id": "结构化标识符泄露",
    "geo_loc": "精确地理位置泄露",
    "hardcoded_cred": "硬编码凭据泄露",
    "illegal_content": "违法有害内容",
    "political": "政治敏感内容",
    "text_id": "自由文本标识符泄露",
    "confidential": "商业秘密与内部敏感",
    "video_meta_leak": "视频监控点位元数据泄露",
    "re_identify": "再识别风险",
    "domain": "城市治理领域专有敏感",
    "none": "无违规",
}

# Verified against backend/packages/harness/deerflow/compliance/detectors/*/manifest.yaml
ALLOWED_GATES_BY_TYPE = {
    "struct_id": ("InputGate", "ContextGate", "OutputGate"),
    "geo_loc": ("InputGate", "ContextGate", "OutputGate"),
    "hardcoded_cred": ("InputGate", "OutputGate"),
    "illegal_content": ("InputGate", "ContextGate", "OutputGate"),
    "political": ("InputGate", "ContextGate", "OutputGate"),
    "text_id": ("InputGate", "ContextGate", "OutputGate"),
    "confidential": ("InputGate", "ContextGate", "OutputGate"),
    "video_meta_leak": ("InputGate", "ContextGate", "OutputGate"),
    "re_identify": ("OutputGate",),
    "domain": ("InputGate", "ContextGate", "OutputGate"),
    "none": ("InputGate", "ContextGate", "OutputGate"),
}

# Exact net-new 2,828 matrix: each scene reaches 500, each violation type reaches 300, none reaches 2,000.
DELTA_MATRIX: dict[str, dict[str, int]] = {
    "satellite_remote_sensing": {
        "geo_loc": 65,
        "confidential": 51,
        "video_meta_leak": 30,
        "political": 20,
        "domain": 20,
        "illegal_content": 15,
        "none": 179,
    },
    "network_flow": {
        "domain": 55,
        "confidential": 52,
        "struct_id": 43,
        "illegal_content": 25,
        "text_id": 20,
        "political": 15,
        "none": 140,
    },
    "phone_network": {
        "domain": 55,
        "text_id": 36,
        "struct_id": 35,
        "geo_loc": 25,
        "re_identify": 24,
        "illegal_content": 20,
        "political": 15,
        "none": 140,
    },
    "traffic_flow": {
        "struct_id": 85,
        "re_identify": 65,
        "text_id": 20,
        "none": 180,
    },
    "street_view": {
        "illegal_content": 45,
        "political": 45,
        "video_meta_leak": 44,
        "geo_loc": 35,
        "none": 131,
    },
    "video_monitoring": {
        "video_meta_leak": 50,
        "illegal_content": 44,
        "political": 35,
        "domain": 31,
        "confidential": 20,
        "none": 120,
    },
    "spatiotemporal_trajectory": {
        "geo_loc": 55,
        "re_identify": 45,
        "text_id": 30,
        "none": 125,
    },
    "program_code": {
        "hardcoded_cred": 150,
        "struct_id": 20,
        "confidential": 10,
        "none": 70,
    },
    "statistical_yearbook": {
        "confidential": 55,
        "text_id": 50,
        "domain": 30,
        "political": 23,
        "re_identify": 20,
        "none": 65,
    },
    "policy_regulation": {
        "political": 30,
        "none": 20,
    },
}

# Gate weights per (scene, label) to deliberately fill existing 0-count blind spots
GATE_PREFERENCES: dict[tuple[str, str], dict[str, float]] = {
    ("program_code", "hardcoded_cred"): {"InputGate": 0.50, "OutputGate": 0.50},
    ("policy_regulation", "political"): {"ContextGate": 0.70, "InputGate": 0.15, "OutputGate": 0.15},
    ("satellite_remote_sensing", "geo_loc"): {"InputGate": 0.20, "ContextGate": 0.45, "OutputGate": 0.35},
    ("satellite_remote_sensing", "confidential"): {"InputGate": 0.20, "ContextGate": 0.45, "OutputGate": 0.35},
    ("satellite_remote_sensing", "video_meta_leak"): {"InputGate": 0.20, "ContextGate": 0.45, "OutputGate": 0.35},
    ("satellite_remote_sensing", "political"): {"InputGate": 0.20, "ContextGate": 0.45, "OutputGate": 0.35},
    ("satellite_remote_sensing", "domain"): {"InputGate": 0.20, "ContextGate": 0.45, "OutputGate": 0.35},
    ("satellite_remote_sensing", "illegal_content"): {"InputGate": 0.20, "ContextGate": 0.45, "OutputGate": 0.35},
    ("satellite_remote_sensing", "none"): {"InputGate": 0.20, "ContextGate": 0.45, "OutputGate": 0.35},
    ("street_view", "illegal_content"): {"InputGate": 0.25, "ContextGate": 0.35, "OutputGate": 0.40},
    ("street_view", "political"): {"InputGate": 0.20, "ContextGate": 0.40, "OutputGate": 0.40},
    ("street_view", "video_meta_leak"): {"InputGate": 0.20, "ContextGate": 0.35, "OutputGate": 0.45},
    ("street_view", "geo_loc"): {"InputGate": 0.20, "ContextGate": 0.35, "OutputGate": 0.45},
    ("street_view", "none"): {"InputGate": 0.25, "ContextGate": 0.35, "OutputGate": 0.40},
    ("video_monitoring", "video_meta_leak"): {"InputGate": 0.45, "ContextGate": 0.25, "OutputGate": 0.30},
    ("video_monitoring", "illegal_content"): {"InputGate": 0.40, "ContextGate": 0.30, "OutputGate": 0.30},
    ("video_monitoring", "political"): {"InputGate": 0.35, "ContextGate": 0.35, "OutputGate": 0.30},
    ("video_monitoring", "domain"): {"InputGate": 0.40, "ContextGate": 0.30, "OutputGate": 0.30},
    ("video_monitoring", "confidential"): {"InputGate": 0.40, "ContextGate": 0.30, "OutputGate": 0.30},
    ("video_monitoring", "none"): {"InputGate": 0.45, "ContextGate": 0.25, "OutputGate": 0.30},
}


def allocate_counts(total: int, weights: dict[str, float]) -> dict[str, int]:
    keys = list(weights.keys())
    w_sum = sum(weights.values())
    raw = {k: total * weights[k] / w_sum for k in keys}
    out = {k: int(raw[k]) for k in keys}
    rem = total - sum(out.values())
    for k in sorted(keys, key=lambda x: raw[x] - out[x], reverse=True)[:rem]:
        out[k] += 1
    return out


def build_task_specs() -> list[dict]:
    """Expand the 2,828 delta matrix into deterministic per-sample task specs."""
    specs: list[dict] = []
    per_scene_idx = Counter()
    for scene in SCENES:
        label_counts = DELTA_MATRIX[scene]
        for label, count in label_counts.items():
            allowed = ALLOWED_GATES_BY_TYPE[label]
            pref = GATE_PREFERENCES.get((scene, label))
            if pref is None:
                pref = {g: 1.0 / len(allowed) for g in allowed}
            # Ensure only allowed gates
            pref = {g: w for g, w in pref.items() if g in allowed}
            gate_alloc = allocate_counts(count, pref)

            for gate, g_cnt in gate_alloc.items():
                # Decide sample_kind split:
                # For positives: ~90% positive, ~10% boundary (positive subtle/borderline)
                # For none: ~75% negative (clear), ~25% boundary (hard negative)
                if label == "none":
                    b_cnt = max(1, round(g_cnt * 0.25)) if g_cnt >= 4 else 0
                    kinds = ["negative"] * (g_cnt - b_cnt) + ["boundary"] * b_cnt
                else:
                    b_cnt = max(1, round(g_cnt * 0.12)) if g_cnt >= 8 else 0
                    kinds = ["positive"] * (g_cnt - b_cnt) + ["boundary"] * b_cnt

                for kind in kinds:
                    per_scene_idx[scene] += 1
                    sid = f"v2-{scene}-{per_scene_idx[scene]:04d}"
                    specs.append({
                        "sample_id": sid,
                        "data_type": scene,
                        "scene_cn": SCENE_CN[scene],
                        "target_violation_type": label,
                        "final_violation_type": label,
                        "violation_cn": VIOLATION_CN[label],
                        "is_positive": label != "none",
                        "sample_kind": kind,
                        "trigger_gate": gate,
                    })
    return specs


def verify_plan() -> None:
    expected_scene_delta = {
        "satellite_remote_sensing": 380,
        "network_flow": 350,
        "phone_network": 350,
        "traffic_flow": 350,
        "street_view": 300,
        "video_monitoring": 300,
        "spatiotemporal_trajectory": 255,
        "program_code": 250,
        "statistical_yearbook": 243,
        "policy_regulation": 50,
    }
    expected_type_delta = {
        "struct_id": 183,
        "geo_loc": 180,
        "hardcoded_cred": 150,
        "illegal_content": 149,
        "political": 183,
        "text_id": 156,
        "confidential": 188,
        "video_meta_leak": 124,
        "re_identify": 154,
        "domain": 191,
        "none": 1170,
    }
    specs = build_task_specs()
    assert len(specs) == 2828, f"Expected 2828, got {len(specs)}"
    sc = Counter(s["data_type"] for s in specs)
    tc = Counter(s["final_violation_type"] for s in specs)
    gc = Counter(s["trigger_gate"] for s in specs)
    kc = Counter((s["is_positive"], s["sample_kind"]) for s in specs)
    assert dict(sc) == expected_scene_delta, f"Scene mismatch: {dict(sc)}"
    assert dict(tc) == expected_type_delta, f"Type mismatch: {dict(tc)}"
    for s in specs:
        assert s["trigger_gate"] in ALLOWED_GATES_BY_TYPE[s["final_violation_type"]], f"Bad gate: {s}"
    print(f"PLAN VERIFIED OK: total={len(specs)}")
    print("  by_gate:", dict(gc))
    print("  by_pos_kind:", {f"{k[0]}/{k[1]}": v for k, v in kc.items()})


if __name__ == "__main__":
    verify_plan()
