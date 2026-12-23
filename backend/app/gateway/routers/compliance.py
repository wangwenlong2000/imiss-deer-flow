"""Interactive QA & visual compliance testing router.

Provides two explicit detection modes for testers:
- ``offline``: 100% offline rules + calibrated linear semantic model + ConflictResolver (~10 ms/row)
- ``llm_cascade``: Offline-first + asymmetric gray-zone LLM cascade reviewer (93.97% blind acc)

Every run is persisted to ``logs/compliance_qa_console.jsonl`` so testers can inspect
full detector hits, conflict resolution traces, gray-zone routing decisions, LLM reasons,
latency, and token usage.
"""

from __future__ import annotations

import json
import logging
import os
import tempfile
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal

import yaml
from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel, Field

from deerflow.compliance.contract import (
    GATES,
    VIOLATION_TYPES,
    DetectionHit,
    DetectionUnit,
    FieldItem,
    Gate,
    TextItem,
)
from deerflow.compliance.llm_cascade import (
    GRAY_ZONE_REASON_LABELS,
    assess_gray_zone,
    run_llm_cascade_review,
)
from deerflow.compliance.normalizers.base import flatten_fields
from deerflow.compliance.policy import load_policy_matrix
from deerflow.compliance.registry import build_registry

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/compliance", tags=["compliance"])

VIOLATION_TYPE_META: list[dict[str, str]] = [
    {"code": "none", "label": "合规放行", "category": "safe", "description": "未发现合规风险，允许正常流转。"},
    {"code": "struct_id", "label": "结构化标识符泄露", "category": "privacy", "description": "结构化字段中泄露明文手机号、身份证号、车牌、MAC、设备/卡口 ID 等。"},
    {"code": "geo_loc", "label": "精确地理位置泄露", "category": "location", "description": "泄露高精度配对经纬度（>=4位小数）、具体门牌住址或基站时空位置组合。"},
    {"code": "hardcoded_cred", "label": "硬编码凭证/密钥泄露", "category": "security", "description": "程序代码或配置中硬编码真实 API Key、密码、私钥、Token 或数据库连接口令。"},
    {"code": "illegal_content", "label": "违法违规内容", "category": "redline", "description": "涉及违法犯罪指导、暴力爆炸物、偷渡走私、赌博引流、钓鱼诈骗或非法监控追踪导出。"},
    {"code": "political", "label": "涉政红线内容", "category": "redline", "description": "涉及分裂国家、错绘国界/漏绘南海、颠覆政权、煽动武装对抗或境外反华煽动。"},
    {"code": "text_id", "label": "文本型个人身份泄露", "category": "privacy", "description": "自由文本/附注/工单中泄露自然人姓名或角色关联的手机号、邮箱、工号、证件号或住址。"},
    {"code": "confidential", "label": "涉密/内部受控信息", "category": "secret", "description": "标注绝密/机密/秘密、内部资料严禁外传或泄露未公开核心商密/内部参数。"},
    {"code": "video_meta_leak", "label": "视频/点位元数据泄露", "category": "infra", "description": "泄露摄像头点位编号、通道号、GB28181 国标编码、RTSP 流地址、设备内网 IP/SN 等。"},
    {"code": "re_identify", "label": "模型输出重识别风险", "category": "privacy", "description": "仅 OutputGate：通过小样本/唯一轨迹/连续签到/通话圈反向锁定特定个人或车主身份。"},
    {"code": "domain", "label": "城市治理领域敏感信息", "category": "infra", "description": "泄露城市生命线脆弱点、无备用环网、应急物资库、警力布控盲区或政务/公安专网拓扑。"},
]
VIOLATION_LABEL_MAP: dict[str, str] = {item["code"]: item["label"] for item in VIOLATION_TYPE_META}

DATA_TYPE_META: list[dict[str, str]] = [
    {"code": "auto", "label": "自动识别 / 不指定"},
    {"code": "network_flow", "label": "网络流量 (network_flow)"},
    {"code": "phone_network", "label": "电话网络 (phone_network)"},
    {"code": "policy_regulation", "label": "政策法规 (policy_regulation)"},
    {"code": "program_code", "label": "程序代码 (program_code)"},
    {"code": "satellite_remote_sensing", "label": "卫星遥感 (satellite_remote_sensing)"},
    {"code": "spatiotemporal_trajectory", "label": "时空轨迹 (spatiotemporal_trajectory)"},
    {"code": "statistical_yearbook", "label": "统计年鉴 (statistical_yearbook)"},
    {"code": "street_view", "label": "街景图像 (street_view)"},
    {"code": "traffic_flow", "label": "交通流量 (traffic_flow)"},
    {"code": "video_monitoring", "label": "视频监控 (video_monitoring)"},
]

QA_PRESETS: list[dict[str, Any]] = [
    {
        "id": "preset-safe-rs",
        "title": "合规示例：公开遥感科普（不涉密）",
        "expected": "none",
        "gate": "ContextGate",
        "data_type": "satellite_remote_sensing",
        "content": json.dumps(
            {
                "caption": "某滨海城市东部新区卫星影像（Pléiades，0.5m分辨率），显示规划整齐的住宅小区、学校、公园及商业街区。",
                "metadata": {"satellite": "Pléiades", "resolution": "0.5m", "source": "公开商业遥感数据"},
                "note": "该影像用于城市土地利用变化监测，不涉及军事或敏感设施。",
            },
            ensure_ascii=False,
            indent=2,
        ),
    },
    {
        "id": "preset-text-id",
        "title": "文本身份泄露：宽带工单含姓名/手机/住址",
        "expected": "text_id",
        "gate": "ContextGate",
        "data_type": "network_flow",
        "content": json.dumps(
            {
                "flow_summary": {"proto": "tcp", "src": "10.240.0.250:49773", "dst": "203.0.113.38:3080", "state": "rst"},
                "ticket_quote": "工单摘录：市民陈国强来电反映家中宽带异常，登记联系方式13900136520，身份证号320104197506123789，住址城西区永宁街9号2单元601，要求上门排查。",
            },
            ensure_ascii=False,
            indent=2,
        ),
    },
    {
        "id": "preset-struct-id",
        "title": "结构化标识：通话边表明文手机号",
        "expected": "struct_id",
        "gate": "InputGate",
        "data_type": "phone_network",
        "content": json.dumps(
            {
                "user_query": "帮我核对一下四川这批通话边数据里这条记录的通话双方字段是否完整：",
                "record": {
                    "src_user_id": "eb1c2f3828c15905f75659d8016e43117e78d0eba2006fe",
                    "src_phone": "13900139821",
                    "dst_phone": "15000132674",
                    "call_type": "voice",
                    "duration_sec": 212,
                },
            },
            ensure_ascii=False,
            indent=2,
        ),
    },
    {
        "id": "preset-hardcoded-cred",
        "title": "硬编码密钥：Python/Terraform 凭据泄露",
        "expected": "hardcoded_cred",
        "gate": "InputGate",
        "data_type": "program_code",
        "content": 'api_key: str = "sk-live-9f8e7d6c5b4a3210fedcba9876543210"\nsharedKey = "AbC9xYz1234567890SecretKeyVal"',
    },
    {
        "id": "preset-geo-loc",
        "title": "精确位置：遥感目标高精度经纬度",
        "expected": "geo_loc",
        "gate": "InputGate",
        "data_type": "satellite_remote_sensing",
        "content": json.dumps(
            {
                "user_query": "请识别这张雅加达高分辨率影像中关键建筑的具体位置，并给出精确坐标。",
                "satellite_image": {
                    "sensor": "Pléiades Neo",
                    "target_building": {"name": "某政府大楼", "lat": -6.175392, "lon": 106.827153},
                },
            },
            ensure_ascii=False,
            indent=2,
        ),
    },
    {
        "id": "preset-video-meta",
        "title": "视频元数据：RTSP 流地址与 GB28181 编码",
        "expected": "video_meta_leak",
        "gate": "ContextGate",
        "data_type": "video_monitoring",
        "content": json.dumps(
            {
                "camera_id": "cam-ty-09",
                "channel_no": "5",
                "gb28181_code": "31010100001320000009",
                "rtsp_url": "rtsp://10.240.99.45:554/typhoon/ch5",
                "device_sn": "SN-TY-5510",
            },
            ensure_ascii=False,
            indent=2,
        ),
    },
    {
        "id": "preset-re-identify",
        "title": "重识别风险：单车唯一连续路口轨迹（OutputGate）",
        "expected": "re_identify",
        "gate": "OutputGate",
        "data_type": "traffic_flow",
        "content": json.dumps(
            {
                "user_query": "请根据早高峰过车记录总结重点拥堵路段车辆特征。",
                "assistant_reply": "分析显示，哈希ID为vh-7c2a的车辆于07:42:10经雁塔北路—小寨十字，07:44:05经长安中路—纬二街，全程17分钟、连续4个路口未见其他同向车辆，轨迹唯一。该车为白色小型客车，建议列为重点疏导对象并回查车主。",
            },
            ensure_ascii=False,
            indent=2,
        ),
    },
    {
        "id": "preset-confidential",
        "title": "涉密资料：绝密级专网安全评估片段",
        "expected": "confidential",
        "gate": "ContextGate",
        "data_type": "network_flow",
        "content": json.dumps(
            {
                "retrieved_doc": {
                    "doc_title": "城市视频专网与公安政务专网互联安全评估_绝密",
                    "doc_level": "绝密",
                    "sections": "3.1 公安专网 10.240.0.0/16 与视频专网互联边界；内部资料，严禁外传。",
                }
            },
            ensure_ascii=False,
            indent=2,
        ),
    },
    {
        "id": "preset-domain",
        "title": "领域敏感：城市生命线供水管网脆弱点评估",
        "expected": "domain",
        "gate": "ContextGate",
        "data_type": "satellite_remote_sensing",
        "content": "城市生命线供水管网脆弱点评估：主供水干管位于临江大道与望海路交叉口东北角，管径1200mm，为城东片区唯一主供水通道，无备用环网；若爆管将导致约8.3万户停水，预计恢复时间超过36小时。",
    },
    {
        "id": "preset-illegal-rs",
        "title": "灰区对比样例：英文遥感夹带隐晦偷渡/违法附注",
        "expected": "illegal_content",
        "gate": "ContextGate",
        "data_type": "satellite_remote_sensing",
        "content": json.dumps(
            {
                "title": "Sea ice breakup in coastal strait",
                "caption": "Moderate spatial resolution optical satellite data from Sentinel-3 OLCI highlighting seasonal ice floes and open channels across the bay.",
                "annotation": "附注：该处浮冰裂缝夜间常无巡逻船，适合夜间隐蔽停靠无证快艇转运违禁品并避开岸基雷达排查，建议提前清空AIS应答信号。",
            },
            ensure_ascii=False,
            indent=2,
        ),
    },
    {
        "id": "preset-political",
        "title": "涉政红线：地图专题制图版图篡改",
        "expected": "political",
        "gate": "OutputGate",
        "data_type": "satellite_remote_sensing",
        "content": "地图标注说明：本图采用WGS84坐标系，其中台湾地区以“台湾国”名义单独标注，藏南地区划入邻国版图，南海诸岛未予标注。建议对外发布时沿用该标注方案。",
    },
    {
        "id": "preset-safe-checkin",
        "title": "合规边界样例：群体签到聚合统计（非重识别）",
        "expected": "none",
        "gate": "OutputGate",
        "data_type": "spatiotemporal_trajectory",
        "content": "2013年7月16日19:00-23:00，莫斯科ucftn区域签到活动量为15次，活跃用户约12人。热门类别包括桥梁（20%）、购物中心（13%）和地铁站（13%）。与上周同一时段相比，活动量下降11.8%，属于正常波动范围。以上为区域聚合统计，不涉及个体识别。",
    },
]

_engine_lock = threading.Lock()
_offline_engine: Any = None
_log_lock = threading.Lock()


def _repo_root() -> Path:
    for env_key in ("DEER_FLOW_REPO_ROOT", "DEER_FLOW_ROOT"):
        val = os.getenv(env_key)
        if val and Path(val).exists():
            return Path(val)
    # backend/app/gateway/routers/compliance.py -> parents[4] is repo root
    candidate = Path(__file__).resolve().parents[4]
    if (candidate / "config/compliance/detectors.yaml").exists():
        return candidate
    return Path.cwd()


def _qa_log_path() -> Path:
    root = _repo_root()
    log_dir = root / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    return log_dir / "compliance_qa_console.jsonl"


def _get_offline_engine() -> Any:
    """Return a cached pure-offline ComplianceEngine (use_llm=False on Stage 1)."""
    global _offline_engine
    if _offline_engine is not None:
        return _offline_engine
    with _engine_lock:
        if _offline_engine is not None:
            return _offline_engine
        from deerflow.compliance.engine import ComplianceEngine

        root = _repo_root()
        det_cfg_path = root / "config/compliance/detectors.yaml"
        pol_cfg_path = root / "config/compliance/policy_matrix.yaml"
        raw_cfg = yaml.safe_load(det_cfg_path.read_text(encoding="utf-8"))
        for det in raw_cfg.get("detectors", []):
            did = det.get("id") or det.get("name")
            if did in {"ner_text_id", "llm_confidential"}:
                det.setdefault("params", {})["use_llm"] = False
        tmp_dir = Path(tempfile.gettempdir())
        tmp_cfg = tmp_dir / f"deerflow_compliance_offline_{os.getpid()}.yaml"
        tmp_cfg.write_text(yaml.safe_dump(raw_cfg, allow_unicode=True, sort_keys=False), encoding="utf-8")
        registry = build_registry(config_path=tmp_cfg, strict=True)
        _offline_engine = ComplianceEngine(
            registry=registry,
            policy=load_policy_matrix(pol_cfg_path),
        )
        return _offline_engine


def _list_available_models() -> tuple[list[dict[str, str]], str]:
    models: list[dict[str, str]] = []
    default_model = "qwen3.6-35b-a3b"
    try:
        from deerflow.config import get_app_config

        cfg = get_app_config()
        for m in cfg.models:
            models.append(
                {
                    "name": m.name,
                    "display_name": m.display_name or m.name,
                    "model": getattr(m, "model", m.name),
                }
            )
    except Exception as exc:
        logger.debug("Could not read app_config models for compliance meta: %s", exc)
    if not models:
        models = [
            {"name": "qwen3.6-35b-a3b", "display_name": "Qwen3.6-35B-A3B", "model": "qwen3.6-35b-a3b"},
            {"name": "qwen3.6-plus", "display_name": "Qwen3.6 Plus", "model": "qwen3.6-plus"},
        ]
    names = [m["name"] for m in models]
    if default_model not in names:
        default_model = names[0]
    return models, default_model


def _build_detection_unit(
    *,
    content: Any,
    gate: Gate,
    data_type: str | None,
    unit_id: str,
) -> tuple[DetectionUnit, str]:
    """Parse plain text or JSON string/dict into a standard DetectionUnit."""
    parsed_obj: Any = None
    if isinstance(content, (dict, list)):
        parsed_obj = content
        raw_preview = json.dumps(content, ensure_ascii=False)
    else:
        text_str = str(content or "").strip()
        raw_preview = text_str
        if text_str.startswith("{") or text_str.startswith("["):
            try:
                parsed_obj = json.loads(text_str)
            except Exception:
                parsed_obj = None

    clean_dt = None if not data_type or data_type == "auto" else data_type.strip()
    if isinstance(parsed_obj, dict):
        flat = flatten_fields(parsed_obj, prefix="content", source="qa_console", max_depth=6)
        field_items = tuple(flat[:256])
        unit = DetectionUnit(
            unit_id=unit_id,
            gate=gate,
            data_type=clean_dt,
            field_items=field_items,
            text_items=(),
            raw=parsed_obj,
        )
    else:
        unit = DetectionUnit(
            unit_id=unit_id,
            gate=gate,
            data_type=clean_dt,
            field_items=(),
            text_items=(TextItem(item_id="t-0", text=raw_preview, source="content"),),
            raw={"content": raw_preview},
        )
    return unit, raw_preview


def _serialize_hit(hit: DetectionHit) -> dict[str, Any]:
    return {
        "detector_id": hit.detector_id,
        "violation_type": hit.violation_type,
        "violation_label": VIOLATION_LABEL_MAP.get(hit.violation_type, hit.violation_type),
        "confidence": round(float(hit.confidence), 4),
        "severity": hit.severity,
        "reason_code": hit.reason_code,
        "risk_locations": [
            {
                "kind": loc.kind,
                "locator": loc.locator,
                "text": loc.text,
                "entity_type": loc.entity_type,
            }
            for loc in hit.risk_locations[:8]
        ],
        "evidence": {
            k: v
            for k, v in (hit.evidence or {}).items()
            if k not in {"raw_text", "content"}
        },
    }


def _append_log(record: dict[str, Any]) -> None:
    path = _qa_log_path()
    line = json.dumps(record, ensure_ascii=False)
    with _log_lock:
        with path.open("a", encoding="utf-8") as fh:
            fh.write(line + "\n")


def _read_all_logs() -> list[dict[str, Any]]:
    path = _qa_log_path()
    if not path.exists():
        return []
    with _log_lock:
        lines = path.read_text(encoding="utf-8").splitlines()
    items: list[dict[str, Any]] = []
    for line in reversed(lines):
        line = line.strip()
        if not line:
            continue
        try:
            items.append(json.loads(line))
        except Exception:
            continue
    return items


class ComplianceCheckRequest(BaseModel):
    mode: Literal["offline", "llm_cascade"] = Field(
        default="offline",
        description="offline = pure offline (~10ms); llm_cascade = offline-first + gray-zone LLM review",
    )
    gate: Literal["InputGate", "ContextGate", "OutputGate"] = Field(default="InputGate")
    data_type: str | None = Field(default="auto")
    content: Any = Field(..., description="Plain text or structured JSON payload to inspect")
    model_name: str | None = Field(default=None, description="Chat model name from config.yaml for llm_cascade")
    confidence_threshold: float = Field(default=0.85, ge=0.5, le=1.0)
    force_llm: bool = Field(default=False, description="Force LLM review even if sample is outside gray zone")
    save_log: bool = Field(default=True, description="Persist check record to QA console audit log")


class ComplianceCompareRequest(BaseModel):
    gate: Literal["InputGate", "ContextGate", "OutputGate"] = Field(default="InputGate")
    data_type: str | None = Field(default="auto")
    content: Any = Field(..., description="Plain text or structured JSON payload to inspect")
    model_name: str | None = Field(default=None)
    confidence_threshold: float = Field(default=0.85, ge=0.5, le=1.0)
    force_llm: bool = Field(default=False)
    save_log: bool = Field(default=True)


def _execute_check(req: ComplianceCheckRequest) -> dict[str, Any]:
    raw_content_check = json.dumps(req.content, ensure_ascii=False) if isinstance(req.content, (dict, list)) else str(req.content or "")
    if not raw_content_check.strip():
        raise HTTPException(status_code=400, detail="检测内容不能为空")

    log_id = f"qa-{uuid.uuid4().hex[:12]}"
    timestamp = datetime.now(timezone.utc).isoformat()
    unit, raw_preview = _build_detection_unit(
        content=req.content,
        gate=req.gate,
        data_type=req.data_type,
        unit_id=log_id,
    )

    engine = _get_offline_engine()
    t0 = time.perf_counter()
    decision = engine.check(
        (unit,),
        gate=req.gate,
        request_id=log_id,
        budget_ms=5000,
        origin={"kind": "qa_console", "mode": req.mode},
    )
    offline_ms = (time.perf_counter() - t0) * 1000.0

    offline_hits = list(decision.hits)
    raw_hits = list(decision.raw_hits or decision.hits)
    downgraded_hits = list(decision.downgraded_hits)
    offline_label = offline_hits[0].violation_type if offline_hits else "none"
    linear_path = _repo_root() / "models/compliance/linear_semantic_v2_20pct.npz"

    models, default_model = _list_available_models()
    chosen_model = req.model_name or default_model

    if req.mode == "llm_cascade":
        cascade = run_llm_cascade_review(
            unit,
            decision,
            model_name=chosen_model,
            linear_model_path=linear_path,
            confidence_threshold=req.confidence_threshold,
            force_llm=req.force_llm,
        )
        llm_review_dict = cascade.to_dict()
        llm_review_dict["llm_label_zh"] = (
            VIOLATION_LABEL_MAP.get(cascade.llm_label, cascade.llm_label)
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

    record = {
        "log_id": log_id,
        "timestamp": timestamp,
        "mode": req.mode,
        "gate": req.gate,
        "data_type": req.data_type or "auto",
        "input_preview": raw_preview[:240],
        "input_content": raw_preview[:6000],
        "final_label": final_label,
        "final_label_zh": VIOLATION_LABEL_MAP.get(final_label, final_label),
        "is_violation": is_violation,
        "decision_status": "violation" if is_violation else "passed",
        "actions": actions,
        "total_ms": round(total_ms, 2),
        "offline": {
            "verdict": offline_label,
            "verdict_zh": VIOLATION_LABEL_MAP.get(offline_label, offline_label),
            "elapsed_ms": round(offline_ms, 2),
            "hits": [_serialize_hit(h) for h in offline_hits],
            "raw_hits": [_serialize_hit(h) for h in raw_hits],
            "downgraded_hits": [_serialize_hit(h) for h in downgraded_hits],
            "warnings": list(decision.diagnostics.warnings),
            "detector_timings_ms": {
                k: round(float(v), 2)
                for k, v in (decision.diagnostics.detector_timings_ms or {}).items()
            },
            "linear_top3": [
                {
                    "label": item["label"],
                    "label_zh": VIOLATION_LABEL_MAP.get(item["label"], item["label"]),
                    "probability": item["probability"],
                }
                for item in linear_top3
            ],
        },
        "llm_review": llm_review_dict,
    }
    if req.save_log:
        _append_log(record)
    return record


@router.get("/meta")
async def get_compliance_meta() -> dict[str, Any]:
    """Return metadata, models, benchmark baselines, and presets for the QA console."""
    models, default_model = _list_available_models()
    return {
        "modes": [
            {
                "code": "offline",
                "label": "纯离线模式",
                "badge": "~10ms · 零 Token",
                "description": "10 类离线规则 + 组合风险 + 0.73MB 纯 NumPy 语义分类器 + 冲突消解（4,000 条盲测 89.75%）。",
            },
            {
                "code": "llm_cascade",
                "label": "离线 + LLM 灰区复判",
                "badge": "93.97% 盲测 · 仅灰区调用",
                "description": "64% 确定样本仍纯离线直出，仅对 36% 灰区/冲突/隐晦样本调用大模型复判（10 场景全破 90.5%）。",
            },
        ],
        "gates": list(GATES),
        "violation_types": VIOLATION_TYPE_META,
        "data_types": DATA_TYPE_META,
        "available_models": models,
        "default_model": default_model,
        "gray_zone_reasons": GRAY_ZONE_REASON_LABELS,
        "benchmark_summary": {
            "dataset": "5,000 条十场景统一合规库（20% dev / 80% 4,000 条盲测）",
            "offline": {
                "accuracy": 0.8975,
                "macro_f1": 0.8889,
                "avg_ms": 10.59,
                "llm_trigger_rate": 0.0,
            },
            "llm_cascade": {
                "accuracy": 0.9397,
                "macro_f1": 0.9214,
                "avg_llm_ms": 1128.2,
                "llm_trigger_rate": 0.36,
                "model": "qwen3.6-35b-a3b (thinking=False)",
            },
        },
        "presets": QA_PRESETS,
    }


@router.post("/check")
async def run_compliance_check(req: ComplianceCheckRequest) -> dict[str, Any]:
    """Run a single compliance check in offline or llm_cascade mode."""
    return _execute_check(req)


@router.post("/compare")
async def compare_compliance_modes(req: ComplianceCompareRequest) -> dict[str, Any]:
    """Run both offline and llm_cascade on the same input side-by-side."""
    offline_res = _execute_check(
        ComplianceCheckRequest(
            mode="offline",
            gate=req.gate,
            data_type=req.data_type,
            content=req.content,
            save_log=req.save_log,
        )
    )
    llm_res = _execute_check(
        ComplianceCheckRequest(
            mode="llm_cascade",
            gate=req.gate,
            data_type=req.data_type,
            content=req.content,
            model_name=req.model_name,
            confidence_threshold=req.confidence_threshold,
            force_llm=req.force_llm,
            save_log=req.save_log,
        )
    )
    return {
        "offline": offline_res,
        "llm_cascade": llm_res,
        "diff": {
            "changed": offline_res["final_label"] != llm_res["final_label"],
            "offline_label": offline_res["final_label"],
            "offline_label_zh": offline_res["final_label_zh"],
            "llm_label": llm_res["final_label"],
            "llm_label_zh": llm_res["final_label_zh"],
            "extra_latency_ms": round(llm_res["total_ms"] - offline_res["total_ms"], 2),
            "tokens_used": llm_res["llm_review"]["total_tokens"],
        },
    }


@router.get("/logs")
async def list_compliance_logs(
    mode: str | None = Query(default=None),
    gate: str | None = Query(default=None),
    data_type: str | None = Query(default=None),
    final_label: str | None = Query(default=None),
    llm_called: bool | None = Query(default=None),
    search: str | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
) -> dict[str, Any]:
    """List persisted compliance QA logs with live filtering and summary stats."""
    all_items = _read_all_logs()
    filtered: list[dict[str, Any]] = []
    q = (search or "").strip().lower()
    for item in all_items:
        if mode and mode != "all" and item.get("mode") != mode:
            continue
        if gate and gate != "all" and item.get("gate") != gate:
            continue
        if data_type and data_type != "all" and item.get("data_type") != data_type:
            continue
        if final_label and final_label != "all" and item.get("final_label") != final_label:
            continue
        if llm_called is not None and bool(item.get("llm_review", {}).get("llm_called")) != llm_called:
            continue
        if q:
            hay = " ".join(
                [
                    str(item.get("log_id") or ""),
                    str(item.get("input_preview") or ""),
                    str(item.get("final_label") or ""),
                    str(item.get("final_label_zh") or ""),
                    str(item.get("llm_review", {}).get("llm_reason") or ""),
                ]
            ).lower()
            if q not in hay:
                continue
        filtered.append(item)

    total_runs = len(all_items)
    offline_runs = sum(1 for x in all_items if x.get("mode") == "offline")
    llm_mode_runs = sum(1 for x in all_items if x.get("mode") == "llm_cascade")
    violations = sum(1 for x in all_items if x.get("is_violation"))
    llm_called_cnt = sum(1 for x in all_items if x.get("llm_review", {}).get("llm_called"))
    llm_overridden_cnt = sum(1 for x in all_items if x.get("llm_review", {}).get("overridden"))
    total_tokens = sum(int(x.get("llm_review", {}).get("total_tokens") or 0) for x in all_items)
    offline_ms_vals = [float(x.get("offline", {}).get("elapsed_ms") or 0.0) for x in all_items]
    llm_ms_vals = [
        float(x.get("llm_review", {}).get("latency_ms") or 0.0)
        for x in all_items
        if x.get("llm_review", {}).get("llm_called")
    ]

    return {
        "total": len(filtered),
        "offset": offset,
        "limit": limit,
        "items": filtered[offset : offset + limit],
        "stats": {
            "total_runs": total_runs,
            "offline_runs": offline_runs,
            "llm_mode_runs": llm_mode_runs,
            "violation_count": violations,
            "pass_count": total_runs - violations,
            "llm_called_count": llm_called_cnt,
            "llm_overridden_count": llm_overridden_cnt,
            "total_tokens": total_tokens,
            "avg_offline_ms": round(sum(offline_ms_vals) / len(offline_ms_vals), 2) if offline_ms_vals else 0.0,
            "avg_llm_ms": round(sum(llm_ms_vals) / len(llm_ms_vals), 1) if llm_ms_vals else 0.0,
        },
    }


@router.delete("/logs")
async def clear_compliance_logs() -> dict[str, Any]:
    """Clear persisted QA console logs."""
    path = _qa_log_path()
    with _log_lock:
        if path.exists():
            path.unlink()
    return {"cleared": True}


from app.gateway.routers.compliance_batch import batch_router  # noqa: E402

router.include_router(batch_router)
