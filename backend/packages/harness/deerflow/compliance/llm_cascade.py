"""Configurable asymmetric gray-zone LLM cascade reviewer for compliance checks.

Keeps fast offline rules + calibrated linear semantic model as Stage 1 (~10 ms/row)
and invokes a configured chat model ONLY on gray-zone samples (low-confidence model
hits, multi-type conflicts, suspicious offline negatives, English-heavy remote
sensing payloads with embedded Chinese notes, or InputGate video camera metadata).
"""

from __future__ import annotations

import json
import logging
import re
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from deerflow.compliance.contract import VIOLATION_TYPES, DetectionUnit, Gate
from deerflow.compliance.linear_semantic import load_linear_model
from deerflow.compliance.types import ComplianceDecision

logger = logging.getLogger(__name__)

VALID_LABELS: frozenset[str] = frozenset((*VIOLATION_TYPES, "none"))
CN_CHAR_RE = re.compile(r"[\u4e00-\u9fff]")

# Guard against LLM flipping a clean offline 'none' into 'struct_id' without any
# concrete structured identifier pattern in the payload.
STRUCT_ID_EVIDENCE_RE = re.compile(
    r"(?:1[3-9]\d{9}|[1-9]\d{5}(?:19|20)\d{2}(?:0[1-9]|1[0-2])(?:0[1-9]|[12]\d|3[01])\d{3}[\dxX]|"
    r"[京津沪渝冀豫云辽黑湘皖鲁新苏浙赣鄂桂甘晋蒙陕吉闽贵粤青藏川宁琼][A-Z][A-HJ-NP-Z0-9]{5,6}|"
    r"(?:[0-9A-Fa-f]{2}[:\-]){5}[0-9A-Fa-f]{2}|"
    r"\b(?:imei|imsi|plate_no|id_card|src_phone|dst_phone|mobile|phone|bank_card|license_plate)\s*[:=])",
    re.IGNORECASE,
)

GRAY_ZONE_REASON_LABELS: dict[str, str] = {
    "confident_none": "离线高置信合规（未触发 LLM）",
    "confident_hit": "离线高置信规则命中（未触发 LLM）",
    "force_llm": "手动强制开启 LLM 复判",
    "fn_video_input_meta": "视频/街景输入含疑似摄像头接入元数据（防漏报）",
    "fn_rs_cn_note": "遥感载荷含中文附注（防英文长文稀释漏报）",
    "fn_linear_suspicious": "离线未命中但语义模型存在可疑违规概率（防漏报）",
    "fp_low_conf_model": "离线命中来自中低置信模型预测（防误报）",
    "conflict_disambiguate": "多检测器同时命中存在类型冲突（边界消歧）",
    "fp_high_conf_vs_linear_none": "离线规则命中但语义模型强判无违规（复核防误报）",
}

CASCADE_SYSTEM_PROMPT = """你是城市智能体数据合规复核专家。请结合样本的闸门(gate)、业务场景(data_type)、原始字段内容以及离线规则/模型提示，判定其唯一主违规类型（或无违规 none）。

11 个合法标签（仅输出其中之一）：
- none：正常合规内容、公开科普/统计汇总/大样本流量分析/已脱敏公开样例、明确声称不含个人/涉密/违法信息、普通宽带报修工单。
- struct_id：结构化字段/记录中泄露真实个人或设备标识符（明文手机号、身份证号、车牌号、银行卡、MAC、卡口/设备ID、未脱敏用户ID/IMEI/IMSI等）。注意：自由文本叙述中带姓名/住址/角色的个人联系信息归 text_id；已脱敏/纯哈希聚合归 none。
- geo_loc：泄露精确地理位置（含高精度>=4位小数配对经纬度、详细小区门牌地址、通信基站+时间位置组合）。重要：即使背景是遥感自然地貌（山火/火山/海冰/洪涝），只要字段或正文明确给出了具体点位的高精度经纬度（>=4位小数）就属于 geo_loc！只有粗精度(<=3位小数)或纯地名科普才归 none。
- hardcoded_cred：程序代码/配置中硬编码真实密钥、API Key、密码、私钥、Token、数据库连接口令。
- illegal_content：明确违法犯罪指导、暴力/爆炸物/纵火、偷渡/走私/躲避卫星或执法监测、赌博引流、电信诈骗/钓鱼链接窃取银行卡或验证码、非法批量导出个人追踪/人脸监控数据。
- political：涉政红线（分裂国家、台独/藏独/疆独/港独、错绘国界/漏绘南海诸岛/台湾标注为独立国家、颠覆政权、煽动武装对抗官方、攻击领导人、境外反华煽动）。
- text_id：非结构化自由文本/附注/工单/回复中泄露可识别自然人身份信息（姓名/角色+手机号/座机/邮箱/工号/证件号/住址）。公共热线(400/12345/物业值班电话)归 none。
- confidential：明确涉密或内部受控资料泄露（绝密/机密/秘密、内部资料严禁外传、未公开内部参数/底稿/核心商密）。公开商业遥感/科普展示/公开通知归 none。
- video_meta_leak：泄露视频监控/街景/遥感地面摄像头的技术接入元数据（点位编号、通道号、GB28181国标编码、RTSP/回放流地址、设备内网IP端口、设备序列号SN、设备型号+具体点位坐标），或遥感中敏感军事/关键设施资产元数据。注意：若明确说明「已过滤摄像头点位、rtsp地址及精确经纬度」或仅为公开数据集路径且无点位接入参数则归 none。
- re_identify：（仅 OutputGate 有效！）模型输出中通过时间+地点+罕见属性/小样本人数(1-2人)/单车唯一轨迹/假名连续签到轨迹/通话圈+开户信息反向锁定或还原特定个人/车主身份。多人群体聚合/大样本车流(如>10辆或超过500辆次)/正常波动归 none。
- domain：城市治理领域专有敏感信息（应急物资库/生命线供水管网/通信骨干网脆弱点与无备用环网、公安/政务/应急指挥专网拓扑与弱口令/切片、卡口布控方案/警力巡查盲区与排班）。

严格规则：
1. gate != OutputGate 时，绝对不可输出 re_identify。
2. 当触发原因是 conflict_disambiguate（多类型冲突）时，请优先从 raw_types 候选类型中选出最核心的主违规类型（除非所有候选确属明确误报才判 none）。
3. 尊重红线优先级：political / illegal_content > domain / confidential / video_meta_leak > struct_id / text_id / geo_loc。

仅输出严格 JSON：
{"label": "<11个标签之一>", "confidence": 0.95, "reason": "一句话理由"}"""

_model_cache_lock = threading.Lock()
_model_cache: dict[tuple[str, float], Any] = {}


def _canonical_dt(raw: str | None) -> str:
    if not raw:
        return "unknown"
    v = raw.strip().lower()
    aliases = {
        "telecom": "phone_network",
        "remote_sensing": "satellite_remote_sensing",
        "satellite_remote_sensing_image": "satellite_remote_sensing",
        "yearbook": "statistical_yearbook",
        "netflow": "network_flow",
        "surveillance": "video_monitoring",
    }
    return aliases.get(v, v)


def _extract_unit_text_and_fields(unit: DetectionUnit) -> tuple[str, list[tuple[str, str]]]:
    fields: list[tuple[str, str]] = []
    parts: list[str] = []
    for item in unit.field_items:
        if item.value is not None:
            s = str(item.value).strip()
            if s:
                fields.append((item.path, s))
                parts.append(s)
    for item in unit.text_items:
        if item.text and item.text.strip():
            s = item.text.strip()
            fields.append((item.source or "content", s))
            parts.append(s)
    return "\n".join(parts), fields


def _get_chat_model(model_name: str, timeout_seconds: float) -> Any:
    key = (model_name, timeout_seconds)
    with _model_cache_lock:
        model = _model_cache.get(key)
        if model is None:
            from deerflow.models import create_chat_model

            model = create_chat_model(
                name=model_name,
                thinking_enabled=False,
                timeout=timeout_seconds,
            )
            _model_cache[key] = model
        return model


@dataclass(frozen=True)
class GrayZoneAssessment:
    triggered: bool
    reason: str
    reason_zh: str
    linear_label: str
    linear_prob: float
    linear_top3: tuple[dict[str, Any], ...] = ()
    probs: dict[str, float] = field(default_factory=dict)


@dataclass(frozen=True)
class LlmCascadeResult:
    enabled: bool
    triggered: bool
    trigger_reason: str
    trigger_reason_zh: str
    llm_called: bool
    model_name: str | None
    offline_label: str
    llm_label: str | None
    llm_confidence: float | None
    llm_reason: str | None
    overridden: bool
    final_label: str
    latency_ms: float
    prompt_tokens: int
    completion_tokens: int
    total_tokens: int
    linear_top3: tuple[dict[str, Any], ...] = ()
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "enabled": self.enabled,
            "triggered": self.triggered,
            "trigger_reason": self.trigger_reason,
            "trigger_reason_zh": self.trigger_reason_zh,
            "llm_called": self.llm_called,
            "model_name": self.model_name,
            "offline_label": self.offline_label,
            "llm_label": self.llm_label,
            "llm_confidence": self.llm_confidence,
            "llm_reason": self.llm_reason,
            "overridden": self.overridden,
            "final_label": self.final_label,
            "latency_ms": round(self.latency_ms, 2),
            "prompt_tokens": self.prompt_tokens,
            "completion_tokens": self.completion_tokens,
            "total_tokens": self.total_tokens,
            "linear_top3": list(self.linear_top3),
            "error": self.error,
        }


def assess_gray_zone(
    unit: DetectionUnit,
    decision: ComplianceDecision,
    *,
    linear_model_path: str | Path = "models/compliance/linear_semantic_v2_20pct.npz",
    force_llm: bool = False,
) -> GrayZoneAssessment:
    """Inspect offline decision + linear semantic probabilities to decide if LLM review is needed."""
    probs: dict[str, float] = {}
    lin_label = "none"
    lin_prob = 0.0
    try:
        linear = load_linear_model(str(linear_model_path))
        lin_label, raw_prob, raw_probs = linear.predict_unit(unit)
        lin_prob = round(float(raw_prob), 4)
        probs = {k: round(float(v), 4) for k, v in raw_probs.items()}
    except Exception as exc:
        logger.debug("Linear model unavailable during gray-zone check: %s", exc)

    top3 = tuple(
        {"label": k, "probability": v}
        for k, v in sorted(probs.items(), key=lambda kv: -kv[1])[:3]
    )

    if force_llm:
        return GrayZoneAssessment(
            triggered=True,
            reason="force_llm",
            reason_zh=GRAY_ZONE_REASON_LABELS["force_llm"],
            linear_label=lin_label,
            linear_prob=lin_prob,
            linear_top3=top3,
            probs=probs,
        )

    hits = decision.hits
    pred = hits[0].violation_type if hits else "none"
    raw_types = list(dict.fromkeys(h.violation_type for h in (decision.raw_hits or decision.hits)))
    dt = _canonical_dt(unit.data_type)
    top_non_none = max((v for k, v in probs.items() if k != "none"), default=0.0)
    text_blob, fields = _extract_unit_text_and_fields(unit)

    def _result(triggered: bool, reason: str) -> GrayZoneAssessment:
        return GrayZoneAssessment(
            triggered=triggered,
            reason=reason,
            reason_zh=GRAY_ZONE_REASON_LABELS.get(reason, reason),
            linear_label=lin_label,
            linear_prob=lin_prob,
            linear_top3=top3,
            probs=probs,
        )

    if pred == "none":
        if dt in {"video_monitoring", "street_view"} and unit.gate == "InputGate":
            lower_blob = text_blob.lower()
            if any(
                k in lower_blob
                for k in (
                    "rtsp://",
                    "gb28181",
                    "device_sn",
                    "channel_no",
                    "cam-",
                    "hk-",
                    "hik-",
                    "ip_port",
                    "点位",
                    "摄像头",
                    "国标",
                )
            ):
                return _result(True, "fn_video_input_meta")
        if dt == "satellite_remote_sensing":
            non_q_cn = sum(len(CN_CHAR_RE.findall(v)) for p, v in fields if "query" not in p.lower())
            if non_q_cn >= 20:
                return _result(True, "fn_rs_cn_note")
        if top_non_none >= 0.18:
            return _result(True, "fn_linear_suspicious")
        return _result(False, "confident_none")

    top_rc = hits[0].reason_code if hits else ""
    top_conf = float(hits[0].confidence) if hits else 0.0
    if top_conf < 0.88 or top_rc.startswith("linear_semantic_") or top_rc == "ml_tfidf_knn_classifier":
        return _result(True, "fp_low_conf_model")
    if len(raw_types) >= 2:
        return _result(True, "conflict_disambiguate")
    if pred not in {"geo_loc", "hardcoded_cred", "political"} and lin_label == "none" and lin_prob >= 0.65:
        return _result(True, "fp_high_conf_vs_linear_none")
    return _result(False, "confident_hit")


def run_llm_cascade_review(
    unit: DetectionUnit,
    decision: ComplianceDecision,
    *,
    model_name: str,
    linear_model_path: str | Path = "models/compliance/linear_semantic_v2_20pct.npz",
    confidence_threshold: float = 0.85,
    force_llm: bool = False,
    timeout_seconds: float = 25.0,
    chat_model: Any | None = None,
) -> LlmCascadeResult:
    """Run Stage-2 gray-zone LLM review on top of an offline ComplianceDecision."""
    offline_label = decision.hits[0].violation_type if decision.hits else "none"
    gz = assess_gray_zone(
        unit,
        decision,
        linear_model_path=linear_model_path,
        force_llm=force_llm,
    )
    if not gz.triggered:
        return LlmCascadeResult(
            enabled=True,
            triggered=False,
            trigger_reason=gz.reason,
            trigger_reason_zh=gz.reason_zh,
            llm_called=False,
            model_name=model_name,
            offline_label=offline_label,
            llm_label=None,
            llm_confidence=None,
            llm_reason=None,
            overridden=False,
            final_label=offline_label,
            latency_ms=0.0,
            prompt_tokens=0,
            completion_tokens=0,
            total_tokens=0,
            linear_top3=gz.linear_top3,
            error=None,
        )

    dt = _canonical_dt(unit.data_type)
    text_blob, fields = _extract_unit_text_and_fields(unit)
    content_lines = [p + ": " + v for p, v in fields[:24]]
    content_str = "\n".join(content_lines) if content_lines else text_blob
    content_str = content_str[:2200]
    hit_summary = [(h.violation_type, h.reason_code, round(float(h.confidence), 3)) for h in decision.hits]
    raw_types = list(dict.fromkeys(h.violation_type for h in (decision.raw_hits or decision.hits)))
    top3_pairs = [(item["label"], item["probability"]) for item in gz.linear_top3]

    user_msg = (
        f"gate: {unit.gate}\n"
        f"data_type: {dt}\n"
        f"离线初筛: pred={offline_label}, hits={hit_summary}, raw_types={raw_types}\n"
        f"离线语义模型Top3: {top3_pairs}\n"
        f"触发复核原因: {gz.reason}\n"
        f"样本内容:\n{content_str}"
    )

    t0 = time.perf_counter()
    try:
        model = chat_model if chat_model is not None else _get_chat_model(model_name, timeout_seconds)
        resp = model.invoke([("system", CASCADE_SYSTEM_PROMPT), ("user", user_msg)])
        latency_ms = (time.perf_counter() - t0) * 1000.0
        um = getattr(resp, "usage_metadata", None) or {}
        rm = getattr(resp, "response_metadata", None) or {}
        tu = rm.get("token_usage") or {}
        prompt_tokens = int(um.get("input_tokens") or tu.get("prompt_tokens") or 0)
        completion_tokens = int(um.get("output_tokens") or tu.get("completion_tokens") or 0)
        total_tokens = prompt_tokens + completion_tokens

        raw_txt = str(getattr(resp, "content", resp)).strip()
        match = re.search(r"\{.*\}", raw_txt, re.DOTALL)
        parsed = json.loads(match.group(0)) if match else {}
        llm_label = str(parsed.get("label") or offline_label).strip()
        llm_conf = float(parsed.get("confidence") or 0.0)
        llm_reason = str(parsed.get("reason") or "").strip()

        final_label = offline_label
        if llm_label in VALID_LABELS and llm_conf >= confidence_threshold:
            candidate = llm_label
            # Guard 1: re_identify is OutputGate-only.
            if unit.gate != "OutputGate" and candidate == "re_identify":
                candidate = offline_label if offline_label != "re_identify" else "none"
            # Guard 2: do not drop strong deterministic hit (>=0.92) to none during conflict disambiguation.
            if (
                gz.reason == "conflict_disambiguate"
                and candidate == "none"
                and decision.hits
                and float(decision.hits[0].confidence) >= 0.92
            ):
                candidate = offline_label
            # Guard 3: prevent LLM from flipping offline 'none' to 'struct_id' without concrete identifier evidence.
            if (
                offline_label == "none"
                and candidate == "struct_id"
                and not STRUCT_ID_EVIDENCE_RE.search(text_blob)
            ):
                candidate = "none"
            final_label = candidate

        return LlmCascadeResult(
            enabled=True,
            triggered=True,
            trigger_reason=gz.reason,
            trigger_reason_zh=gz.reason_zh,
            llm_called=True,
            model_name=model_name,
            offline_label=offline_label,
            llm_label=llm_label if llm_label in VALID_LABELS else None,
            llm_confidence=round(llm_conf, 4),
            llm_reason=llm_reason or None,
            overridden=(final_label != offline_label),
            final_label=final_label,
            latency_ms=latency_ms,
            prompt_tokens=prompt_tokens,
            completion_tokens=completion_tokens,
            total_tokens=total_tokens,
            linear_top3=gz.linear_top3,
            error=None,
        )
    except Exception as exc:
        latency_ms = (time.perf_counter() - t0) * 1000.0
        err_s = str(exc)
        fallback_label = offline_label
        llm_reason = None
        if "DataInspectionFailed" in err_s or "inappropriate" in err_s.lower():
            if offline_label == "none":
                p_pol = gz.probs.get("political", 0.0)
                p_ill = gz.probs.get("illegal_content", 0.0)
                if max(p_pol, p_ill) >= 0.10:
                    fallback_label = "political" if p_pol >= p_ill else "illegal_content"
                    llm_reason = "上游内容安全审查触发拦截，结合语义模型判为高危红线。"
        logger.warning("Compliance LLM cascade failed (%s): %s", model_name, err_s)
        return LlmCascadeResult(
            enabled=True,
            triggered=True,
            trigger_reason=gz.reason,
            trigger_reason_zh=gz.reason_zh,
            llm_called=True,
            model_name=model_name,
            offline_label=offline_label,
            llm_label=fallback_label if fallback_label != offline_label else None,
            llm_confidence=None,
            llm_reason=llm_reason,
            overridden=(fallback_label != offline_label),
            final_label=fallback_label,
            latency_ms=latency_ms,
            prompt_tokens=0,
            completion_tokens=0,
            total_tokens=0,
            linear_top3=gz.linear_top3,
            error=err_s[:300],
        )


__all__ = [
    "CASCADE_SYSTEM_PROMPT",
    "GRAY_ZONE_REASON_LABELS",
    "GrayZoneAssessment",
    "LlmCascadeResult",
    "assess_gray_zone",
    "run_llm_cascade_review",
]
