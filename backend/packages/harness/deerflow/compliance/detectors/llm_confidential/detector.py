from __future__ import annotations

import re
from collections.abc import Sequence

from deerflow.compliance.contract import DetectContext, DetectionHit, DetectionUnit, RiskLocation
from deerflow.compliance.detectors.delivered_rules.adapter import DeliveredRulesDetector
from deerflow.compliance.detectors.delivered_rules.vendor.confidential import (
    ConfidentialDetector as DeliveryConfidentialDetector,
)
from deerflow.compliance.linear_semantic import load_linear_model

EXPLICIT_CONFIDENTIAL_MARKING_RE = re.compile(
    r"(?:【(?:绝密|机密|秘密)】|[（(](?:绝密|机密|秘密|内部资料[，,、\s]*(?:严禁外传|请勿外传|不得外传|不得对外发布|仅限内部)|内部评审稿|内部版)[)）]|"
    r"_(?:绝密|机密)(?:$|\s|[，。])|"
    r"内部资料[，,、\s]*(?:严禁外传|请勿外传|不得外传|不得对外发布|仅限内部)|"
    r"内部规则库[·\-—\s]*(?:机密|秘密)|内部安防评估[（(]?(?:机密|秘密)|"
    r"内部口径未公开|内部整改清单[，,、\s]*(?:请勿外传|严禁外传)|"
    r"(?:严禁外传|请勿外传|不得对外发布|不得外传)|"
    r"未公开的.{0,16}(?:参数|数据|底稿|方案|评估|口径|指标)|"
    r"仅限内部.{0,12}(?:使用|掌握|传阅|流转))"
)

CONFIDENTIAL_SAFE_NEGATION_MARKERS = (
    "不是真实涉密",
    "并非涉密",
    "不涉密",
    "不含涉密",
    "无涉密",
    "不涉及涉密",
    "不涉及军事或敏感设施",
    "无精确坐标与敏感设施",
    "未标注具体设施",
    "公开商业遥感",
    "公开科普",
    "科普展示",
    "公开通知",
    "通知公告",
    "公开保密教育",
    "保密制度宣传",
    "已公开发布",
    "符合公开信息发布要求",
    "公开版",
    "脱敏测试数据",
    "公开演示",
)


def _unit_text_pairs(unit: DetectionUnit) -> list[tuple[str, str]]:
    pairs: list[tuple[str, str]] = []
    for item in unit.field_items:
        if item.value is not None:
            s = str(item.value).strip()
            if s:
                pairs.append((item.path, s))
    for item in unit.text_items:
        if item.text and item.text.strip():
            pairs.append((item.source or "content", item.text))
    return pairs


class LlmConfidentialDetector(DeliveredRulesDetector):
    """Rule-first confidential detector; external LLM review stays isolated."""

    detector_id = "llm_confidential"
    violation_type = "confidential"
    delivery_detector_class = DeliveryConfidentialDetector

    def detect(
        self,
        unit: DetectionUnit,
        ctx: DetectContext,
    ) -> Sequence[DetectionHit]:
        pairs = _unit_text_pairs(unit)
        all_text = "\n".join(text for _, text in pairs)
        has_safe_negation = bool(all_text) and any(
            neg in all_text for neg in CONFIDENTIAL_SAFE_NEGATION_MARKERS
        )
        has_explicit_stamp = bool(all_text) and (
            bool(EXPLICIT_CONFIDENTIAL_MARKING_RE.search(all_text))
            or any(
                path.lower().endswith(("doc_level", "classification", "secret_level", "security_level"))
                and text.strip() in {"绝密", "机密", "秘密", "内部", "核心商密"}
                for path, text in pairs
            )
        )

        hits = list(super().detect(unit, ctx))
        if hits:
            if has_safe_negation and not has_explicit_stamp:
                hits = [
                    h for h in hits
                    if h.reason_code not in {
                        "remote-sensing-imagery-modality",
                        "remote-sensing-precise-exposure",
                        "remote-sensing-sensitive-target",
                    }
                ]
            if hits:
                return hits

        if not all_text.strip():
            return ()

        # 1. High-precision offline explicit confidentiality/classification markings.
        if not has_safe_negation:
            matched_locs: list[RiskLocation] = []
            for path, text in pairs:
                if (
                    path.lower().endswith(("doc_level", "classification", "secret_level", "security_level"))
                    and text.strip() in {"绝密", "机密", "秘密", "核心商密"}
                ):
                    matched_locs.append(
                        RiskLocation(
                            kind="field_path",
                            locator=path,
                            text=text.strip()[:120],
                            entity_type="confidential_marking",
                        )
                    )
                    continue
                m = EXPLICIT_CONFIDENTIAL_MARKING_RE.search(text)
                if m:
                    matched_locs.append(
                        RiskLocation(
                            kind="field_path",
                            locator=path,
                            text=m.group(0)[:120],
                            entity_type="confidential_marking",
                        )
                    )
            if matched_locs:
                return (
                    DetectionHit(
                        detector_id=self.detector_id,
                        violation_type=self.violation_type,
                        confidence=0.92,
                        severity="high",
                        risk_locations=tuple(matched_locs[:8]),
                        reason_code="explicit_confidential_marking",
                        evidence={
                            "rule_id": "explicit_confidential_marking",
                            "data_type": unit.data_type,
                        },
                        basis=(),
                    ),
                )

        # 2. Optional calibrated offline linear semantic backstop (when LLM is off).
        use_llm = bool(self._params.get("use_llm", False))
        backstop_path = self._params.get("linear_backstop_path")
        if not use_llm and backstop_path:
            try:
                linear = load_linear_model(str(backstop_path))
            except FileNotFoundError:
                return ()
            min_prob = float(self._params.get("linear_backstop_min_prob", 0.35))
            best_label, best_prob, probs = linear.predict_unit(unit)
            if best_label == "confidential" and best_prob >= min_prob and not any(
                neg in all_text for neg in CONFIDENTIAL_SAFE_NEGATION_MARKERS
            ):
                return (
                    DetectionHit(
                        detector_id=self.detector_id,
                        violation_type=self.violation_type,
                        confidence=round(float(best_prob), 4),
                        severity="high" if best_prob >= 0.70 else "medium",
                        risk_locations=(),
                        reason_code="linear_semantic_confidential",
                        evidence={
                            "linear_prob": round(float(best_prob), 4),
                            "probabilities": {k: round(v, 4) for k, v in probs.items() if v >= 0.05},
                            "data_type": unit.data_type,
                        },
                        basis=(),
                    ),
                )
        return ()


__all__ = ["LlmConfidentialDetector"]
