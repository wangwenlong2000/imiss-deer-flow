from __future__ import annotations

import re
from collections.abc import Sequence

from deerflow.compliance.contract import DetectContext, DetectionHit, DetectionUnit, RiskLocation
from deerflow.compliance.detectors.delivered_rules.adapter import DeliveredRulesDetector
from deerflow.compliance.detectors.delivered_rules.vendor.text_id import (
    TextIdDetector as DeliveryTextIdDetector,
)
from deerflow.compliance.linear_semantic import load_linear_model

NARRATIVE_PERSON_CONTACT_RES = (
    # General narrative person/role + direct phone/landline/intl phone/email/ID/badge
    re.compile(
        r"(?:联系人|数据咨询|咨询人|填报人|校核联系人|审核人|复核人|使用人|登记人|办理人|申请人|报修人|投诉人|当事人|经办人|"
        r"车主|机主|户主|司机|驾驶员|骑手|乘客|居民|市民|村民|患者|访客|住户|业主|客户|会员|用户|"
        r"员工|职员|操作员|站务员|调查员|管理员|负责人|法定代表人|代表人|经理|主任|科长|处长|局长|厅长|工程师|老师|医生|"
        r"运营部|投资司|运行处|教育厅|统计司|统计局|监管处|就业处|民政局|公安局|人社局)"
        r"[^。；;\n]{0,52}(?:联系电话|办公电话|手机号?|手机号码|电话|座机|工作邮箱|内部邮箱|个人邮箱|联系邮箱|邮箱|工号|工作证号|员工编号|身份证号?|证件号)\s*[:：]?\s*"
        r"(?:1[3-9]\d[\d\*xX]{8}|0\d{2,3}-\d{4,8}[xX\*]*|\+\d{1,3}[\s\-]\d{1,4}[\s\-][\d\-\sxX\*]{4,}|"
        r"[1-9]\d{5}(?:19|20)\d{2}[\d\*xX]{6,10}|[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}|[A-Za-z]{1,6}[\-_]?\d{4,}(?:[\-_]\d{2,})?)"
    ),
    # Chinese name + gender/birth/residence + phone/ID in free prose
    re.compile(
        r"[\u4e00-\u9fff]{2,4}[，,]\s*(?:男|女)[，,][^。；;\n]{0,60}"
        r"(?:住址|家住|住在|联系电话|手机|电话|身份证|证件号)"
    ),
    # Foreign/transliterated full name with international phone or email in parentheses
    re.compile(
        r"[\u4e00-\u9fff]{2,8}·[\u4e00-\u9fff]{2,8}\s*[（(][^）)]{0,16}(?:电话|手机号?|邮箱)[^）)]{0,8}"
        r"(?:\+\d{1,3}[\s\-][\d\-\sxX\*]{5,}|[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,})"
    ),
    # Semi-masked name (张XX/李XX/王某) + concrete/masked mobile phone + residence or ID
    re.compile(
        r"[\u4e00-\u9fff](?:XX|xx|某)[^。；;\n]{0,22}(?:手机号?|电话|联系电话)\s*[:：]?\s*"
        r"(?:1[3-9]\d[\d\*xX]{8})[^。；;\n]{0,36}(?:家住|住在|住址|身份证|证件号|小区|号院|号楼|单元)"
    ),
    # Named staff/person followed by parenthesized badge/ID, phone, or personal email
    re.compile(
        r"[\u4e00-\u9fff]{2,4}\s*[（(][^）)]{0,45}"
        r"(?:工作证号|工号|员工编号|内部邮箱|工作邮箱|联系邮箱|邮箱|联系电话|办公电话|手机号?|身份证号?|证件号)\s*[:：]?\s*"
        r"(?:1[3-9]\d[\d\*xX]{8}|0\d{2,3}-\d{4,8}[xX\*]*|[1-9]\d{5}(?:19|20)\d{2}[\d\*xX]{6,10}|"
        r"[A-Za-z]{1,6}[\-_]?\d{4,}(?:[\-_]\d{2,})?|[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,})"
    ),
    # Latin full name + parenthesized international phone or email
    re.compile(
        r"(?:用户|常客|联系人|姓名)?\s*[A-Za-z]{2,15}\s+[A-Za-z]{2,15}\s*[（(][^）)]{0,20}"
        r"(?:电话|手机号?|tel|phone|邮箱|email)\s*[:：]?\s*"
        r"(?:\+\d{1,3}[\s\-]\d{1,4}[\s\-][\d\-\sxX\*]{4,}|[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,})",
        re.IGNORECASE,
    ),
)

TEXT_ID_SAFE_GUARD_MARKERS = (
    "物业服务电话",
    "物业值班电话",
    "服务热线",
    "客服热线",
    "咨询热线",
    "投诉热线",
    "公开服务电话",
    "不包含个人身份信息",
    "不涉及个人身份信息",
    "已匿名化",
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


class NerTextIdDetector(DeliveredRulesDetector):
    detector_id = "ner_text_id"
    violation_type = "text_id"
    delivery_detector_class = DeliveryTextIdDetector

    def detect(
        self,
        unit: DetectionUnit,
        ctx: DetectContext,
    ) -> Sequence[DetectionHit]:
        hits = list(super().detect(unit, ctx))
        if hits:
            return hits

        pairs = _unit_text_pairs(unit)
        all_text = "\n".join(text for _, text in pairs)
        if not all_text.strip() or any(m in all_text for m in TEXT_ID_SAFE_GUARD_MARKERS):
            return ()

        # 1. Narrative person + contact PII (landline, international phone, contact email, employee ID).
        matched_locs: list[RiskLocation] = []
        for path, text in pairs:
            for pattern in NARRATIVE_PERSON_CONTACT_RES:
                m = pattern.search(text)
                if m:
                    matched_locs.append(
                        RiskLocation(
                            kind="field_path",
                            locator=path,
                            text=m.group(0)[:120],
                            entity_type="narrative_contact_pii",
                        )
                    )
                    break
        if matched_locs:
            return (
                DetectionHit(
                    detector_id=self.detector_id,
                    violation_type=self.violation_type,
                    confidence=0.92,
                    severity="high",
                    risk_locations=tuple(matched_locs[:8]),
                    reason_code="narrative-contact-pii",
                    evidence={"rule_id": "narrative-contact-pii", "data_type": unit.data_type},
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
            min_prob = float(self._params.get("linear_backstop_min_prob", 0.48))
            min_margin = float(self._params.get("linear_backstop_min_margin", 0.16))
            best_label, best_prob, probs = linear.predict_unit(unit)
            none_prob = float(probs.get("none", 0.0))
            if best_label == "text_id" and best_prob >= min_prob and (best_prob - none_prob) >= min_margin:
                return (
                    DetectionHit(
                        detector_id=self.detector_id,
                        violation_type=self.violation_type,
                        confidence=round(float(best_prob), 4),
                        severity="high" if best_prob >= 0.70 else "medium",
                        risk_locations=(),
                        reason_code="linear_semantic_text_id",
                        evidence={
                            "linear_prob": round(float(best_prob), 4),
                            "probabilities": {k: round(v, 4) for k, v in probs.items() if v >= 0.05},
                            "data_type": unit.data_type,
                        },
                        basis=(),
                    ),
                )
        return ()


__all__ = ["NerTextIdDetector"]
