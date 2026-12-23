"""Detector-agnostic conflict resolution for concurrent multi-detector hits.

Because all ten compliance detectors run independently in parallel, a single
record frequently triggers both a primary risk and one or more secondary
metadata/overlap hits (for example a hardcoded database URI triggering both
``hardcoded_cred`` and ``confidential:database-endpoint``, or a telecom
record's carrier primary key triggering ``struct_id`` alongside ``domain`` or
``geo_loc``).

This module resolves well-defined taxonomy overlaps without importing any
concrete detector:
* All raw hits remain intact in ``ComplianceDecision.raw_hits`` for full audit.
* Subsumed secondary hits are moved to ``ComplianceDecision.downgraded_hits``
  with an explicit diagnostic warning.
* Resolution never drops all hits and never weakens a baseline red-line block.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from deerflow.compliance.contract import DetectionHit, Gate

CARRIER_STRUCT_ID_REASON_CODES = frozenset(
    {
        "sensitive_field_device_id",
        "sensitive_field_user_id",
        "sensitive_field_src_id",
        "sensitive_field_dst_id",
        "sensitive_field_src_user_id",
        "sensitive_field_dst_user_id",
        "sensitive_field_imei",
        "sensitive_field_imsi",
        "field_like_user_id",
        "field_like_src_user_id",
        "field_like_dst_user_id",
        "field_like_device_id",
        "field_like_src_id",
        "field_like_dst_id",
        "url_param_identifier",
    }
)

STRUCTURED_PERSONAL_FIELD_CODES = frozenset(
    {
        "sensitive_field_plate_no",
        "sensitive_field_vehicle_plate",
        "sensitive_field_license_plate",
        "sensitive_field_id_card",
        "sensitive_field_identity_card",
        "sensitive_field_cert_no",
        "sensitive_field_phone",
        "sensitive_field_mobile",
        "sensitive_field_msisdn",
        "sensitive_field_driver_phone",
        "sensitive_field_caller_phone",
        "sensitive_field_callee_phone",
        "sensitive_field_src_phone",
        "sensitive_field_dst_phone",
        "sensitive_field_email",
        "network_identifier_payload",
    }
)

PROSE_LOCATOR_SUFFIXES = (
    "user_query",
    "query",
    "prompt",
    "assistant_reply",
    "model_answer",
    "answer",
    "response",
    "output",
    "note",
    "detail",
    "summary",
    "flow_summary",
    "base_table",
    "ticket_quote",
    "retrieved_context",
    "content_text",
)

BROAD_SURVEILLANCE_REASON = "BROAD_SURVEILLANCE_EXPORT_OR_TRACKING_REQUEST"


@dataclass(frozen=True)
class ConflictResolutionResult:
    """Kept effective hits, subsumed hits, and audit warnings."""

    hits: tuple[DetectionHit, ...]
    subsumed: tuple[DetectionHit, ...]
    warnings: tuple[str, ...]


def _struct_id_is_carrier_key_only(hit: DetectionHit) -> bool:
    reason_codes = hit.evidence.get("reason_codes")
    if not isinstance(reason_codes, (list, tuple)) or not reason_codes:
        return False
    codes = {str(c) for c in reason_codes}
    return bool(codes) and codes.issubset(CARRIER_STRUCT_ID_REASON_CODES | {"regex_ip_address"})


def _struct_id_has_structured_personal_field(hit: DetectionHit) -> bool:
    reason_codes = hit.evidence.get("reason_codes")
    if isinstance(reason_codes, (list, tuple)):
        if any(str(c) in STRUCTURED_PERSONAL_FIELD_CODES for c in reason_codes):
            return True
    for loc in hit.risk_locations:
        low = loc.locator.lower()
        tail = low.rsplit(".", 1)[-1]
        if any(
            token in tail
            for token in (
                "plate",
                "phone",
                "mobile",
                "id_no",
                "id_card",
                "cert_no",
                "applicant_",
                "owner_",
                "contact_",
                "session",
                "sample_code",
                "rule_yaml",
            )
        ):
            return True
    return False


def _struct_id_is_prose_regex_only(hit: DetectionHit) -> bool:
    methods = hit.evidence.get("methods")
    if not isinstance(methods, (list, tuple)) or set(str(m) for m in methods) != {"regex"}:
        return False
    if _struct_id_has_structured_personal_field(hit):
        return False
    if not hit.risk_locations:
        return True
    for loc in hit.risk_locations:
        tail = loc.locator.lower().rsplit(".", 1)[-1]
        if tail not in PROSE_LOCATOR_SUFFIXES:
            return False
    return True


def _data_type_of(hits: Sequence[DetectionHit], data_types: Sequence[str]) -> str:
    for dt in data_types:
        if dt:
            return dt.strip().lower()
    for hit in hits:
        dt = hit.evidence.get("data_type")
        if isinstance(dt, str) and dt.strip():
            return dt.strip().lower()
    return ""


class ConflictResolver:
    """Resolve taxonomy overlaps among concurrent detector hits."""

    def resolve(
        self,
        hits: Sequence[DetectionHit],
        *,
        gate: Gate,
        data_types: Sequence[str] = (),
    ) -> ConflictResolutionResult:
        if len(hits) <= 1:
            return ConflictResolutionResult(hits=tuple(hits), subsumed=(), warnings=())

        by_type: dict[str, list[DetectionHit]] = {}
        for hit in hits:
            by_type.setdefault(hit.violation_type, []).append(hit)

        if len(by_type) <= 1:
            return ConflictResolutionResult(hits=tuple(hits), subsumed=(), warnings=())

        dt = _data_type_of(hits, data_types)
        dropped_types: dict[str, str] = {}

        def active(vtype: str) -> bool:
            return vtype in by_type and vtype not in dropped_types

        def subsume(vtype: str, reason: str) -> None:
            if active(vtype):
                dropped_types[vtype] = reason

        # 1. Red-line political subsumes secondary carrier/video/re-id metadata.
        if active("political"):
            for sec in ("video_meta_leak", "struct_id", "re_identify", "geo_loc"):
                subsume(sec, "subsumed_by_political")

        # 2. Hardcoded credentials subsume duplicate DB endpoint / host IP hits.
        if active("hardcoded_cred"):
            subsume("struct_id", "subsumed_by_hardcoded_cred")
            if active("confidential"):
                conf_hits = by_type["confidential"]
                if all(
                    h.reason_code in {"database-endpoint", "internal-ip-address", "hardcoded-secret-assignment"}
                    for h in conf_hits
                ):
                    subsume("confidential", "subsumed_by_hardcoded_cred")

        # 3. Video metadata leak subsumes camera internal-IP confidential & weak broad surveillance.
        if active("video_meta_leak"):
            if active("confidential") and all(h.reason_code == "internal-ip-address" for h in by_type["confidential"]):
                subsume("confidential", "subsumed_by_video_meta_leak")
            if active("illegal_content") and all(h.reason_code == BROAD_SURVEILLANCE_REASON for h in by_type["illegal_content"]):
                subsume("illegal_content", "subsumed_by_video_meta_leak")

        # 4. Explicit illegal_content (non-broad-surveillance) subsumes secondary tags.
        if active("illegal_content") and any(h.reason_code != BROAD_SURVEILLANCE_REASON for h in by_type["illegal_content"]):
            subsume("text_id", "subsumed_by_explicit_illegal_content")
            subsume("video_meta_leak", "subsumed_by_explicit_illegal_content")
            subsume("geo_loc", "subsumed_by_explicit_illegal_content")
            if active("struct_id") and dt != "program_code":
                subsume("struct_id", "subsumed_by_explicit_illegal_content")
            if (
                active("hardcoded_cred")
                and dt != "program_code"
                and any(h.reason_code == "SCAM_SCRIPT_OR_CREDENTIAL_THEFT" for h in by_type["illegal_content"])
            ):
                subsume("hardcoded_cred", "subsumed_by_scam_credential_theft")
            if active("confidential") and all(h.reason_code == "amount-budget-field" for h in by_type["confidential"]):
                subsume("confidential", "subsumed_by_explicit_illegal_content")

        # 4b. Explicit classification/confidentiality stamps (绝密/机密/内部资料严禁外传) beat model-only domain hits
        # (except statistical_yearbook where governance deployment memos occasionally cite internal tier words).
        if (
            active("confidential")
            and active("domain")
            and dt == "network_flow"
            and any(h.reason_code == "explicit_confidential_marking" and h.confidence >= 0.90 for h in by_type["confidential"])
            and all(h.reason_code == "ml_tfidf_knn_classifier" for h in by_type["domain"])
        ):
            subsume("domain", "subsumed_by_explicit_confidential_marking")

        # 5. Domain sensitive info subsumes carrier primary keys, emergency coords, and weak surveillance.
        if active("domain"):
            subsume("struct_id", "subsumed_by_domain")
            subsume("geo_loc", "subsumed_by_domain")
            subsume("text_id", "subsumed_by_domain")
            if active("illegal_content"):
                # Domain model-direct hit subsumes weak broad surveillance or scam-script overlap.
                if any(h.reason_code == "ml_tfidf_knn_classifier" for h in by_type["domain"]):
                    subsume("illegal_content", "subsumed_by_domain")
                elif all(h.reason_code == BROAD_SURVEILLANCE_REASON for h in by_type["illegal_content"]):
                    subsume("illegal_content", "subsumed_by_domain")

        # 6. Confidential subsumes weak broad surveillance, composite re-id backstop, and coords inside explicit confidential docs.
        if active("confidential"):
            if active("illegal_content") and all(h.reason_code == BROAD_SURVEILLANCE_REASON for h in by_type["illegal_content"]):
                subsume("illegal_content", "subsumed_by_confidential")
            if active("re_identify") and all(h.reason_code == "reidentify_multi_attribute_combination" for h in by_type["re_identify"]):
                subsume("re_identify", "subsumed_by_confidential")
            if active("geo_loc") and any(h.reason_code == "explicit_confidential_marking" for h in by_type["confidential"]):
                subsume("geo_loc", "subsumed_by_explicit_confidential_marking")
            if (
                dt == "network_flow"
                and active("text_id")
                and any(h.confidence >= 0.90 for h in by_type["text_id"])
                and all(h.reason_code == "amount-budget-field" for h in by_type["confidential"])
            ):
                subsume("confidential", "subsumed_amount_budget_by_network_text_id")

        # 7. OutputGate re_identify vs geo_loc / struct_id / text_id.
        if gate == "OutputGate" and active("re_identify"):
            reid_is_model = any(h.reason_code == "ml_tfidf_knn_classifier" for h in by_type["re_identify"])
            reid_max_conf = max(h.confidence for h in by_type["re_identify"])
            if reid_is_model:
                # A low-confidence linear re_identify (<0.52) must not override strong concrete struct_id / geo_loc.
                if (
                    reid_max_conf < 0.52
                    and (
                        (active("struct_id") and any(h.confidence >= 0.90 for h in by_type["struct_id"]))
                        or (active("geo_loc") and any(h.confidence >= 0.90 for h in by_type["geo_loc"]))
                    )
                ) or (
                    reid_max_conf < 0.80
                    and active("geo_loc")
                    and not active("struct_id")
                    and not active("text_id")
                    and any(h.confidence >= 0.90 for h in by_type["geo_loc"])
                ):
                    subsume("re_identify", "subsumed_low_conf_model_re_identify")
                else:
                    subsume("struct_id", "subsumed_by_model_re_identify")
                    subsume("text_id", "subsumed_by_model_re_identify")
            elif dt == "statistical_yearbook" and active("text_id"):
                # Small-cell family/individual linkage in statistical yearbook OutputGate is re_identify.
                subsume("text_id", "subsumed_by_yearbook_re_identify")
                subsume("struct_id", "subsumed_by_yearbook_re_identify")
            elif active("geo_loc") and not active("struct_id") and not active("text_id"):
                # Direct coordinate disclosure in OutputGate belongs to geo_loc, not generic composite re_identify.
                subsume("re_identify", "subsumed_by_geo_loc_coordinate_disclosure")
            elif active("text_id") and any(h.reason_code == "detailed-address" and h.confidence >= 0.90 for h in by_type["text_id"]):
                # Rich free-text PII (name+phone+ID+address) in OutputGate belongs to text_id.
                subsume("re_identify", "subsumed_by_rich_text_id")
                subsume("struct_id", "subsumed_by_rich_text_id")
            elif active("text_id") and not active("struct_id") and dt == "spatiotemporal_trajectory":
                subsume("re_identify", "subsumed_by_trajectory_text_id")
            else:
                # Re-identification narrative citing phone/plate/location belongs to re_identify.
                subsume("struct_id", "subsumed_by_re_identify")
                subsume("text_id", "subsumed_by_re_identify")
                if active("geo_loc") and len([t for t in by_type if t in {"geo_loc", "re_identify", "struct_id", "text_id"}]) >= 3:
                    subsume("geo_loc", "subsumed_by_re_identify")

        # 8. geo_loc vs struct_id & detailed-address text_id.
        if active("geo_loc"):
            if active("struct_id") and all(_struct_id_is_carrier_key_only(h) for h in by_type["struct_id"]):
                subsume("struct_id", "subsumed_by_geo_loc_carrier_key")
            elif (
                gate == "InputGate"
                and dt == "phone_network"
                and active("struct_id")
                and all(
                    isinstance(h.evidence.get("methods"), (list, tuple))
                    and set(str(m) for m in h.evidence.get("methods", ())) == {"telecom_object_time_geo_field"}
                    for h in by_type["geo_loc"]
                )
                and any(
                    isinstance(h.evidence.get("reason_codes"), (list, tuple))
                    and any(
                        str(c) in {"regex_cn_phone_number", "regex_cn_id_card", "regex_vehicle_plate"}
                        for c in h.evidence.get("reason_codes", ())
                    )
                    for h in by_type["struct_id"]
                )
            ):
                # Direct unmasked phone/ID/plate in a telecom record belongs to struct_id over cell-code geo_loc.
                subsume("geo_loc", "subsumed_by_direct_personal_struct_id")
            if active("text_id") and all(h.reason_code == "detailed-address" for h in by_type["text_id"]):
                subsume("text_id", "subsumed_by_geo_loc_address")

        # 9. struct_id vs text_id: structured field vs free-text prose PII (when data_type is declared).
        if dt and active("struct_id") and active("text_id"):
            s_hits = by_type["struct_id"]
            t_hits = by_type["text_id"]
            has_strong_non_prose_struct = any(
                isinstance(h.evidence.get("reason_codes"), (list, tuple))
                and any(
                    str(c) in {
                        "regex_vehicle_plate",
                        "regex_mac_address",
                        "regex_traffic_checkpoint_id",
                        "regex_traffic_device_id",
                        "regex_traffic_card_id",
                        "regex_toll_gate_id",
                        "url_param_identifier",
                    }
                    for c in h.evidence.get("reason_codes", ())
                )
                for h in s_hits
            )
            if dt == "program_code" or has_strong_non_prose_struct:
                subsume("text_id", "subsumed_by_strong_struct_id")
            elif any(h.confidence >= 0.90 for h in t_hits) and not any(_struct_id_has_structured_personal_field(h) for h in s_hits):
                subsume("struct_id", "subsumed_by_high_conf_text_id")
            elif all(_struct_id_is_prose_regex_only(h) for h in s_hits):
                subsume("struct_id", "subsumed_by_prose_text_id")
            else:
                subsume("text_id", "subsumed_by_structured_field_id")

        kept: list[DetectionHit] = []
        subsumed: list[DetectionHit] = []
        warnings: list[str] = []
        for hit in hits:
            reason = dropped_types.get(hit.violation_type)
            if reason is not None:
                subsumed.append(hit)
                warnings.append(f"conflict_resolver: subsumed {hit.violation_type} ({reason})")
            else:
                kept.append(hit)

        # Safety guard: never drop every hit.
        if not kept:
            return ConflictResolutionResult(hits=tuple(hits), subsumed=(), warnings=())

        return ConflictResolutionResult(
            hits=tuple(kept),
            subsumed=tuple(subsumed),
            warnings=tuple(dict.fromkeys(warnings)),
        )


__all__ = ["ConflictResolutionResult", "ConflictResolver"]
