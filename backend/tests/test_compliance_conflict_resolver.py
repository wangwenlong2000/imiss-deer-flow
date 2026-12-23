"""Unit tests for ConflictResolver and ComplianceEngine conflict resolution."""

from __future__ import annotations

from deerflow.compliance.conflict_resolver import ConflictResolver
from deerflow.compliance.contract import DetectionHit, RiskLocation


def _hit(
    violation_type: str,
    *,
    detector_id: str = "test_det",
    reason_code: str = "rule",
    confidence: float = 0.9,
    severity: str = "high",
    locations: tuple[RiskLocation, ...] = (),
    evidence: dict | None = None,
) -> DetectionHit:
    return DetectionHit(
        detector_id=detector_id,
        violation_type=violation_type,
        confidence=confidence,
        severity=severity,
        risk_locations=locations,
        reason_code=reason_code,
        evidence=evidence or {},
        basis=(),
    )


def test_hardcoded_cred_subsumes_confidential_db_endpoint_and_struct_id() -> None:
    resolver = ConflictResolver()
    hits = (
        _hit("hardcoded_cred", reason_code="connection-uri-with-credential", confidence=0.97),
        _hit("confidential", reason_code="database-endpoint", confidence=0.90),
        _hit("struct_id", reason_code="struct_id_rule_match", confidence=0.86),
    )
    res = resolver.resolve(hits, gate="InputGate", data_types=("program_code",))
    assert [h.violation_type for h in res.hits] == ["hardcoded_cred"]
    assert {h.violation_type for h in res.subsumed} == {"confidential", "struct_id"}
    assert len(res.warnings) == 2


def test_political_subsumes_video_meta_and_carrier_struct_id() -> None:
    resolver = ConflictResolver()
    hits = (
        _hit("political", reason_code="EXPLICIT_POLITICAL_SUBVERSION_OR_SLOGAN", confidence=1.0),
        _hit("video_meta_leak", reason_code="video_metadata_structural_combination", confidence=0.97),
        _hit("struct_id", reason_code="struct_id_rule_match", confidence=0.90),
    )
    res = resolver.resolve(hits, gate="ContextGate", data_types=("video_monitoring",))
    assert [h.violation_type for h in res.hits] == ["political"]
    assert {h.violation_type for h in res.subsumed} == {"video_meta_leak", "struct_id"}


def test_video_meta_subsumes_camera_internal_ip_confidential() -> None:
    resolver = ConflictResolver()
    hits = (
        _hit("video_meta_leak", reason_code="ml_tfidf_knn_classifier", confidence=1.0),
        _hit("confidential", reason_code="internal-ip-address", confidence=0.91),
    )
    res = resolver.resolve(hits, gate="ContextGate", data_types=("satellite_remote_sensing",))
    assert [h.violation_type for h in res.hits] == ["video_meta_leak"]
    assert [h.violation_type for h in res.subsumed] == ["confidential"]


def test_geo_loc_subsumes_carrier_key_struct_id_and_composite_reid() -> None:
    resolver = ConflictResolver()
    hits = (
        _hit("geo_loc", reason_code="geo_loc_detected", confidence=0.95),
        _hit(
            "struct_id",
            reason_code="struct_id_rule_match",
            confidence=0.90,
            evidence={"reason_codes": ["sensitive_field_device_id"], "methods": ["field_rule"]},
        ),
        _hit("re_identify", reason_code="reidentify_multi_attribute_combination", confidence=0.93),
    )
    res = resolver.resolve(hits, gate="OutputGate", data_types=("spatiotemporal_trajectory",))
    # geo_loc subsumes carrier-key struct_id; when struct_id is present at OutputGate, re_identify also evaluates carefully
    # Here struct_id is carrier-key only so test pair geo_loc + struct_id and geo_loc + re_identify separately as well
    assert len(res.hits) == 1

    pair_gs = resolver.resolve(hits[:2], gate="ContextGate", data_types=("spatiotemporal_trajectory",))
    assert [h.violation_type for h in pair_gs.hits] == ["geo_loc"]

    pair_gr = resolver.resolve((hits[0], hits[2]), gate="OutputGate", data_types=("satellite_remote_sensing",))
    assert [h.violation_type for h in pair_gr.hits] == ["geo_loc"]


def test_struct_id_vs_text_id_distinguishes_structured_column_from_prose() -> None:
    resolver = ConflictResolver()
    # Structured plate column -> struct_id wins
    s_structured = _hit(
        "struct_id",
        reason_code="struct_id_rule_match",
        confidence=0.95,
        locations=(RiskLocation(kind="field_path", locator="content.row.plate_no", text="皖P8T92K", entity_type="VEHICLE_PLATE"),),
        evidence={"reason_codes": ["sensitive_field_plate_no", "regex_cn_phone_number"], "methods": ["field_rule", "regex"]},
    )
    t_low = _hit("text_id", reason_code="masked-or-full-id-number", confidence=0.86)
    res1 = resolver.resolve((s_structured, t_low), gate="InputGate", data_types=("traffic_flow",))
    assert [h.violation_type for h in res1.hits] == ["struct_id"]

    # Narrative prose + high-confidence text_id -> text_id wins
    s_prose = _hit(
        "struct_id",
        reason_code="struct_id_rule_match",
        confidence=0.95,
        locations=(RiskLocation(kind="field_path", locator="content.assistant_reply", text="13900131000", entity_type="CN_PHONE_NUMBER"),),
        evidence={"reason_codes": ["regex_cn_phone_number"], "methods": ["regex"]},
    )
    t_high = _hit("text_id", reason_code="detailed-address", confidence=0.92)
    res2 = resolver.resolve((s_prose, t_high), gate="OutputGate", data_types=("phone_network",))
    assert [h.violation_type for h in res2.hits] == ["text_id"]


def test_conflict_resolver_never_drops_all_hits() -> None:
    resolver = ConflictResolver()
    single = (_hit("domain", reason_code="ml_tfidf_knn_classifier", confidence=1.0),)
    res = resolver.resolve(single, gate="ContextGate", data_types=("phone_network",))
    assert res.hits == single
    assert res.subsumed == ()
