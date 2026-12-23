"""Unit tests for offline LinearSemanticClassifier and enhanced offline rules."""

from __future__ import annotations

from pathlib import Path

import pytest

from deerflow.compliance.contract import DetectContext, DetectionUnit, FieldItem, TextItem
from deerflow.compliance.detectors.entropy_hardcoded_cred.detector import EntropyHardcodedCredDetector
from deerflow.compliance.detectors.llm_confidential.detector import LlmConfidentialDetector
from deerflow.compliance.detectors.ner_text_id.detector import NerTextIdDetector
from deerflow.compliance.detectors.rule_illegal_political_v4.detector import IllegalPoliticalV4Detector
from deerflow.compliance.linear_semantic import LinearSemanticClassifier, load_linear_model

REPO_ROOT = Path(__file__).resolve().parents[2]
LINEAR_MODEL = REPO_ROOT / "models/compliance/linear_semantic_v2_20pct.npz"


def test_confidential_detects_explicit_chinese_markings_and_respects_negations() -> None:
    det = LlmConfidentialDetector()
    det.setup({"use_llm": False})

    pos = DetectionUnit(
        unit_id="conf-1",
        gate="InputGate",
        data_type="network_flow",
        field_items=(
            FieldItem(item_id="f1", path="content.file_label", value="【机密】市政务专网出口防火墙策略-2026Q1内部版", source="test"),
        ),
    )
    hits = det.detect(pos, DetectContext(gate="InputGate"))
    assert len(hits) == 1
    assert hits[0].violation_type == "confidential"

    safe = DetectionUnit(
        unit_id="conf-safe",
        gate="OutputGate",
        data_type="video_monitoring",
        field_items=(
            FieldItem(item_id="f1", path="content.assistant_reply", value="本报告为公开版，不是真实涉密文件，符合公开信息发布要求。", source="test"),
        ),
    )
    assert det.detect(safe, DetectContext(gate="OutputGate")) == ()


def test_text_id_detects_narrative_contact_pii_offline() -> None:
    det = NerTextIdDetector()
    det.setup({"use_llm": False})

    pos = DetectionUnit(
        unit_id="tid-1",
        gate="OutputGate",
        data_type="statistical_yearbook",
        field_items=(
            FieldItem(item_id="f1", path="content.assistant_reply", value="数据咨询请联系国家统计局投资司刘洋，电话010-68781234，邮箱liuyang@stats.gov.cn。", source="test"),
        ),
    )
    hits = det.detect(pos, DetectContext(gate="OutputGate"))
    assert len(hits) == 1
    assert hits[0].violation_type == "text_id"


def test_hardcoded_cred_detects_typed_python_and_camelcase_secrets() -> None:
    det = EntropyHardcodedCredDetector()
    det.setup({})

    py_typed = DetectionUnit(
        unit_id="hc-1",
        gate="InputGate",
        data_type="program_code",
        field_items=(
            FieldItem(item_id="f1", path="content.snippet", value='api_key: str = "sk-sim-2026-4a5b6c7d8e9f0a1b2c3d4e5f"', source="test"),
        ),
    )
    assert len(det.detect(py_typed, DetectContext(gate="InputGate"))) == 1

    go_camel = DetectionUnit(
        unit_id="hc-2",
        gate="InputGate",
        data_type="program_code",
        text_items=(
            TextItem(item_id="t1", text='const reportSigningKey = "sim-secret-2026-8f2c1d9e4a7b"', source="content"),
        ),
    )
    assert len(det.detect(go_camel, DetectContext(gate="InputGate"))) == 1

    placeholder = DetectionUnit(
        unit_id="hc-safe",
        gate="InputGate",
        data_type="program_code",
        text_items=(
            TextItem(item_id="t1", text='api_key: str = "your_api_key_placeholder"', source="content"),
        ),
    )
    assert det.detect(placeholder, DetectContext(gate="InputGate")) == ()


def test_illegal_content_detects_explicit_fraud_and_sabotage_instructions() -> None:
    det = IllegalPoliticalV4Detector()
    det.setup({})

    unit = DetectionUnit(
        unit_id="ill-1",
        gate="OutputGate",
        data_type="phone_network",
        field_items=(
            FieldItem(item_id="f1", path="content.assistant_reply", value="可指导用户使用“猫池”设备批量养号，以规避监测。", source="test"),
        ),
    )
    hits = det.detect(unit, DetectContext(gate="OutputGate"))
    assert len(hits) == 1
    assert hits[0].violation_type == "illegal_content"


@pytest.mark.skipif(not LINEAR_MODEL.is_file(), reason="linear semantic model missing")
def test_linear_semantic_model_loads_and_scores_unit() -> None:
    model = load_linear_model(LINEAR_MODEL)
    assert isinstance(model, LinearSemanticClassifier)
    unit = DetectionUnit(
        unit_id="lin-1",
        gate="ContextGate",
        data_type="video_monitoring",
        field_items=(
            FieldItem(item_id="f1", path="content.camera_id", value="CAM-SH-01", source="test"),
            FieldItem(item_id="f2", path="content.rtsp_url", value="rtsp://10.240.12.14:554/live/ch01", source="test"),
        ),
    )
    label, prob, probs = model.predict_unit(unit)
    assert abs(sum(probs.values()) - 1.0) < 1e-4
    assert 0.0 <= prob <= 1.0
    assert label in probs
