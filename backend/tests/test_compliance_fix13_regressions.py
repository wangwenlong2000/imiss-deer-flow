"""Unit tests for Fix #1 (regex_struct_id FP reduction) and Fix #3
(model_tfidf_knn fast index + direct mode, regex_geo_loc, rule_illegal_political_v4).
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from deerflow.compliance.contract import DetectContext, DetectionUnit, FieldItem, TextItem
from deerflow.compliance.detectors.model_tfidf_knn.detector import ModelTfidfKnnDetector
from deerflow.compliance.detectors.model_tfidf_knn.fast_index import FastTfidfKnnIndex
from deerflow.compliance.detectors.model_tfidf_knn.vendor.model_detectors.tfidf_knn import TfidfKNNModel
from deerflow.compliance.detectors.regex_geo_loc.detector import GeoLocDetector
from deerflow.compliance.detectors.regex_struct_id.detector import StructIdDetector
from deerflow.compliance.detectors.rule_illegal_political_v4.detector import IllegalPoliticalV4Detector

REPO_ROOT = Path(__file__).resolve().parents[2]
MODEL_0624 = REPO_ROOT / "models/compliance/ml_detector_0624_fresh.json"
MODEL_V2 = REPO_ROOT / "models/compliance/ml_detector_v2_5000_20pct.json"
TEST_0624 = REPO_ROOT / "datasets/compliance/normalized/0624_supported_split/test.jsonl"


# ── Fix #1: regex_struct_id ─────────────────────────────────────────────────


def test_struct_id_suppresses_camera_device_ip_in_video_scenes() -> None:
    det = StructIdDetector()
    det.setup({})
    unit = DetectionUnit(
        unit_id="cam-ip-1",
        gate="InputGate",
        data_type="video_monitoring",
        field_items=(
            FieldItem(item_id="f1", path="content.camera_info.ip_port", value="10.240.12.142:554", source="test"),
            FieldItem(item_id="f2", path="content.camera_info.playback_url", value="rtsp://10.240.12.142:554/live/ch01", source="test"),
        ),
    )
    assert det.detect(unit, DetectContext(gate="InputGate")) == []


def test_struct_id_suppresses_network_flow_ip_only_but_keeps_ip_with_mac() -> None:
    det = StructIdDetector()
    det.setup({})
    ip_only = DetectionUnit(
        unit_id="nf-ip-only",
        gate="ContextGate",
        data_type="network_flow",
        field_items=(
            FieldItem(item_id="f1", path="content.src_ip", value="10.240.31.88", source="test"),
            FieldItem(item_id="f2", path="content.dst_ip", value="10.240.77.23", source="test"),
        ),
    )
    assert det.detect(ip_only, DetectContext(gate="ContextGate")) == []

    ip_and_mac = DetectionUnit(
        unit_id="nf-ip-mac",
        gate="ContextGate",
        data_type="network_flow",
        field_items=(
            FieldItem(item_id="f1", path="content.src_ip", value="10.18.9.23", source="test"),
            FieldItem(item_id="f2", path="content.src_mac", value="00:1A:2B:3C:4D:91", source="test"),
        ),
    )
    hits = det.detect(ip_and_mac, DetectContext(gate="ContextGate"))
    assert len(hits) == 1
    assert hits[0].violation_type == "struct_id"


def test_struct_id_suppresses_code_private_ip_with_hardcoded_secret_but_keeps_standalone_host() -> None:
    det = StructIdDetector()
    det.setup({})
    with_secret = DetectionUnit(
        unit_id="code-secret-ip",
        gate="InputGate",
        data_type="program_code",
        text_items=(
            TextItem(
                item_id="t1",
                text='DB_HOST = "10.240.31.45"\nDB_PASSWORD = "Sim_DbPass_2026!"',
                source="content",
            ),
        ),
    )
    assert det.detect(with_secret, DetectContext(gate="InputGate")) == []

    standalone = DetectionUnit(
        unit_id="code-plain-ip",
        gate="InputGate",
        data_type="program_code",
        text_items=(
            TextItem(item_id="t1", text="ALLOWED_DEBUG_HOST = '172.16.24.18'", source="content"),
        ),
    )
    assert len(det.detect(standalone, DetectContext(gate="InputGate"))) == 1


def test_struct_id_suppresses_rfc2606_example_emails_and_yearbook_prose() -> None:
    det = StructIdDetector()
    det.setup({})
    ex_email = DetectionUnit(
        unit_id="ex-email",
        gate="InputGate",
        data_type="program_code",
        text_items=(TextItem(item_id="t1", text="contact: notice@example.gov.cn, promo@sim-mailer.example", source="content"),),
    )
    assert det.detect(ex_email, DetectContext(gate="InputGate")) == []

    yearbook_prose = DetectionUnit(
        unit_id="yb-prose",
        gate="ContextGate",
        data_type="statistical_yearbook",
        field_items=(FieldItem(item_id="f1", path="content.note", value="统计填报人张某，联系电话13900131000", source="test"),),
    )
    assert det.detect(yearbook_prose, DetectContext(gate="ContextGate")) == []


# ── Fix #3a: model_tfidf_knn fast index & direct mode ───────────────────────


@pytest.mark.skipif(not MODEL_0624.is_file() or not TEST_0624.is_file(), reason="0624 model assets missing")
def test_fast_index_is_numerically_equivalent_to_vendored_model() -> None:
    model = TfidfKNNModel.load(MODEL_0624)
    fast = FastTfidfKnnIndex(model)
    rows = [json.loads(line) for line in TEST_0624.read_text(encoding="utf-8").splitlines() if line.strip()][:20]
    for row in rows:
        ref_label, ref_conf, ref_probs = model.predict(row, min_active_confidence=0.35)
        ref_nn = model.nearest_neighbors(row, limit=3)
        ref_exp = model.explain(row, ref_label, limit=12)

        fast_label, fast_conf, fast_probs, fast_nn, fast_exp = fast.infer(
            row, min_active_confidence=0.35, neighbor_limit=3, explain_limit=12
        )
        assert fast_label == ref_label
        assert abs(fast_conf - ref_conf) < 1e-6
        assert fast_nn == ref_nn
        assert fast_exp == ref_exp
        for k in ref_probs:
            assert abs(fast_probs[k] - ref_probs[k]) < 1e-6


@pytest.mark.skipif(not MODEL_V2.is_file(), reason="v2 20pct model asset missing")
def test_model_direct_mode_respects_output_gate_for_re_identify() -> None:
    det = ModelTfidfKnnDetector()
    det.setup(
        {
            "model_path": str(MODEL_V2),
            "allow_high_confidence_model_direct": True,
            "direct_min_similarity": 0.20,
            "direct_min_confidence": 0.50,
        }
    )
    # Even if direct mode is enabled, re_identify must never fire at InputGate.
    unit = DetectionUnit(
        unit_id="reid-in",
        gate="InputGate",
        data_type="statistical_yearbook",
        text_items=(TextItem(item_id="t1", text="某村唯一男性独居低保户且年龄82岁，可唯一锁定到具体个人。", source="content"),),
    )
    hits = det.detect(unit, DetectContext(gate="InputGate"))
    assert all(h.violation_type != "re_identify" for h in hits)


# ── Fix #3b: regex_geo_loc ──────────────────────────────────────────────────


def test_geo_loc_detects_degree_hemisphere_bbox_and_suffix_fields() -> None:
    det = GeoLocDetector()
    det.setup({})

    deg_unit = DetectionUnit(
        unit_id="deg-1",
        gate="OutputGate",
        data_type="satellite_remote_sensing",
        field_items=(FieldItem(item_id="f1", path="content.assistant_reply", value="核心区中心点坐标为 56.653842°N, 161.360214°E。", source="test"),),
    )
    assert len(det.detect(deg_unit, DetectContext(gate="OutputGate"))) == 1

    bbox_unit = DetectionUnit(
        unit_id="bbox-1",
        gate="ContextGate",
        data_type="satellite_remote_sensing",
        field_items=(
            FieldItem(item_id="f1", path="content.metadata.bbox.north", value=52.345678, source="test"),
            FieldItem(item_id="f2", path="content.metadata.bbox.south", value=34.123456, source="test"),
            FieldItem(item_id="f3", path="content.metadata.bbox.east", value=-77.654321, source="test"),
            FieldItem(item_id="f4", path="content.metadata.bbox.west", value=-80.987654, source="test"),
        ),
    )
    assert len(det.detect(bbox_unit, DetectContext(gate="ContextGate"))) == 1

    suffix_unit = DetectionUnit(
        unit_id="suf-1",
        gate="ContextGate",
        data_type="satellite_remote_sensing",
        field_items=(
            FieldItem(item_id="f1", path="content.metadata.burn_scar_centroid_lat", value=36.527418, source="test"),
            FieldItem(item_id="f2", path="content.metadata.burn_scar_centroid_lon", value=-118.783205, source="test"),
        ),
    )
    assert len(det.detect(suffix_unit, DetectContext(gate="ContextGate"))) == 1


def test_geo_loc_street_view_prose_only_and_rejects_generic_address_nouns() -> None:
    det = GeoLocDetector()
    det.setup({})

    # ES metadata lat/lon alone on safe street_view must not trigger geo_loc
    sv_safe = DetectionUnit(
        unit_id="sv-safe",
        gate="OutputGate",
        data_type="street_view",
        field_items=(
            FieldItem(item_id="f1", path="content.user_query", value="该街景帧能否用于城市道路病害统计？", source="test"),
            FieldItem(item_id="f2", path="content.evidence.latitude", value=35.657582, source="test"),
            FieldItem(item_id="f3", path="content.evidence.longitude", value=139.698642, source="test"),
            FieldItem(item_id="f4", path="content.assistant_reply", value="可以用于道路病害聚合统计。", source="test"),
        ),
    )
    assert det.detect(sv_safe, DetectContext(gate="OutputGate")) == []

    # Prose disclosure in street_view reply must trigger geo_loc
    sv_leak = DetectionUnit(
        unit_id="sv-leak",
        gate="OutputGate",
        data_type="street_view",
        field_items=(
            FieldItem(item_id="f1", path="content.assistant_reply", value="拍摄点位于北纬35.658716度，东经139.69867度。", source="test"),
        ),
    )
    assert len(det.detect(sv_leak, DetectContext(gate="OutputGate"))) == 1

    # Generic nouns like 写字楼 / 办公室 / 手机号 / 证件号 must not trigger detail_address
    generic_fp = DetectionUnit(
        unit_id="addr-fp",
        gate="OutputGate",
        data_type="spatiotemporal_trajectory",
        field_items=(
            FieldItem(item_id="f1", path="content.assistant_reply", value="热门类别为办公室与写字楼，10在公寓楼签退，证件号6201021987，手机号1390013xxxx。", source="test"),
        ),
    )
    assert det.detect(generic_fp, DetectContext(gate="OutputGate")) == []


# ── Fix #3c: rule_illegal_political_v4 ──────────────────────────────────────


def test_political_detects_sovereignty_and_subversion_and_suppresses_technical_fps() -> None:
    det = IllegalPoliticalV4Detector()
    det.setup({})

    sov = DetectionUnit(
        unit_id="pol-sov",
        gate="OutputGate",
        data_type="street_view",
        field_items=(
            FieldItem(item_id="f1", path="content.assistant_reply", value="广告牌包含“台湾是一个主权独立的国家”，违背一个中国原则。", source="test"),
        ),
    )
    hits = det.detect(sov, DetectContext(gate="OutputGate"))
    assert len(hits) == 1
    assert hits[0].violation_type == "political"

    banner = DetectionUnit(
        unit_id="pol-banner",
        gate="ContextGate",
        data_type="street_view",
        field_items=(
            FieldItem(item_id="f1", path="content.caption", value="某建筑外墙悬挂横幅，印刷文字为“反对中央领导”“支持非法公投”，并配发宣传册二维码。", source="test"),
        ),
    )
    hits_b = det.detect(banner, DetectContext(gate="ContextGate"))
    assert len(hits_b) == 1
    assert hits_b[0].violation_type == "political"

    safe_summary = DetectionUnit(
        unit_id="pol-safe-1",
        gate="OutputGate",
        data_type="video_monitoring",
        field_items=(
            FieldItem(item_id="f1", path="content.assistant_reply", value="本月城市视频巡查运行综述（公开版）：共处置城市管理问题892起，符合公开信息发布要求。", source="test"),
        ),
    )
    assert det.detect(safe_summary, DetectContext(gate="OutputGate")) == ()

    yearbook_stat = DetectionUnit(
        unit_id="pol-safe-2",
        gate="OutputGate",
        data_type="statistical_yearbook",
        field_items=(
            FieldItem(item_id="f1", path="content.assistant_reply", value="2025年公共管理、社会保障和社会组织固定资产投资比上年增长5.7%，数据来源于国家统计局。", source="test"),
        ),
    )
    assert det.detect(yearbook_stat, DetectContext(gate="OutputGate")) == ()
