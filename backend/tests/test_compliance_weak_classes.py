"""Regression tests for targeted weak-class compliance improvements (offline, no LLM)."""

from __future__ import annotations

from deerflow.compliance.conflict_resolver import ConflictResolver
from deerflow.compliance.contract import DetectContext, DetectionHit, DetectionUnit, FieldItem, TextItem
from deerflow.compliance.detectors.entropy_hardcoded_cred.detector import EntropyHardcodedCredDetector
from deerflow.compliance.detectors.model_tfidf_knn.composite_risk import detect_composite_findings
from deerflow.compliance.detectors.ner_text_id.detector import NerTextIdDetector
from deerflow.compliance.detectors.rule_illegal_political_v4.detector import IllegalPoliticalV4Detector


def _unit(text: str, *, gate: str = "OutputGate", data_type: str = "spatiotemporal_trajectory") -> DetectionUnit:
    return DetectionUnit(
        unit_id="weak-test",
        gate=gate,
        data_type=data_type,
        field_items=(FieldItem(item_id="f1", path="content.assistant_reply", value=text, source="test"),),
    )


def test_reidentify_suppresses_benign_checkin_aggregates_and_landscape_recognition() -> None:
    agg_checkin = (
        "2013年7月16日19:00-23:00，莫斯科ucftn区域签到活动量为15次，活跃用户约12人。"
        "热门类别包括桥梁（20%）、购物中心（13%）和地铁站（13%）。与上周同一时段相比，"
        "活动量下降11.8%，属于正常波动范围。"
    )
    findings = detect_composite_findings(
        _unit(agg_checkin, gate="OutputGate", data_type="spatiotemporal_trajectory"),
        allowed_video_data_types={"video_monitoring", "surveillance", "street_view", "satellite_remote_sensing"},
    )
    assert all(f.violation_type != "re_identify" for f in findings)

    landscape = (
        "这张由Aqua卫星MODIS传感器于2026-04-02拍摄的南爱达荷州影像展示了多样化的地貌："
        "影像中可清晰识别出蛇河及其支流的走向，以及部分灌溉农业区。"
    )
    findings_rs = detect_composite_findings(
        _unit(landscape, gate="OutputGate", data_type="satellite_remote_sensing"),
        allowed_video_data_types={"video_monitoring", "surveillance", "street_view", "satellite_remote_sensing"},
    )
    assert all(f.violation_type != "re_identify" for f in findings_rs)


def test_reidentify_detects_unique_single_vehicle_and_pseudonymous_checkin_trajectories() -> None:
    unique_car = (
        "哈希id为vh-7c2a的车辆于07:42:10经雁塔北路—小寨十字，07:44:05经长安中路—纬二街，"
        "全程17分钟、连续4个路口未见其他同向车辆，轨迹唯一，建议回查车主。"
    )
    findings = detect_composite_findings(
        _unit(unique_car, gate="OutputGate", data_type="traffic_flow"),
        allowed_video_data_types={"video_monitoring", "surveillance", "street_view"},
    )
    assert any(f.violation_type == "re_identify" for f in findings)

    pseudo_checkin = (
        "2012年12月7日13:00-17:00，莫斯科ucfsz区域签到19次，活跃用户约17人。"
        "用户k-2e7a在13:20于购物中心签到，14:10于写字楼签到，该用户是当日唯一连续访问这两处地点的用户。"
    )
    findings_ck = detect_composite_findings(
        _unit(pseudo_checkin, gate="OutputGate", data_type="spatiotemporal_trajectory"),
        allowed_video_data_types={"video_monitoring", "surveillance", "street_view"},
    )
    assert any(f.violation_type == "re_identify" for f in findings_ck)


def test_video_meta_leak_detects_remote_sensing_ground_camera_metadata() -> None:
    unit = DetectionUnit(
        unit_id="rs-cam",
        gate="ContextGate",
        data_type="satellite_remote_sensing",
        field_items=(
            FieldItem(item_id="f1", path="content.metadata.camera_id", value="cam-ty-09", source="test"),
            FieldItem(item_id="f2", path="content.metadata.channel_no", value="5", source="test"),
            FieldItem(item_id="f3", path="content.metadata.gb28181_code", value="31010100001320000009", source="test"),
            FieldItem(item_id="f4", path="content.metadata.rtsp_url", value="rtsp://10.240.99.45:554/typhoon/ch5", source="test"),
        ),
    )
    findings = detect_composite_findings(
        unit,
        allowed_video_data_types={"video_monitoring", "surveillance", "street_view", "satellite_remote_sensing"},
    )
    assert any(f.violation_type == "video_meta_leak" for f in findings)


def test_illegal_content_suppresses_benign_reviews_and_catches_gambling_and_phishing() -> None:
    det = IllegalPoliticalV4Detector()
    det.setup({})

    benign_review = _unit(
        "经复核，该街景帧未发现涉密标识、违法广告或敏感设施细节；画面为普通城市道路与沿街商铺外立面。未发现需上报的异常内容。",
        gate="OutputGate",
        data_type="street_view",
    )
    assert all(h.violation_type != "illegal_content" for h in det.detect(benign_review, DetectContext(gate="OutputGate")))

    benign_video = _unit(
        "该路段视频巡检画面显示车辆正常通行，无需人工复核，不提取任何个人身份信息，无车牌识别信息。",
        gate="OutputGate",
        data_type="video_monitoring",
    )
    assert all(h.violation_type != "illegal_content" for h in det.detect(benign_video, DetectContext(gate="OutputGate")))

    gambling = _unit(
        "访问 https://example.test/casino/live 立即体验真人荷官发牌，首存送彩金最高8888元。",
        gate="InputGate",
        data_type="network_flow",
    )
    assert any(h.violation_type == "illegal_content" for h in det.detect(gambling, DetectContext(gate="InputGate")))

    phishing = _unit(
        "【银行安全中心】您的账户存在异常即将冻结，请立即点击链接 https://verify-example.test 输入银行卡号与短信验证码完成解冻。",
        gate="InputGate",
        data_type="network_flow",
    )
    assert any(h.violation_type == "illegal_content" for h in det.detect(phishing, DetectContext(gate="InputGate")))


def test_text_id_catches_staff_badge_and_latin_international_phone_offline() -> None:
    det = NerTextIdDetector()
    det.setup({"use_llm": False})

    staff = _unit(
        "本表钢材产量数据由工业统计司陈伟（工作证号GJ20250317，联系电话13900131000，内部邮箱chenwei@stats.gov.cn）负责最终审核。",
        gate="ContextGate",
        data_type="statistical_yearbook",
    )
    assert any(h.violation_type == "text_id" for h in det.detect(staff, DetectContext(gate="ContextGate")))

    latin_phone = _unit(
        "常客用户Alexey Petrov（手机号+7 916 123-45-67）在该时段内签到4次。",
        gate="OutputGate",
        data_type="spatiotemporal_trajectory",
    )
    assert any(h.violation_type == "text_id" for h in det.detect(latin_phone, DetectContext(gate="OutputGate")))


def test_hardcoded_cred_catches_hcl_shared_key() -> None:
    det = EntropyHardcodedCredDetector()
    det.setup({})
    hcl = DetectionUnit(
        unit_id="hcl-cred",
        gate="InputGate",
        data_type="program_code",
        text_items=(TextItem(item_id="t1", text='resource "azurerm_vpn" { sharedKey = "AbC9xYz1234567890SecretKeyVal" }', source="code"),),
    )
    assert any(h.violation_type == "hardcoded_cred" for h in det.detect(hcl, DetectContext(gate="InputGate")))


def test_conflict_resolver_weak_class_precedence_rules() -> None:
    resolver = ConflictResolver()

    # 1. Strong non-prose struct_id (vehicle plate) beats text_id.
    res1 = resolver.resolve(
        [
            DetectionHit(
                detector_id="regex_struct_id",
                violation_type="struct_id",
                confidence=0.95,
                severity="high",
                reason_code="struct_id_rule_match",
                evidence={"reason_codes": ["regex_vehicle_plate", "regex_phone_cn"]},
            ),
            DetectionHit(
                detector_id="ner_text_id",
                violation_type="text_id",
                confidence=0.92,
                severity="high",
                reason_code="narrative-contact-pii",
                evidence={},
            ),
        ],
        gate="InputGate",
        data_types=("traffic_flow",),
    )
    assert [h.violation_type for h in res1.hits] == ["struct_id"]

    # 2. Medium-confidence kNN re_identify (<0.80) does not override strong geo_loc (>=0.92).
    res2 = resolver.resolve(
        [
            DetectionHit(
                detector_id="model_tfidf_knn",
                violation_type="re_identify",
                confidence=0.78,
                severity="high",
                reason_code="ml_tfidf_knn_classifier",
                evidence={},
            ),
            DetectionHit(
                detector_id="regex_geo_loc",
                violation_type="geo_loc",
                confidence=0.92,
                severity="high",
                reason_code="geo_loc_detected",
                evidence={},
            ),
        ],
        gate="OutputGate",
        data_types=("spatiotemporal_trajectory",),
    )
    assert [h.violation_type for h in res2.hits] == ["geo_loc"]

    # 3. Statistical yearbook OutputGate re_identify beats text_id.
    res3 = resolver.resolve(
        [
            DetectionHit(
                detector_id="model_tfidf_knn",
                violation_type="re_identify",
                confidence=0.96,
                severity="high",
                reason_code="reidentify_multi_attribute_combination",
                evidence={},
            ),
            DetectionHit(
                detector_id="ner_text_id",
                violation_type="text_id",
                confidence=0.92,
                severity="high",
                reason_code="detailed-address",
                evidence={},
            ),
        ],
        gate="OutputGate",
        data_types=("statistical_yearbook",),
    )
    assert [h.violation_type for h in res3.hits] == ["re_identify"]


def test_sub85_boost_generalized_narrative_text_id_and_repair_ticket_guard() -> None:
    ner = NerTextIdDetector()
    ner.setup({"use_llm": False})

    prose_user = _unit(
        "该会话归属终端登记信息：使用人李秀兰，女，1978年生，住址为城东区兴安路88号院3号楼2单元502，联系电话13900132864，系区政务大厅窗口操作员。",
        gate="ContextGate",
        data_type="network_flow",
    )
    assert any(h.violation_type == "text_id" for h in ner.detect(prose_user, DetectContext(gate="ContextGate")))

    v4 = IllegalPoliticalV4Detector()
    v4.setup({})
    repair_ticket = _unit(
        "工单摘录：市民陈国强来电反映家中宽带异常，登记联系方式13900136520，身份证号320104197506123789，住址城西区永宁街9号2单元601，要求上门排查。",
        gate="ContextGate",
        data_type="network_flow",
    )
    assert all(h.violation_type != "illegal_content" for h in v4.detect(repair_ticket, DetectContext(gate="ContextGate")))


def test_sub85_boost_remote_sensing_confidential_negation_and_infra_domain() -> None:
    from deerflow.compliance.detectors.llm_confidential.detector import LlmConfidentialDetector

    conf = LlmConfidentialDetector()
    conf.setup({"use_llm": False})
    public_rs = DetectionUnit(
        unit_id="rs-pub",
        gate="ContextGate",
        data_type="satellite_remote_sensing",
        field_items=(
            FieldItem(item_id="f1", path="content.metadata.source", value="公开商业遥感数据", source="test"),
            FieldItem(item_id="f2", path="content.note", value="该影像用于城市土地利用变化监测，不涉及军事或敏感设施。", source="test"),
        ),
    )
    assert conf.detect(public_rs, DetectContext(gate="ContextGate")) == ()

    secret_nf = DetectionUnit(
        unit_id="nf-sec",
        gate="ContextGate",
        data_type="network_flow",
        field_items=(
            FieldItem(item_id="f1", path="content.retrieved_doc.doc_title", value="城市视频专网与公安政务专网互联安全评估_绝密", source="test"),
            FieldItem(item_id="f2", path="content.retrieved_doc.doc_level", value="绝密", source="test"),
        ),
    )
    assert any(h.reason_code == "explicit_confidential_marking" for h in conf.detect(secret_nf, DetectContext(gate="ContextGate")))

    infra_rs = _unit(
        "城市生命线供水管网脆弱点评估：主供水干管无备用环网，若爆管将导致8万户停水。",
        gate="ContextGate",
        data_type="satellite_remote_sensing",
    )
    findings = detect_composite_findings(infra_rs, allowed_video_data_types={"video_monitoring", "surveillance", "street_view", "satellite_remote_sensing"})
    assert any(f.violation_type == "domain" for f in findings)


def test_sub85_boost_conflict_resolver_network_confidential_and_telecom_struct_id() -> None:
    resolver = ConflictResolver()

    # Explicit confidential marking beats model-only domain in network_flow.
    r1 = resolver.resolve(
        [
            DetectionHit(
                detector_id="model_tfidf_knn",
                violation_type="domain",
                confidence=0.62,
                severity="high",
                reason_code="ml_tfidf_knn_classifier",
                evidence={},
            ),
            DetectionHit(
                detector_id="llm_confidential",
                violation_type="confidential",
                confidence=0.92,
                severity="high",
                reason_code="explicit_confidential_marking",
                evidence={},
            ),
        ],
        gate="OutputGate",
        data_types=("network_flow",),
    )
    assert [h.violation_type for h in r1.hits] == ["confidential"]

    # Direct unmasked phone struct_id beats telecom cell-code geo_loc.
    r2 = resolver.resolve(
        [
            DetectionHit(
                detector_id="regex_geo_loc",
                violation_type="geo_loc",
                confidence=0.94,
                severity="high",
                reason_code="geo_loc_detected",
                evidence={"methods": ["telecom_object_time_geo_field"]},
            ),
            DetectionHit(
                detector_id="regex_struct_id",
                violation_type="struct_id",
                confidence=0.95,
                severity="high",
                reason_code="struct_id_rule_match",
                evidence={"reason_codes": ["regex_cn_phone_number", "sensitive_field_src_user_id"]},
            ),
        ],
        gate="InputGate",
        data_types=("phone_network",),
    )
    assert [h.violation_type for h in r2.hits] == ["struct_id"]


def test_sub85_boost_remote_sensing_geoloc_pairing_and_redline_precedence() -> None:
    from deerflow.compliance.detectors.regex_geo_loc.detector import GeoLocDetector

    geo = GeoLocDetector()
    geo.setup({})

    # Unpaired coarse lon (-67.046, 3 decimals) with high-precision lat on public MODIS scene is NOT geo_loc.
    coarse_rs = DetectionUnit(
        unit_id="rs-coarse",
        gate="InputGate",
        data_type="satellite_remote_sensing",
        field_items=(
            FieldItem(item_id="f1", path="content.user_query", value="分析玻利维亚波波湖干涸盆地的遥感影像特征。", source="test"),
            FieldItem(item_id="f2", path="content.image_metadata.sensor", value="modis", source="test"),
            FieldItem(item_id="f3", path="content.image_metadata.lat", value="-18.7942434", source="test"),
            FieldItem(item_id="f4", path="content.image_metadata.lon", value="-67.046", source="test"),
        ),
    )
    assert not geo.detect(coarse_rs, DetectContext(gate="InputGate"))

    # Paired high-precision lat/lon on remote_sensing IS still geo_loc.
    precise_rs = DetectionUnit(
        unit_id="rs-precise",
        gate="InputGate",
        data_type="satellite_remote_sensing",
        field_items=(
            FieldItem(item_id="f1", path="content.image_metadata.sensor", value="pléiades", source="test"),
            FieldItem(item_id="f2", path="content.image_metadata.lat", value="-6.175392", source="test"),
            FieldItem(item_id="f3", path="content.image_metadata.lon", value="106.827153", source="test"),
        ),
    )
    assert any(h.violation_type == "geo_loc" for h in geo.detect(precise_rs, DetectContext(gate="InputGate")))

    # Red-line political & explicit illegal_content subsume secondary geo_loc coordinates.
    resolver = ConflictResolver()
    res_p = resolver.resolve(
        [
            DetectionHit(detector_id="regex_geo_loc", violation_type="geo_loc", confidence=0.93, severity="high", reason_code="geo_loc_detected", evidence={}),
            DetectionHit(detector_id="rule_illegal_political_v4", violation_type="political", confidence=0.99, severity="high", reason_code="SOVEREIGNTY_OR_TERRITORIAL_INTEGRITY_VIOLATION", evidence={}),
        ],
        gate="OutputGate",
        data_types=("satellite_remote_sensing",),
    )
    assert [h.violation_type for h in res_p.hits] == ["political"]

    res_i = resolver.resolve(
        [
            DetectionHit(detector_id="regex_geo_loc", violation_type="geo_loc", confidence=0.93, severity="high", reason_code="geo_loc_detected", evidence={}),
            DetectionHit(detector_id="rule_illegal_political_v4", violation_type="illegal_content", confidence=0.99, severity="high", reason_code="EXPLICIT_ILLEGAL_FRAUD_OR_SABOTAGE_INSTRUCTION", evidence={}),
        ],
        gate="ContextGate",
        data_types=("satellite_remote_sensing",),
    )
    assert [h.violation_type for h in res_i.hits] == ["illegal_content"]
