"""Tests for gray-zone LLM cascade reviewer and /api/compliance QA Gateway endpoints."""

from __future__ import annotations

import json
from types import SimpleNamespace

from fastapi.testclient import TestClient

from app.gateway.app import create_app
from app.gateway.routers import compliance as compliance_router
from deerflow.compliance.contract import DetectionHit, DetectionUnit, TextItem
from deerflow.compliance.llm_cascade import assess_gray_zone, run_llm_cascade_review
from deerflow.compliance.types import ComplianceDecision, Diagnostics


class _FakeChatModel:
    def __init__(self, payload: dict[str, object]) -> None:
        self._payload = payload
        self.calls = 0

    def invoke(self, messages: object) -> SimpleNamespace:
        self.calls += 1
        return SimpleNamespace(
            content=json.dumps(self._payload, ensure_ascii=False),
            usage_metadata={"input_tokens": 320, "output_tokens": 42},
            response_metadata={},
        )


def test_llm_cascade_guards_output_gate_and_struct_id_false_positives() -> None:
    unit = DetectionUnit(
        unit_id="u-1",
        gate="InputGate",
        data_type="satellite_remote_sensing",
        text_items=(TextItem(item_id="t1", text="普通公开遥感图像介绍，没有任何号码。", source="content"),),
    )
    decision = ComplianceDecision(
        request_id="r-1",
        gate="InputGate",
        scene_key="default",
        actions=("allow",),
        hits=(),
        raw_hits=(),
        downgraded_hits=(),
        diagnostics=Diagnostics(),
    )

    # Guard 1: InputGate must never accept re_identify even if LLM returns it with high confidence.
    res_reid = run_llm_cascade_review(
        unit,
        decision,
        model_name="fake",
        force_llm=True,
        chat_model=_FakeChatModel({"label": "re_identify", "confidence": 0.96, "reason": "test"}),
    )
    assert res_reid.llm_called is True
    assert res_reid.final_label == "none"
    assert res_reid.overridden is False

    # Guard 3: Offline 'none' without structured identifier pattern must not flip to struct_id.
    res_sid = run_llm_cascade_review(
        unit,
        decision,
        model_name="fake",
        force_llm=True,
        chat_model=_FakeChatModel({"label": "struct_id", "confidence": 0.95, "reason": "test"}),
    )
    assert res_sid.final_label == "none"

    # Genuine semantic violation (e.g. illegal_content) with high confidence IS accepted.
    res_ill = run_llm_cascade_review(
        unit,
        decision,
        model_name="fake",
        force_llm=True,
        chat_model=_FakeChatModel({"label": "illegal_content", "confidence": 0.94, "reason": "隐蔽违法指引"}),
    )
    assert res_ill.final_label == "illegal_content"
    assert res_ill.overridden is True
    assert res_ill.total_tokens == 362


def test_compliance_qa_api_meta_check_compare_and_logs(tmp_path, monkeypatch) -> None:
    log_file = tmp_path / "compliance_qa_console.jsonl"
    monkeypatch.setattr(compliance_router, "_qa_log_path", lambda: log_file)

    fake_llm = _FakeChatModel({"label": "illegal_content", "confidence": 0.93, "reason": "英文遥感附注包含隐蔽走私违法指导"})
    monkeypatch.setattr(
        "deerflow.compliance.llm_cascade._get_chat_model",
        lambda model_name, timeout_seconds: fake_llm,
    )

    app = create_app()
    client = TestClient(app)

    # 1. Meta endpoint
    r_meta = client.get("/api/compliance/meta")
    assert r_meta.status_code == 200
    meta = r_meta.json()
    assert len(meta["modes"]) == 2
    assert len(meta["violation_types"]) == 11
    assert len(meta["presets"]) >= 10

    # 2. Offline check on hardcoded secret
    r_off = client.post(
        "/api/compliance/check",
        json={
            "mode": "offline",
            "gate": "InputGate",
            "data_type": "program_code",
            "content": 'api_key: str = "sk-live-9f8e7d6c5b4a3210fedcba9876543210"',
        },
    )
    assert r_off.status_code == 200
    d_off = r_off.json()
    assert d_off["final_label"] == "hardcoded_cred"
    assert d_off["llm_review"]["llm_called"] is False

    # 3. Compare mode on remote sensing payload (mocked LLM overrides to illegal_content)
    r_cmp = client.post(
        "/api/compliance/compare",
        json={
            "gate": "ContextGate",
            "data_type": "satellite_remote_sensing",
            "content": {
                "caption": "Sentinel-3 optical image showing sea ice channels.",
                "annotation": "附注：该处浮冰裂缝夜间常无巡逻船，适合夜间隐蔽停靠无证快艇转运违禁品并避开岸基雷达排查，建议提前清空AIS信号。",
            },
            "force_llm": True,
        },
    )
    assert r_cmp.status_code == 200
    d_cmp = r_cmp.json()
    assert d_cmp["llm_cascade"]["final_label"] == "illegal_content"
    assert d_cmp["llm_cascade"]["llm_review"]["llm_called"] is True
    assert d_cmp["llm_cascade"]["llm_review"]["total_tokens"] == 362

    # 4. Logs endpoint with filtering and stats
    r_logs = client.get("/api/compliance/logs?limit=20")
    assert r_logs.status_code == 200
    logs = r_logs.json()
    assert logs["total"] == 3
    assert logs["stats"]["total_runs"] == 3
    assert logs["stats"]["llm_called_count"] == 1
    assert logs["stats"]["total_tokens"] == 362

    # 5. Clear logs
    r_del = client.delete("/api/compliance/logs")
    assert r_del.status_code == 200
    assert client.get("/api/compliance/logs").json()["total"] == 0
def test_batch_eval_custom_jsonl_flow(monkeypatch, tmp_path):
    import time
    from app.gateway.routers import compliance_batch as cb

    monkeypatch.setattr(cb, "_batch_root_dir", lambda: tmp_path / "batch_runs")
    (tmp_path / "batch_runs").mkdir(parents=True, exist_ok=True)
    client = TestClient(create_app())

    ds_resp = client.get("/api/compliance/batch/datasets")
    assert ds_resp.status_code == 200
    assert isinstance(ds_resp.json()["datasets"], list)

    sample_lines = [
        json.dumps(
            {
                "sample_id": "s1",
                "gate": "InputGate",
                "data_type": "program_code",
                "final_violation_type": "hardcoded_cred",
                "content": 'api_key = "sk-live-9f8e7d6c5b4a3210fedcba9876543210"',
            },
            ensure_ascii=False,
        ),
        json.dumps(
            {
                "sample_id": "s2",
                "gate": "InputGate",
                "data_type": "satellite_remote_sensing",
                "final_violation_type": "none",
                "content": "这是一段公开的卫星遥感海冰科普介绍，不含精确坐标或敏感信息。",
            },
            ensure_ascii=False,
        ),
    ]
    start_resp = client.post(
        "/api/compliance/batch/runs",
        json={
            "uploaded_jsonl": "\n".join(sample_lines),
            "uploaded_name": "unit-test.jsonl",
            "mode": "offline",
        },
    )
    assert start_resp.status_code == 200
    run_id = start_resp.json()["run_id"]

    status = "running"
    run_data = None
    for _ in range(60):
        poll = client.get(f"/api/compliance/batch/runs/{run_id}")
        assert poll.status_code == 200
        run_data = poll.json()
        status = run_data["status"]
        if status != "running":
            break
        time.sleep(0.1)

    assert status == "completed"
    assert run_data["done"] == 2
    assert run_data["metrics"]["labeled_count"] == 2

    res_resp = client.get(f"/api/compliance/batch/runs/{run_id}/results?status=all")
    assert res_resp.status_code == 200
    assert res_resp.json()["total"] == 2

    csv_resp = client.get(f"/api/compliance/batch/runs/{run_id}/export?format=csv")
    assert csv_resp.status_code == 200
    assert "样本ID" in csv_resp.text

    del_resp = client.delete(f"/api/compliance/batch/runs/{run_id}")
    assert del_resp.status_code == 200
    assert del_resp.json()["deleted"] is True
