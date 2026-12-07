"""Regressions for identical reads, changing polling results and delivery loops."""

import asyncio
import importlib
import json
from types import SimpleNamespace
from typing import TypedDict

import pytest
from langchain.agents import create_agent
from langchain.agents.middleware import AgentMiddleware
from langchain.tools import tool
from langchain_core.language_models.fake_chat_models import FakeMessagesListChatModel
from langchain_core.messages import AIMessage, HumanMessage, SystemMessage

from deerflow.agents.middlewares.computation_guard_middleware import ComputationGuardMiddleware
from deerflow.agents.middlewares.loop_detection_middleware import LoopDetectionMiddleware, _hash_tool_calls
from deerflow.agents.thread_state import ThreadState
from deerflow.tools.builtins.present_file_tool import present_file_tool


class Context(TypedDict):
    thread_id: str


class Model(FakeMessagesListChatModel):
    def bind_tools(self, tools, **kwargs):
        return self


def call(name, args, number):
    return AIMessage(content="", tool_calls=[{"name": name, "args": args, "id": f"call{number}"}])


@pytest.mark.parametrize("count,start,end,expected,absent", [
    (4, None, None, "complete file; all 4 lines returned; EOF", "partial preview"),
    (24, None, None, "partial preview; 24 total lines; next range starts at line 21", "row21"),
    (24, 21, 40, "EOF reached; 24 total lines; earlier lines are not included", "complete file"),
    (4, 8, 10, "no lines at or after line 8; EOF", "complete file"),
])
def test_data_read_reports_actual_completion(monkeypatch, count, start, end, expected, absent):
    tools = importlib.import_module("deerflow.sandbox.tools")
    content = "\n".join(f"row{i}" for i in range(1, count + 1))
    monkeypatch.setattr(tools, "ensure_sandbox_initialized", lambda _: SimpleNamespace(read_file=lambda _: content))
    monkeypatch.setattr(tools, "ensure_thread_directories_exist", lambda _: None)
    monkeypatch.setattr(tools, "is_local_sandbox", lambda _: False)
    result = tools.read_file_tool.func(runtime=SimpleNamespace(), description="读取表格", path="/mnt/user-data/uploads/check.csv", start_line=start, end_line=end)
    assert expected in result
    assert absent not in result


def test_display_descriptions_do_not_disguise_repeated_commands():
    first = {"name": "bash", "args": {"command": "echo ready", "description": "检查结果"}}
    second = {"name": "bash", "args": {"command": "echo ready", "description": "重新检查"}}
    assert _hash_tool_calls([first]) == _hash_tool_calls([second])
    first["name"] = second["name"] = "create_record"
    assert _hash_tool_calls([first]) != _hash_tool_calls([second])


@pytest.mark.parametrize("changing", [True, False])
def test_actual_graph_counts_unchanged_results_not_changing_poll_results(changing):
    executions = []

    @tool
    def poll() -> str:
        """Read the latest synthetic job status."""
        executions.append(1)
        return f"processed={len(executions)}" if changing else "processed=0"

    model = Model(responses=[*[call("poll", {}, i) for i in range(8)], AIMessage(content="done")])
    agent = create_agent(model, tools=[poll], middleware=[LoopDetectionMiddleware()], context_schema=Context)
    result = agent.invoke({"messages": [HumanMessage(content="check status")]}, context={"thread_id": "polling"})
    if changing:
        assert len(executions) == 8
        assert result["messages"][-1].content == "done"
    else:
        assert len(executions) == 4
        assert result["messages"][-1].response_metadata["execution_status"] == "failed"


def test_duplicate_read_feedback_reaches_next_model_request_without_persisting():
    requests = []

    class Observe(AgentMiddleware):
        def wrap_model_call(self, request, handler):
            requests.append(request.messages)
            return handler(request)

    @tool
    def read_file(path: str) -> str:
        """Read a small synthetic CSV."""
        return "complete file; EOF\nitem,value\nA,1"

    model = Model(responses=[call("read_file", {"path": "a.csv"}, 1), call("read_file", {"path": "a.csv"}, 2), AIMessage(content="A=1")])
    agent = create_agent(model, tools=[read_file], middleware=[LoopDetectionMiddleware(), Observe()], context_schema=Context)
    result = agent.invoke({"messages": [HumanMessage(content="read CSV")]}, context={"thread_id": "read"})
    assert any(isinstance(m, SystemMessage) and m.name == "tool_progress_feedback" for m in requests[-1])
    assert not any(m.name == "tool_progress_feedback" for m in result["messages"])
    assert result["messages"][-1].content == "A=1"


def test_new_skill_receipt_ids_do_not_hide_a_preparation_loop():
    executions = []

    @tool
    def invoke_skill(mode: str) -> str:
        """Prepare the same synthetic skill with a fresh receipt ID."""
        executions.append(mode)
        return json.dumps({"status": "prepared", "input_envelope": {"request_id": str(len(executions)), "skill_name": "test"}})

    model = Model(responses=[call("invoke_skill", {"mode": "prepare"}, i) for i in range(8)])
    agent = create_agent(model, tools=[invoke_skill], middleware=[LoopDetectionMiddleware()], context_schema=Context)
    result = agent.invoke({"messages": [HumanMessage(content="prepare skill")]}, context={"thread_id": "prepare"})
    assert len(executions) == 4
    assert result["messages"][-1].response_metadata["execution_status"] == "failed"


def test_new_invocation_resets_loop_budget():
    middleware = LoopDetectionMiddleware(warn_threshold=2, hard_limit=3)
    runtime = SimpleNamespace(context={"thread_id": "same"})
    for _ in range(2):
        middleware.before_agent({}, runtime)
        for i in range(2):
            update = middleware.after_model({"messages": [call("read_file", {"path": "a.csv"}, i)]}, runtime)
            assert not update or not isinstance(update["messages"][-1], AIMessage)


@pytest.mark.parametrize("async_execution", [False, True])
@pytest.mark.parametrize("ignore_twice", [False, True])
def test_json_encoded_paths_and_ignored_tool_removal_do_not_repeat_delivery(tmp_path, monkeypatch, async_execution, ignore_twice):
    module = importlib.import_module("deerflow.tools.builtins.present_file_tool")
    monkeypatch.setattr(module, "get_paths", lambda: SimpleNamespace(resolve_virtual_path=lambda thread, path: tmp_path / path.removeprefix("/mnt/user-data/outputs/")))

    @tool
    def bash(command: str) -> str:
        """Create a synthetic artifact."""
        (tmp_path / "result.json").write_text("{}")
        return "created result.json"

    paths = ["/mnt/user-data/outputs/result.json"]
    # Fake model intentionally ignores tools=[] and keeps producing a call.
    responses = [call("bash", {"command": "create"}, 0)]
    responses += [call("present_files", {"filepaths": '["/mnt/user-data/outputs/result.json"]'}, i) for i in range(1, 3)]
    if ignore_twice:
        responses.append(call("present_files", {"filepaths": '["/mnt/user-data/outputs/result.json"]'}, 4))
    responses += [AIMessage(content="结果已完成：[下载](/mnt/user-data/outputs/result.json)")]
    agent = create_agent(Model(responses=responses), tools=[bash, present_file_tool], middleware=[LoopDetectionMiddleware(), ComputationGuardMiddleware()], state_schema=ThreadState, context_schema=Context)
    initial = {"messages": [HumanMessage(content="create JSON", id="q")], "thread_data": {"outputs_path": str(tmp_path)}, "intent_context": {"required_artifact_types": ["json"], "_source_message_key": "id:q"}}
    result = asyncio.run(agent.ainvoke(initial, context={"thread_id": "json"})) if async_execution else agent.invoke(initial, context={"thread_id": "json"})
    calls = [t for m in result["messages"] if isinstance(m, AIMessage) for t in m.tool_calls if t["name"] == "present_files"]
    assert len(calls) == 1
    assert all(t["args"]["filepaths"] == paths for t in calls)
    assert result["artifacts"] == paths
    if ignore_twice:
        assert result["messages"][-1].response_metadata["execution_status"] == "failed"
    else:
        assert result["messages"][-1].content.startswith("结果已完成")
    assert any(m.name == "delivery_finalization_retry" for m in result["messages"])


@pytest.mark.parametrize("paths", ['[1]', '{}', 'not JSON', '[]'])
def test_invalid_path_shapes_are_not_repaired(paths):
    from langchain.agents.middleware.types import ModelResponse

    request = SimpleNamespace(tools=[SimpleNamespace(name="present_files")], state={})
    response = ComputationGuardMiddleware._annotate_response(ModelResponse(result=[call("present_files", {"filepaths": paths}, 1)]), request)
    assert response.result[-1].tool_calls[0]["args"]["filepaths"] == paths


def test_json_path_decoding_does_not_bypass_output_path_checks(tmp_path, monkeypatch):
    module = importlib.import_module("deerflow.tools.builtins.present_file_tool")
    monkeypatch.setattr(module, "get_paths", lambda: SimpleNamespace(resolve_virtual_path=lambda thread, path: tmp_path / path.removeprefix("/mnt/user-data/outputs/")))
    agent = create_agent(Model(responses=[call("present_files", {"filepaths": '["/etc/passwd"]'}, 1), AIMessage(content="cannot present")]), tools=[present_file_tool], middleware=[ComputationGuardMiddleware()], state_schema=ThreadState, context_schema=Context)
    result = agent.invoke({"messages": [HumanMessage(content="test path", id="q")], "thread_data": {"outputs_path": str(tmp_path)}, "intent_context": {"_source_message_key": "id:q"}}, context={"thread_id": "paths"})
    assert not result.get("artifacts")
    errors = [m for m in result["messages"] if m.type == "tool"]
    assert errors and errors[0].status == "error"


def test_one_delivery_does_not_block_different_remaining_work(tmp_path, monkeypatch):
    module = importlib.import_module("deerflow.tools.builtins.present_file_tool")
    monkeypatch.setattr(module, "get_paths", lambda: SimpleNamespace(resolve_virtual_path=lambda thread, path: tmp_path / path.removeprefix("/mnt/user-data/outputs/")))
    executed = []

    @tool
    def bash(command: str) -> str:
        """Perform separate synthetic task steps."""
        executed.append(command)
        if command == "create":
            (tmp_path / "result.json").write_text("{}")
        return "ok"

    responses = [call("bash", {"command": "create"}, 0), call("present_files", {"filepaths": ["/mnt/user-data/outputs/result.json"]}, 1), call("bash", {"command": "verify other result"}, 2), AIMessage(content="both steps done")]
    agent = create_agent(Model(responses=responses), tools=[bash, present_file_tool], middleware=[LoopDetectionMiddleware(), ComputationGuardMiddleware()], state_schema=ThreadState, context_schema=Context)
    result = agent.invoke({"messages": [HumanMessage(content="do both", id="q")], "thread_data": {"outputs_path": str(tmp_path)}, "intent_context": {"required_artifact_types": ["json"], "_source_message_key": "id:q"}}, context={"thread_id": "remaining"})
    assert executed == ["create", "verify other result"]
    assert result["messages"][-1].content == "both steps done"
