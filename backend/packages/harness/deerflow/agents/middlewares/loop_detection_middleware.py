"""Middleware to detect and break repetitive tool call loops.

P0 safety: prevents the agent from calling the same tool with the same
arguments indefinitely until the recursion limit kills the run.

Detection strategy:
  1. After each model response, hash the tool calls (name + args).
  2. Track hashes and actual result digests in a per-run sliding window.
  3. Give the model transient feedback after identical completed results,
     then warn at warn_threshold to reuse results and continue remaining work.
  4. If it appears >= hard_limit times, strip all tool_calls from the
     response so the agent is forced to produce a final text answer.
"""

import hashlib
import json
import logging
import threading
from collections import OrderedDict, defaultdict
from typing import override

from langchain.agents import AgentState
from langchain.agents.middleware import AgentMiddleware
from langchain_core.messages import AIMessage, HumanMessage, SystemMessage, ToolMessage
from langgraph.runtime import Runtime

logger = logging.getLogger(__name__)

# Defaults — can be overridden via constructor
_DEFAULT_WARN_THRESHOLD = 3  # inject warning after 3 identical calls
_DEFAULT_HARD_LIMIT = 5  # force-stop after 5 identical calls
_DEFAULT_WINDOW_SIZE = 20  # track last N tool calls
_DEFAULT_MAX_TRACKED_THREADS = 100  # LRU eviction limit


def _hash_tool_calls(tool_calls: list[dict]) -> str:
    """Deterministic hash of a set of tool calls (name + args).

    This is intended to be order-independent: the same multiset of tool calls
    should always produce the same hash, regardless of their input order.
    """
    # First normalize each tool call to a minimal (name, args) structure.
    normalized: list[dict] = []
    for tc in tool_calls:
        normalized.append(
            {
                "name": tc.get("name", ""),
                # The display label does not change the operation being run.
                "args": {k: v for k, v in tc.get("args", {}).items()
                         if k != "description" or tc.get("name") not in {"bash", "read_file", "ls"}},
            }
        )

    # Sort by both name and a deterministic serialization of args so that
    # permutations of the same multiset of calls yield the same ordering.
    normalized.sort(
        key=lambda tc: (
            tc["name"],
            json.dumps(tc["args"], sort_keys=True, default=str),
        )
    )
    blob = json.dumps(normalized, sort_keys=True, default=str)
    return hashlib.md5(blob.encode()).hexdigest()[:12]


_WARNING_MSG = (
    "[LOOP DETECTED] You are repeating the same tool calls. "
    "Reuse successful results already in the conversation and continue the remaining task. "
    "For errors, correct the arguments or use an alternative approach instead of resending the same call. "
    "Do not claim unfinished work is complete."
)

_HARD_STOP_MSG = (
    "[FORCED STOP] Repeated tool calls exceeded the safety limit. "
    "Producing final answer with results collected so far."
)


class LoopDetectionMiddleware(AgentMiddleware[AgentState]):
    """Detects and breaks repetitive tool call loops.

    Args:
        warn_threshold: Number of identical tool call sets before injecting
            a warning message. Default: 3.
        hard_limit: Number of identical tool call sets before stripping
            tool_calls entirely. Default: 5.
        window_size: Size of the sliding window for tracking calls.
            Default: 20.
        max_tracked_threads: Maximum number of threads to track before
            evicting the least recently used. Default: 100.
    """

    def __init__(
        self,
        warn_threshold: int = _DEFAULT_WARN_THRESHOLD,
        hard_limit: int = _DEFAULT_HARD_LIMIT,
        window_size: int = _DEFAULT_WINDOW_SIZE,
        max_tracked_threads: int = _DEFAULT_MAX_TRACKED_THREADS,
    ):
        super().__init__()
        self.warn_threshold = warn_threshold
        self.hard_limit = hard_limit
        self.window_size = window_size
        self.max_tracked_threads = max_tracked_threads
        self._lock = threading.Lock()
        # Per-thread tracking using OrderedDict for LRU eviction
        self._history: OrderedDict[str, list[tuple[str, str | None]]] = OrderedDict()
        self._warned: dict[str, set[tuple[str, str | None]]] = defaultdict(set)

    @override
    def before_agent(self, state: AgentState, runtime: Runtime) -> None:
        self.reset(self._get_thread_id(runtime))

    @override
    async def abefore_agent(self, state: AgentState, runtime: Runtime) -> None:
        self.before_agent(state, runtime)

    @staticmethod
    def _result_digest(call: dict, message: ToolMessage) -> str:
        content = message.content
        if call["name"] == "invoke_skill" and call.get("args", {}).get("mode") == "prepare" and isinstance(content, str):
            try:
                prepared = json.loads(content)
            except ValueError:
                prepared = None
            if isinstance(prepared, dict) and prepared.get("status") == "prepared" and isinstance(prepared.get("input_envelope"), dict):
                # A newly generated receipt ID is not new work or new evidence.
                prepared["input_envelope"].pop("request_id", None)
                content = prepared
        return hashlib.sha256(json.dumps(content, sort_keys=True, default=str).encode()).hexdigest()

    def _completed_calls(self, state: AgentState) -> list[tuple[str, str, list[str]]]:
        """Observe actual results within this run/turn, without caching execution."""
        messages = state.get("messages", [])
        boundary = (state.get("output_baseline") or {}).get("after_message_id")
        start = next((i + 1 for i, m in enumerate(messages) if boundary and m.id == boundary), None)
        if start is None:
            start = next((i + 1 for i in range(len(messages) - 1, -1, -1)
                          if isinstance(messages[i], HumanMessage) and not messages[i].name
                          and not messages[i].additional_kwargs.get("internal")), 0)
        messages = messages[start:][-self.window_size * 8:]
        results = {m.tool_call_id: m for m in messages if isinstance(m, ToolMessage)}
        completed = []
        for message in messages:
            if not isinstance(message, AIMessage) or not message.tool_calls:
                continue
            calls = message.tool_calls
            if not all(call["id"] in results for call in calls):
                continue
            # Associate each result with its operation, independently of call IDs
            # and parallel completion order. Changing polling/read results is progress.
            observations = sorted((
                _hash_tool_calls([call]), results[call["id"]].status,
                self._result_digest(call, results[call["id"]]),
            ) for call in calls)
            digest = hashlib.sha256(json.dumps(observations).encode()).hexdigest()
            completed.append((_hash_tool_calls(calls), digest, [call["name"] for call in calls]))
        return completed

    def _feedback_request(self, request):
        completed = self._completed_calls(request.state)
        if not completed:
            return request
        call_hash, digest, names = completed[-1]
        if sum(h == call_hash and d == digest for h, d, _ in completed) < 2:
            return request
        feedback = SystemMessage(
            name="tool_progress_feedback",
            content=(
                "工具执行反馈：本轮已有相同参数的调用返回相同结果。涉及工具："
                + ", ".join(sorted(set(names)))
                + "。成功结果请直接复用，继续尚未完成的步骤；参数错误请按工具要求修正JSON类型或字段。"
                "不要重新开始任务或原样重试相同操作。只有文件、查询条件或任务状态发生变化时才重新核验；"
                "需要轮询时使用合理间隔。文件已完整读取或已核验交付时，直接使用已有内容完成分析和答复。"
            ),
        )
        return request.override(messages=[*request.messages, feedback])

    @override
    def wrap_model_call(self, request, handler):
        return handler(self._feedback_request(request))

    @override
    async def awrap_model_call(self, request, handler):
        return await handler(self._feedback_request(request))

    def _get_thread_id(self, runtime: Runtime) -> str:
        """Extract thread_id from runtime context for per-thread tracking."""
        thread_id = (runtime.context or {}).get("thread_id")
        if thread_id:
            return thread_id
        return "default"

    def _evict_if_needed(self) -> None:
        """Evict least recently used threads if over the limit.

        Must be called while holding self._lock.
        """
        while len(self._history) > self.max_tracked_threads:
            evicted_id, _ = self._history.popitem(last=False)
            self._warned.pop(evicted_id, None)
            logger.debug("Evicted loop tracking for thread %s (LRU)", evicted_id)

    def _track_and_check(self, state: AgentState, runtime: Runtime) -> tuple[str | None, bool]:
        """Track tool calls and check for loops.

        Returns:
            (warning_message_or_none, should_hard_stop)
        """
        messages = state.get("messages", [])
        if not messages:
            return None, False

        last_msg = messages[-1]
        if getattr(last_msg, "type", None) != "ai":
            return None, False

        tool_calls = getattr(last_msg, "tool_calls", None)
        if not tool_calls:
            return None, False

        thread_id = self._get_thread_id(runtime)
        call_hash = _hash_tool_calls(tool_calls)
        completed = self._completed_calls(state)
        digest = next((d for h, d, _ in reversed(completed) if h == call_hash), None)
        observation = (call_hash, digest)

        with self._lock:
            # Touch / create entry (move to end for LRU)
            if thread_id in self._history:
                self._history.move_to_end(thread_id)
            else:
                self._history[thread_id] = []
                self._evict_if_needed()

            history = self._history[thread_id]
            if digest is not None:
                # Attribute the first attempt when its result becomes available.
                history[:] = [observation if item == (call_hash, None) else item for item in history]
            history.append(observation)
            if len(history) > self.window_size:
                history[:] = history[-self.window_size:]

            count = history.count(observation)
            tool_names = [tc.get("name", "?") for tc in tool_calls]

            if count >= self.hard_limit:
                logger.error(
                    "Loop hard limit reached — forcing stop",
                    extra={
                        "thread_id": thread_id,
                        "call_hash": call_hash,
                        "count": count,
                        "tools": tool_names,
                    },
                )
                return _HARD_STOP_MSG, True

            if count >= self.warn_threshold:
                warned = self._warned[thread_id]
                if observation not in warned:
                    warned.add(observation)
                    logger.warning(
                        "Repetitive tool calls detected — injecting warning",
                        extra={
                            "thread_id": thread_id,
                            "call_hash": call_hash,
                            "count": count,
                            "tools": tool_names,
                        },
                    )
                    return _WARNING_MSG, False
                # Warning already injected for this hash — suppress
                return None, False

        return None, False

    def _apply(self, state: AgentState, runtime: Runtime) -> dict | None:
        warning, hard_stop = self._track_and_check(state, runtime)

        if hard_stop:
            # Strip tool_calls from the last AIMessage to force text output
            messages = state.get("messages", [])
            last_msg = messages[-1]
            stripped_msg = last_msg.model_copy(update={
                "tool_calls": [],
                "content": '本轮因重复工具调用而停止，部分计算或交付可能尚未完成，请根据已取得的结果调整请求后重试。',
                'response_metadata': {**last_msg.response_metadata, 'execution_status': 'failed'},
            })
            return {"messages": [stripped_msg]}

        if warning:
            # Inject a system message warning the model
            return {"messages": [SystemMessage(content=warning)]}

        return None

    @override
    def after_model(self, state: AgentState, runtime: Runtime) -> dict | None:
        return self._apply(state, runtime)

    @override
    async def aafter_model(self, state: AgentState, runtime: Runtime) -> dict | None:
        return self._apply(state, runtime)

    def reset(self, thread_id: str | None = None) -> None:
        """Clear tracking state. If thread_id given, clear only that thread."""
        with self._lock:
            if thread_id:
                self._history.pop(thread_id, None)
                self._warned.pop(thread_id, None)
            else:
                self._history.clear()
                self._warned.clear()
