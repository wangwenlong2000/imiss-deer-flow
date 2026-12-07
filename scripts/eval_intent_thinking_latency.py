#!/usr/bin/env python3
"""Opt-in, isolated three-arm recognition timing; never changes the web service.

Run with the existing backend Python environment. Only synthetic frozen queries
are sent to the configured model. Provider bodies, credentials and reasoning
text are never saved. All rows, including errors, remain in the denominator.
"""

from __future__ import annotations

import argparse
import asyncio
import contextvars
import copy
import hashlib
import importlib.util
import json
import logging
import math
import os
import statistics
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "backend/packages/harness"), str(ROOT / "backend")]
ARMS = ("legacy_implicit_thinking", "legacy_thinking_off", "current_merged_off")
ACTIVE_CALL = contextvars.ContextVar("latency_call", default=None)


def dump(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")


def aggregate(rows):
    seconds = sorted(r["seconds"] for r in rows)
    return {
        "count": len(rows),
        "completed_with_model_and_plan": sum(r["completed_with_model_and_plan"] for r in rows),
        "scene_matches": sum(r["scene_match"] for r in rows),
        "mean_seconds": statistics.mean(seconds),
        "median_seconds": statistics.median(seconds),
        "p95_seconds": seconds[math.ceil(len(seconds) * 0.95) - 1],
        "mean_calls": statistics.mean(r["calls"] for r in rows),
        "total_calls": sum(r["calls"] for r in rows),
        "reasoning_tokens": sum(r["reasoning_tokens"] for r in rows),
        "reasoning_chars": sum(r["reasoning_chars"] for r in rows),
        "transport_errors": sum(r["transport_errors"] for r in rows),
    }


async def on_request(request):
    call = ACTIVE_CALL.get()
    if call is not None:
        body = json.loads(request.content)
        call["request"] = {k: body[k] for k in (
            "model", "temperature", "max_tokens", "max_completion_tokens",
            "enable_thinking", "thinking_budget", "stream",
        ) if k in body}
        if "chat_template_kwargs" in body:
            call["request"]["chat_template_kwargs"] = {
                k: v for k, v in body["chat_template_kwargs"].items()
                if k in {"enable_thinking", "thinking_budget"}
            }


async def on_response(response):
    call = ACTIVE_CALL.get()
    if call is not None:
        call["http_status"] = response.status_code
        await response.aread()
        try:
            body = response.json()
        except ValueError:
            return
        usage = body.get("usage") or {}
        call["input_tokens"] = usage.get("prompt_tokens", 0) or 0
        call["output_tokens"] = usage.get("completion_tokens", 0) or 0
        call["reasoning_tokens"] = (usage.get("completion_tokens_details") or {}).get("reasoning_tokens", 0) or 0
        choices = body.get("choices") or []
        message = choices[0].get("message", {}) if choices else {}
        call["reasoning_chars"] = len(message.get("reasoning_content") or "")
        call["finish_reason"] = choices[0].get("finish_reason") if choices else None


class MeasuredModel:
    def __init__(self, model, calls):
        self.model, self.calls = model, calls

    def bind(self, **kwargs):
        return MeasuredModel(self.model.bind(**kwargs), self.calls)

    def with_config(self, config):
        return MeasuredModel(self.model.with_config(config), self.calls)

    async def ainvoke(self, *args, **kwargs):
        call = {}
        self.calls.append(call)
        token = ACTIVE_CALL.set(call)
        start = time.perf_counter()
        try:
            return await self.model.ainvoke(*args, **kwargs)
        except Exception as error:
            call["error_type"] = type(error).__name__
            raise
        finally:
            call["seconds"] = time.perf_counter() - start
            ACTIVE_CALL.reset(token)


async def run(args):
    os.umask(0o077)
    os.environ["LANGSMITH_TRACING"] = "false"
    os.environ["LANGCHAIN_TRACING_V2"] = "false"
    logging.disable(logging.CRITICAL)
    import httpx
    from deerflow.models import create_chat_model
    from deerflow.routing.intent import classifier, structured

    output = Path(args.output).resolve()
    output.mkdir(parents=True, exist_ok=False)
    frozen = json.loads(Path(args.cases).read_text())
    cases = frozen["cases"]
    if args.limit:
        cases = cases[:args.limit]
    assert cases and len({c["id"] for c in cases}) == len(cases)
    baseline = ROOT / "scripts/intent_files_backup/20261022/baseline/backend/packages/harness/deerflow/routing/intent/classifier.py"
    expected_sha = json.loads((ROOT / "scripts/intent_files_backup/20261022/manifest.json").read_text())["files"]["backend/packages/harness/deerflow/routing/intent/classifier.py"]
    assert hashlib.sha256(baseline.read_bytes()).hexdigest() == expected_sha
    spec = importlib.util.spec_from_file_location("latency_legacy_classifier", baseline)
    legacy = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = legacy
    spec.loader.exec_module(legacy)
    templates = classifier.load_scene_templates()
    manifest = {
        "started_at_utc": datetime.now(timezone.utc).isoformat(),
        "case_count_per_arm": len(cases), "concurrency": args.concurrency,
        "arms": list(ARMS), "scene_ids": sorted(templates),
        "per_call_timeout_seconds": 120, "per_case_timeout_seconds": 600,
        "max_retries": 0, "model": "qwen3.6-35b-a3b",
        "scope": "Recognition classifiers only; synthetic text, no business tools or platform requests.",
        "restoration": "Frozen legacy classifier with omitted enable_thinking and no thinking_budget; current service and ten-scene registry. Not a replay of the 2026-10-15 environment.",
        "cases_sha256": hashlib.sha256(Path(args.cases).read_bytes()).hexdigest(),
        "source_sha256": {str(p.relative_to(ROOT)): hashlib.sha256(p.read_bytes()).hexdigest() for p in [
            baseline, Path(classifier.__file__), Path(structured.__file__), Path(__file__),
            ROOT / "backend/config/intent_scene_templates.json",
            ROOT / "backend/config/intent_router_policy.json",
        ]},
    }
    dump(output / "manifest.json", manifest)
    dump(output / "cases.json", {"cases": cases})
    rows = []
    semaphore = asyncio.Semaphore(args.concurrency)
    stop = asyncio.Event()
    async with httpx.AsyncClient(event_hooks={"request": [on_request], "response": [on_response]}) as client:
        base = create_chat_model(name="qwen3.6-35b-a3b", thinking_enabled=False, http_async_client=client)
        base.callbacks = []
        base.streaming = False
        base.max_retries = 0
        base.request_timeout = 120
        assert base.model_name == "qwen3.6-35b-a3b"
        assert (base.extra_body or {}).get("enable_thinking") is False

        async def one(case, arm):
            async with semaphore:
                if stop.is_set():
                    return
                body = copy.deepcopy(base.extra_body or {})
                body.pop("thinking_budget", None)
                if arm == ARMS[0]:
                    body.pop("enable_thinking", None)
                    for k in ("enable_thinking", "thinking_budget"):
                        (body.get("chat_template_kwargs") or {}).pop(k, None)
                model = base.model_copy(update={"extra_body": body, "temperature": 0.7, "max_tokens": 8192})
                calls = []
                llm = MeasuredModel(model, calls)
                row = {"id": case["id"], "arm": arm, "expected_scenes": case["expected_scenes"]}
                start = time.perf_counter()
                try:
                    function = legacy.aclassify_routing_intent_with_llm if arm != ARMS[2] else structured.aclassify
                    async with asyncio.timeout(600):
                        result = await function(case["query"], llm=llm, scene_templates=templates)
                    row.update(actual_scenes=result.scenes, reason=result.reason, plan_count=len(result.planning_steps))
                except Exception as error:
                    row["error_type"] = type(error).__name__
                row["seconds"] = time.perf_counter() - start
                row["call_metrics"] = calls
                row["calls"] = len(calls)
                for field in ["input_tokens", "output_tokens", "reasoning_tokens", "reasoning_chars"]:
                    row[field] = sum(c.get(field, 0) for c in calls)
                row["transport_errors"] = sum(bool(c.get("error_type")) or c.get("http_status", 0) != 200 for c in calls)
                row["scene_match"] = set(row.get("actual_scenes", [])) == set(case["expected_scenes"])
                row["completed_with_model_and_plan"] = bool(calls and row.get("plan_count") and not row["transport_errors"] and not row.get("error_type") and not (row.get("reason") or "").startswith("structured_fallback"))
                rows.append(row)
                with (output / "results.jsonl").open("a") as f:
                    f.write(json.dumps(row, ensure_ascii=False) + "\n")
                print(json.dumps({k: row[k] for k in ["id", "arm", "seconds", "calls", "reasoning_tokens", "completed_with_model_and_plan", "scene_match"]}), flush=True)
                if any(c.get("http_status") in {401, 402, 403, 429} for c in calls):
                    stop.set()
                dump(output / "summary.json", {
                    "manifest": manifest, "finished": False,
                    "arms": {a: aggregate([r for r in rows if r["arm"] == a]) for a in ARMS if any(r["arm"] == a for r in rows)},
                })

        tasks = []
        for i, case in enumerate(cases):
            order = ARMS[i % 3:] + ARMS[:i % 3]
            tasks.extend(one(case, arm) for arm in order)
        await asyncio.gather(*tasks)
    summary = {
        "manifest": manifest, "finished": len(rows) == len(cases) * 3,
        "finished_at_utc": datetime.now(timezone.utc).isoformat(),
        "arms": {a: aggregate([r for r in rows if r["arm"] == a]) for a in ARMS if any(r["arm"] == a for r in rows)},
        "source_unchanged": all(hashlib.sha256((ROOT / p).read_bytes()).hexdigest() == sha for p, sha in manifest["source_sha256"].items()),
    }
    dump(output / "summary.json", summary)
    print(json.dumps({"finished": summary["finished"], "source_unchanged": summary["source_unchanged"]}), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cases", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--limit", type=int, default=0)
    parser.add_argument("--concurrency", type=int, default=2)
    asyncio.run(run(parser.parse_args()))
