from __future__ import annotations

import json
from typing import Any


DEFAULT_CONSTRAINTS = {
    "language": "zh-CN",
    "no_fabrication": True,
    "avoid_direct_copy": True,
    "style_targets": ["funny", "sharp", "controversial", "question"],
}

DEFAULT_LLM_USAGE = {
    "backend": "mock",
    "model": "",
    "tokens_in": 0,
    "tokens_out": 0,
    "cost_estimate": 0,
}


def truncate_value(value: Any, limit: int = 180) -> str:
    text = json.dumps(value, ensure_ascii=False, sort_keys=True) if isinstance(value, (dict, list)) else str(value)
    text = " ".join(text.split())
    if len(text) <= limit:
        return text
    return text[: limit - 1] + "..."


def build_agent_input(
    job_id: str,
    agent_name: str,
    task: str,
    context: dict[str, Any] | None = None,
    constraints: dict[str, Any] | None = None,
    tools: dict[str, Any] | None = None,
    runtime: dict[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        "job_id": job_id,
        "agent_name": agent_name,
        "task": task,
        "context": context or {},
        "constraints": constraints or DEFAULT_CONSTRAINTS,
        "tools": tools or {},
        "runtime": runtime or {},
    }


def build_agent_output(
    agent_name: str,
    status: str,
    observations: list[str] | None = None,
    artifacts: dict[str, Any] | None = None,
    confidence: float = 0.0,
    warnings: list[str] | None = None,
    next_hints: list[str] | None = None,
    llm_usage: dict[str, Any] | None = None,
    latency_ms: int = 0,
) -> dict[str, Any]:
    return {
        "agent_name": agent_name,
        "status": status,
        "observations": observations or [],
        "artifacts": artifacts or {},
        "confidence": confidence,
        "warnings": warnings or [],
        "next_hints": next_hints or [],
        "llm_usage": {**DEFAULT_LLM_USAGE, **(llm_usage or {})},
        "latency_ms": latency_ms,
    }


def summarize_agent_input(agent_input: dict[str, Any]) -> str:
    context = agent_input.get("context", {})
    parts = [
        f"task={agent_input.get('task', '')}",
        f"context={truncate_value(context)}",
        f"tools={truncate_value(agent_input.get('tools', {}), 120)}",
    ]
    return " | ".join(part for part in parts if part)


def summarize_agent_output(agent_output: dict[str, Any]) -> str:
    artifacts = agent_output.get("artifacts", {})
    observations = agent_output.get("observations", [])
    parts = [
        f"status={agent_output.get('status', '')}",
        f"confidence={agent_output.get('confidence', 0.0)}",
        f"observations={truncate_value(observations, 120)}",
        f"artifacts={truncate_value(artifacts)}",
    ]
    return " | ".join(part for part in parts if part)


def trace_entry_from_io(
    agent_input: dict[str, Any],
    agent_output: dict[str, Any],
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    llm_usage = agent_output.get("llm_usage", {}) or {}
    entry = {
        "stage": "agent_completed",
        "agent": agent_output.get("agent_name") or agent_input.get("agent_name", "agent"),
        "status": agent_output.get("status", "ok"),
        "latency_ms": int(agent_output.get("latency_ms") or 0),
        "input_summary": summarize_agent_input(agent_input),
        "output_summary": summarize_agent_output(agent_output),
        "warnings": agent_output.get("warnings", []),
        "next_hints": agent_output.get("next_hints", []),
        "confidence": agent_output.get("confidence", 0.0),
        "llm_usage": llm_usage,
        "mode": "api" if llm_usage.get("backend") not in {"", "mock"} and llm_usage.get("used_real_api") else "mock",
        "provider": llm_usage.get("backend", "mock"),
    }
    if extra:
        entry.update(extra)
    return entry
