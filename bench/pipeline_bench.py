from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from bench.common import (
    REDIS_ADDR,
    RESULTS,
    STREAM_KEY,
    HostObserver,
    flushdb,
    percentile,
    redis_client,
    require_appendonly,
    write_json,
)
from worker.queue.redis_stream import hgetall

REPO = _ROOT
LOG_DIR = Path(tempfile.gettempdir()) / "newsagent-bench"


def _scrub_env(extra: dict[str, str]) -> dict[str, str]:
    env = os.environ.copy()
    for key in list(env):
        upper = key.upper()
        if any(token in upper for token in ("KEY", "TOKEN", "SECRET", "PASSWORD", "CREDENTIAL")):
            env.pop(key, None)
    env.update(extra)
    return env


def _free_port(start: int = 8097) -> int:
    for port in range(start, start + 20):
        with socket.socket() as sock:
            try:
                sock.bind(("127.0.0.1", port))
            except OSError:
                continue
            return port
    raise RuntimeError("no free TCP port for the bench gateway")


def _wait_http(url: str, timeout_s: float) -> None:
    deadline = time.perf_counter() + timeout_s
    last = ""
    while time.perf_counter() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=2) as response:
                if response.status < 500:
                    return
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            last = str(exc)
        time.sleep(0.2)
    raise RuntimeError(f"timeout waiting for {url}: {last}")


def _wait_log(path: Path, needle: str, timeout_s: float) -> None:
    deadline = time.perf_counter() + timeout_s
    while time.perf_counter() < deadline:
        if path.exists() and needle in path.read_text(encoding="utf-8", errors="replace"):
            return
        time.sleep(0.2)
    tail = path.read_text(encoding="utf-8", errors="replace")[-1500:] if path.exists() else ""
    raise RuntimeError(f"timeout waiting for {needle} in {path}: {tail}")


def _job_payload(user: int, job_index: int) -> dict:
    client_id = f"load-user-{user}"
    return {
        "url": "",
        "title": f"Load test user {user} job {job_index}",
        "text": f"Concurrency validation payload from {client_id}. This job checks that independent client_id values can submit at the same time.",
        "image_urls": [],
        "style": "skill_contract",
        "agent_mode": "mock",
        "client_id": client_id,
        "enable_rag": False,
        "enable_reddit": False,
        "enable_exact_cache": False,
        "enable_semantic_cache": False,
        "generate_images": False,
    }


def _create_job(base_url: str, user: int, job_index: int) -> str:
    body = json.dumps(_job_payload(user, job_index)).encode("utf-8")
    request = urllib.request.Request(
        f"{base_url}/api/jobs",
        data=body,
        headers={"content-type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        payload = json.loads(response.read().decode("utf-8"))
    return str(payload["job_id"])


def _load_jobs(job_ids: list[str]) -> list[dict[str, str]]:
    redis = redis_client()
    rows = []
    for job_id in job_ids:
        rows.append(hgetall(redis, f"job:{job_id}"))
    return rows


def _recent_ids() -> list[str]:
    raw = redis_client().command("LRANGE", "jobs:recent", "0", "-1")
    if not raw:
        return []
    return [str(item) for item in raw]


def _summarize(rows: list[dict[str, str]], wall_s: float | None) -> dict:
    latencies = []
    for row in rows:
        if row.get("latency_ms"):
            latencies.append(float(row["latency_ms"]))
    statuses = Counter(row.get("status") or "" for row in rows)
    claimed = Counter(row.get("claimed_by") or "unclaimed" for row in rows)
    hits = sum(1 for row in rows if row.get("cache_hit") in {"exact", "semantic"})
    real_calls = 0
    for row in rows:
        try:
            real_calls += int(row.get("llm_real_calls_used") or 0)
        except ValueError:
            real_calls += 0
    count = len(rows)
    return {
        "jobs": count,
        "wall_s": wall_s,
        "job_per_s": (count / wall_s) if wall_s and count else None,
        "avg_latency_ms": (sum(latencies) / len(latencies)) if latencies else None,
        "p95_latency_ms": percentile(latencies, 95) if latencies else None,
        "latencies_ms": latencies,
        "completion_rate": (statuses.get("completed", 0) / count) if count else None,
        "cache_hit_rate": (hits / count) if count else None,
        "cache_hit_values": dict(Counter(row.get("cache_hit") or "" for row in rows)),
        "dead_letter_count": statuses.get("dead_lettered", 0),
        "worker_distribution": dict(claimed),
        "statuses": dict(statuses),
        "llm_modes": dict(Counter(row.get("llm_mode") or "" for row in rows)),
        "llm_real_calls_used": real_calls,
        "rows_brief": [
            {
                "job_id": row.get("job_id"),
                "status": row.get("status"),
                "latency_ms": row.get("latency_ms"),
                "cache_hit": row.get("cache_hit"),
                "claimed_by": row.get("claimed_by"),
                "llm_mode": row.get("llm_mode"),
                "llm_provider": row.get("llm_provider"),
                "llm_real_calls_used": row.get("llm_real_calls_used"),
            }
            for row in rows
        ],
    }


def _scan_logs(paths: list[Path]) -> dict:
    needles = ("api.siliconflow", "api.openai.com", "reddit.com", "r.jina.ai", "used_real_api\": true")
    hits = []
    for path in paths:
        if not path.exists():
            continue
        text = path.read_text(encoding="utf-8", errors="replace")
        for needle in needles:
            if needle in text:
                hits.append({"file": path.name, "needle": needle})
    return {"external_markers": hits}


def _stop(processes: list[subprocess.Popen]) -> None:
    for proc in processes:
        if proc.poll() is None:
            proc.terminate()
    for proc in processes:
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()


def run_pipeline(tag: str, appendonly: str, baseline: dict, wait, larger_jobs: int = 20) -> dict:
    require_appendonly(appendonly)
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    exe = REPO / "bin" / "bench-gateway.exe"
    print("building gateway", flush=True)
    subprocess.run(
        ["go", "build", "-o", str(exe), "./cmd/server"],
        cwd=REPO / "gateway",
        check=True,
        timeout=180,
    )
    flushdb()
    port = _free_port()
    base_url = f"http://127.0.0.1:{port}"
    common_env = {
        "REDIS_ADDR": REDIS_ADDR,
        "JOB_STREAM": STREAM_KEY,
        "JOB_GROUP": "ai_workers",
        "LLM_BACKEND": "mock",
        "LLM_REAL_CALL_BUDGET": "0",
        "ENABLE_ARTICLE_FETCH": "false",
        "REDDIT_SEARCH_ENABLED": "false",
        "IMAGE_BACKEND": "prompt_only",
        "VECTOR_BACKEND": "memory",
        "EMBEDDING_BACKEND": "hash",
        "MOCK_STAGE_SLEEP_MS": "0",
    }
    gateway_log = LOG_DIR / "gateway.log"
    worker_logs = []
    processes: list[subprocess.Popen] = []
    gateway_handle = gateway_log.open("w", encoding="utf-8")
    processes.append(
        subprocess.Popen(
            [str(exe)],
            cwd=REPO,
            env=_scrub_env({**common_env, "GATEWAY_PORT": str(port)}),
            stdout=gateway_handle,
            stderr=subprocess.STDOUT,
        )
    )
    for name in ("worker-1", "worker-2"):
        log_path = LOG_DIR / f"{name}.log"
        worker_logs.append(log_path)
        handle = log_path.open("w", encoding="utf-8")
        processes.append(
            subprocess.Popen(
                [sys.executable, "-u", str(REPO / "worker" / "main.py")],
                cwd=REPO,
                env=_scrub_env({**common_env, "WORKER_CONSUMER": name}),
                stdout=handle,
                stderr=subprocess.STDOUT,
            )
        )
    error = ""
    official = {}
    larger = {}
    observation = {}
    load_test_stdout = ""
    try:
        _wait_http(f"{base_url}/healthz", 20)
        for log_path in worker_logs:
            _wait_log(log_path, "worker_started", 40)
        pre = wait(baseline)
        observer = HostObserver(active_workers=4)
        observer.__enter__()
        try:
            started = time.perf_counter()
            completed = subprocess.run(
                [
                    "node",
                    str(REPO / "scripts" / "load-test.js"),
                    "--base-url",
                    base_url,
                    "--users",
                    "2",
                    "--jobs",
                    "2",
                    "--agent-mode",
                    "mock",
                    "--cache",
                    "false",
                    "--reddit",
                    "false",
                ],
                cwd=REPO,
                capture_output=True,
                text=True,
                timeout=180,
                check=False,
            )
            official_wall = time.perf_counter() - started
            load_test_stdout = (completed.stdout or "") + (completed.stderr or "")
            official_rows = _load_jobs(_recent_ids())
            official = _summarize(official_rows, official_wall)
            official["exit_code"] = completed.returncode
            official["command"] = "node scripts/load-test.js --users 2 --jobs 2 --agent-mode mock --cache false --reddit false"

            before = set(_recent_ids())
            started = time.perf_counter()
            created: list[str] = []
            with ThreadPoolExecutor(max_workers=larger_jobs) as pool:
                futures = []
                # Two users, jobs split the same way as load-test.js (all creates concurrent).
                per_user = larger_jobs // 2
                for user in (1, 2):
                    for job_index in range(1, per_user + 1):
                        futures.append(pool.submit(_create_job, base_url, user, job_index))
                for future in as_completed(futures):
                    created.append(future.result())
            pending = set(created)
            deadline = time.perf_counter() + 300
            while pending and time.perf_counter() < deadline:
                rows = _load_jobs(list(pending))
                still = set()
                for row in rows:
                    if row.get("status") not in {"completed", "failed", "dead_lettered"}:
                        still.add(row.get("job_id", ""))
                pending = {item for item in still if item}
                if pending:
                    time.sleep(0.2)
            larger_wall = time.perf_counter() - started
            larger_rows = _load_jobs(created)
            larger = _summarize(larger_rows, larger_wall)
            larger["users"] = 2
            larger["jobs_per_user"] = larger_jobs // 2
            larger["unfinished"] = sorted(pending)
            larger["recent_ids_unchanged_check"] = before.issubset(set(_recent_ids()))
        finally:
            observer.__exit__(None, None, None)
            observation = observer.report(baseline, pre)
    except Exception as exc:
        error = f"{type(exc).__name__}: {exc}"
        print(f"pipeline error: {error}", flush=True)
    finally:
        _stop(processes)
        gateway_handle.close()

    log_scan = _scan_logs([gateway_log, *worker_logs])
    dead_letter_len = None
    try:
        dead_letter_len = int(redis_client().command("XLEN", "news_comment_jobs_dead_letter"))
    except Exception:
        dead_letter_len = None
    real_calls = int(official.get("llm_real_calls_used") or 0) + int(larger.get("llm_real_calls_used") or 0)
    modes = set((official.get("llm_modes") or {})).union(larger.get("llm_modes") or {})
    ok = (
        error == ""
        and not log_scan["external_markers"]
        and real_calls == 0
        and official.get("completion_rate") == 1
        and larger.get("completion_rate") == 1
        and modes <= {"mock"}
        and not observation.get("interference")
    )
    payload = {
        "section": "pipeline",
        "tag": tag,
        "appendonly": appendonly,
        "ok": ok,
        "error": error,
        "base_url": base_url,
        "workers": ["worker-1", "worker-2"],
        "llm": "agent_mode=mock, LLM_BACKEND=mock, LLM_REAL_CALL_BUDGET=0, article fetch off, reddit off, image prompt_only",
        "official_load_test": official,
        "larger_run": larger,
        "dead_letter_stream_len": dead_letter_len,
        "log_scan": log_scan,
        "load_test_stdout": load_test_stdout,
        "interference": bool(observation.get("interference")),
        "interference_reasons": observation.get("interference_reasons") or [],
        "observation": observation,
    }
    write_json(RESULTS / f"pipeline-{tag}.json", payload)
    stdout_path = RESULTS / f"pipeline-{tag}-load-test-stdout.txt"
    stdout_path.write_text(load_test_stdout, encoding="utf-8")
    print(
        f"pipeline ok={ok} official_avg={official.get('avg_latency_ms')} larger_job_s={larger.get('job_per_s')} error={error}",
        flush=True,
    )
    return payload
