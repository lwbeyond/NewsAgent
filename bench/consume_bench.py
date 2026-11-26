from __future__ import annotations

import sys
import time
import uuid
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

import multiprocessing as mp

from bench.common import (
    GROUP_NAME,
    REDIS_ADDR,
    RESULTS,
    STREAM_KEY,
    HostObserver,
    append_csv,
    flushdb,
    make_cfg,
    attempt_budget,
    median,
    percentile,
    redis_client,
    require_appendonly,
    write_json,
)
from worker.config import Config
from worker.queue.redis_stream import ensure_group, read_one, xack, xadd


def _consumer(payload: dict) -> None:
    cfg = make_cfg(
        consumer_name=payload["consumer_name"],
        block_ms=payload["block_ms"],
        job_lease_ttl_ms=payload["lease_ttl_ms"],
    )
    redis = redis_client(payload["redis_addr"], timeout=payload["block_ms"] / 1000.0 + 15.0)
    result = {"acks": [], "lease_busy": 0, "error": "", "consumer": payload["consumer_name"]}
    try:
        payload["go"].wait(timeout=180)
    except Exception as exc:
        result["error"] = f"go: {exc}"
        payload["queue"].put(result)
        return

    token_fn = None
    if payload["use_lease"]:
        from worker.pipeline.runner import build_job_lease_token
        from worker.queue.redis_stream import acquire_job_lease, release_job_lease

        token_fn = build_job_lease_token
    else:
        acquire_job_lease = None
        release_job_lease = None

    while not payload["stop"].is_set():
        try:
            message = read_one(redis, cfg)
        except Exception as exc:
            result["error"] = f"{type(exc).__name__}: {exc}"
            break
        if message is None:
            continue
        started = time.perf_counter()
        try:
            if payload["use_lease"]:
                token = token_fn(cfg, message)
                if not acquire_job_lease(redis, cfg, message.fields["job_id"], token):
                    result["lease_busy"] += 1
                    continue
                release_job_lease(redis, message.fields["job_id"], token)
            xack(redis, cfg, message.message_id)
        except Exception as exc:
            result["error"] = f"{type(exc).__name__}: {exc}"
            break
        service_ms = (time.perf_counter() - started) * 1000.0
        ack_ns = time.time_ns()
        result["acks"].append([message.message_id, ack_ns, service_ms])
        with payload["ack_count"].get_lock():
            payload["ack_count"].value += 1
            if payload["ack_count"].value >= payload["total"]:
                payload["last_ack_ns"].value = ack_ns
                payload["stop"].set()
    payload["queue"].put(result)


def _pending(redis) -> int:
    raw = redis.command("XPENDING", STREAM_KEY, GROUP_NAME)
    if not raw:
        return 0
    return int(raw[0])


def _run_once(consumers: int, messages: int, use_lease: bool, run_index: int) -> tuple[dict, HostObserver]:
    flushdb()
    run_id = uuid.uuid4().hex[:8]
    observer = HostObserver(active_workers=consumers)
    observer.__enter__()
    try:
        redis = redis_client()
        cfg = make_cfg(consumer_name="bench-prefill", block_ms=Config.block_ms)
        ensure_group(redis, cfg)
        stamps: dict[str, int] = {}
        prefill_started = time.perf_counter()
        for index in range(messages):
            enqueued_ns = time.time_ns()
            message_id = xadd(redis, STREAM_KEY, {"job_id": f"{run_id}-{index}", "retry_count": "0"})
            stamps[str(message_id)] = enqueued_ns
        prefill_s = time.perf_counter() - prefill_started
        summary = _drain(consumers, messages, use_lease, run_index, run_id, stamps, prefill_s)
        return summary, observer
    finally:
        observer.__exit__(None, None, None)


def _drain(consumers: int, messages: int, use_lease: bool, run_index: int, run_id: str, stamps: dict[str, int], prefill_s: float) -> dict:
    ctx = mp.get_context("spawn")
    go = ctx.Event()
    stop = ctx.Event()
    ack_count = ctx.Value("i", 0)
    last_ack_ns = ctx.Value("q", 0)
    queue: mp.Queue = ctx.Queue()
    processes = []
    for index in range(consumers):
        payload = {
            "redis_addr": REDIS_ADDR,
            "consumer_name": f"bench-c{index+1}",
            "block_ms": Config.block_ms,
            "lease_ttl_ms": Config.job_lease_ttl_ms,
            "use_lease": use_lease,
            "go": go,
            "stop": stop,
            "ack_count": ack_count,
            "last_ack_ns": last_ack_ns,
            "total": messages,
            "queue": queue,
        }
        proc = ctx.Process(target=_consumer, args=(payload,))
        proc.start()
        processes.append(proc)

    consume_start_ns = time.time_ns()
    go.set()
    deadline = time.time() + max(180.0, messages * 0.05 + 60.0)
    try:
        while time.time() < deadline and ack_count.value < messages:
            time.sleep(0.05)
    finally:
        stop.set()
        results = []
        collect_deadline = time.time() + Config.block_ms / 1000.0 + 30.0
        while len(results) < consumers and time.time() < collect_deadline:
            try:
                results.append(queue.get(timeout=2))
            except Exception:
                if all(proc.exitcode is not None for proc in processes):
                    break
        for proc in processes:
            proc.join(timeout=20)
            if proc.is_alive():
                proc.terminate()
                proc.join(timeout=10)

    acks = []
    errors = []
    lease_busy = 0
    for item in results:
        acks.extend(item.get("acks") or [])
        lease_busy += int(item.get("lease_busy") or 0)
        if item.get("error"):
            errors.append(item["error"])
    e2e = []
    service = []
    missing_stamp = 0
    for message_id, ack_ns, service_ms in acks:
        service.append(float(service_ms))
        stamp = stamps.get(message_id)
        if stamp is None:
            missing_stamp += 1
            continue
        e2e.append((int(ack_ns) - int(stamp)) / 1e6)
    drain_s = None
    if last_ack_ns.value:
        drain_s = (int(last_ack_ns.value) - consume_start_ns) / 1e9
    pending = None
    xlen = None
    try:
        pending = _pending(redis_client())
        xlen = int(redis_client().command("XLEN", STREAM_KEY))
    except Exception as exc:
        errors.append(f"verify: {exc}")
    ok = (
        not errors
        and len(acks) == messages
        and drain_s is not None
        and drain_s > 0
        and pending == 0
        and xlen == messages
        and missing_stamp == 0
    )
    summary = {
        "ok": ok,
        "error": "; ".join(errors),
        "consumers": consumers,
        "use_lease": use_lease,
        "messages": messages,
        "run_index": run_index,
        "run_id": run_id,
        "prefill_s": prefill_s,
        "drain_s": drain_s,
        "msgs_per_s": (messages / drain_s) if drain_s else None,
        "e2e_p50_ms": percentile(e2e, 50) if e2e else None,
        "e2e_p99_ms": percentile(e2e, 99) if e2e else None,
        "service_p50_ms": percentile(service, 50) if service else None,
        "service_p99_ms": percentile(service, 99) if service else None,
        "ack_count": len(acks),
        "pending": pending,
        "xlen": xlen,
        "lease_busy": lease_busy,
        "missing_stamp": missing_stamp,
        "block_ms": Config.block_ms,
        "xreadgroup": "XREADGROUP GROUP ai_workers <consumer> COUNT 1 BLOCK 5000 STREAMS news_comment_jobs >",
        "e2e_includes_prefill_backlog": True,
        "e2e_ms": e2e,
        "service_ms": service,
    }
    return summary


def execute_cell(consumers: int, messages: int, use_lease: bool, runs: int, tag: str, appendonly: str, baseline: dict, wait) -> dict:
    accepted = []
    discarded = []
    attempt = 0
    while len(accepted) < runs and attempt < attempt_budget(runs):
        attempt += 1
        label = "lease" if use_lease else "nolease"
        print(f"consume consumers={consumers} {label} target_run={len(accepted)+1} attempt={attempt}", flush=True)
        pre = wait(baseline)
        raw, observer = _run_once(consumers, messages, use_lease, len(accepted) + 1)
        observation = observer.report(baseline, pre)
        e2e = raw.pop("e2e_ms", [])
        service = raw.pop("service_ms", [])
        raw["interference"] = bool(observation.get("interference"))
        raw["interference_reasons"] = observation.get("interference_reasons") or []
        raw["observation_summary"] = {
            "during": observation.get("during_summary"),
            "foreign_processes_top": observation.get("foreign_processes_top"),
            "reasons": raw["interference_reasons"],
        }
        write_json(
            RESULTS / "raw" / f"consume-{tag}-c{consumers}-{label}-a{attempt}.json",
            {
                "section": "consume",
                "tag": tag,
                "appendonly": appendonly,
                "attempt": attempt,
                "summary": raw,
                "observation": observation,
                "e2e_ms": e2e,
                "service_ms": service,
            },
        )
        append_csv(
            {
                "section": "consume",
                "tag": tag,
                "appendonly": appendonly,
                "consumers": consumers,
                "lease": use_lease,
                "messages": messages,
                "run_index": raw.get("run_index"),
                "accepted": bool(raw.get("ok") and not raw["interference"]),
                "interference": raw["interference"],
                "msgs_per_s": raw.get("msgs_per_s"),
                "p50_ms": raw.get("e2e_p50_ms"),
                "p99_ms": raw.get("e2e_p99_ms"),
                "service_p50_ms": raw.get("service_p50_ms"),
                "service_p99_ms": raw.get("service_p99_ms"),
                "wall_s": raw.get("drain_s"),
                "errors": raw.get("error"),
                "ack_count": raw.get("ack_count"),
                "pending": raw.get("pending"),
                "load1_median": (observation.get("during_summary") or {}).get("load1_median"),
                "cpu_median": (observation.get("during_summary") or {}).get("cpu_median"),
                "notes": ";".join(raw["interference_reasons"]),
            }
        )
        if raw["interference"] or not raw.get("ok"):
            discarded.append(raw)
            print(
                f"consume discarded ok={raw.get('ok')} interference={raw['interference']} error={raw.get('error')} reasons={raw['interference_reasons']}",
                flush=True,
            )
            time.sleep(20)
            continue
        accepted.append(raw)
        print(
            f"consume ok c={consumers} {label} msgs/s={raw['msgs_per_s']:.2f} e2e_p50={raw['e2e_p50_ms']:.3f} e2e_p99={raw['e2e_p99_ms']:.3f} svc_p50={raw['service_p50_ms']:.3f}",
            flush=True,
        )
    med = {}
    if accepted:
        med = {
            "msgs_per_s": median([item["msgs_per_s"] for item in accepted]),
            "e2e_p50_ms": median([item["e2e_p50_ms"] for item in accepted]),
            "e2e_p99_ms": median([item["e2e_p99_ms"] for item in accepted]),
            "service_p50_ms": median([item["service_p50_ms"] for item in accepted]),
            "service_p99_ms": median([item["service_p99_ms"] for item in accepted]),
            "runs": len(accepted),
            "each_msgs_per_s": [item["msgs_per_s"] for item in accepted],
            "each_e2e_p50_ms": [item["e2e_p50_ms"] for item in accepted],
            "each_e2e_p99_ms": [item["e2e_p99_ms"] for item in accepted],
            "each_service_p50_ms": [item["service_p50_ms"] for item in accepted],
            "each_service_p99_ms": [item["service_p99_ms"] for item in accepted],
        }
    return {
        "consumers": consumers,
        "use_lease": use_lease,
        "messages": messages,
        "median": med,
        "accepted": accepted,
        "discarded": discarded,
    }


def run_matrix(messages: int, runs: int, consumers: list[int], tag: str, appendonly: str, baseline: dict, wait) -> dict:
    require_appendonly(appendonly)
    cells = []
    for use_lease in (False, True):
        for count in consumers:
            cells.append(execute_cell(count, messages, use_lease, runs, tag, appendonly, baseline, wait))
    payload = {
        "section": "consume",
        "tag": tag,
        "appendonly": appendonly,
        "client": "persistent",
        "client_note": "bench.persistent.PersistentRedisClient, one TCP per process; production RedisClient unchanged",
        "messages": messages,
        "runs_requested": runs,
        "consumers": consumers,
        "block_ms": Config.block_ms,
        "count": 1,
        "lease_commands": ["SET job:{id}:lease token NX PX <ttl>", "EVAL release"],
        "e2e_definition": "host time from just before XADD to just after XACK; stream is prefilled, so latency includes backlog wait",
        "service_definition": "time from XREADGROUP return through optional lease acquire/release to XACK return",
        "cells": cells,
    }
    write_json(RESULTS / f"consume-{tag}.json", payload)
    return payload
