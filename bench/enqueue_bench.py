from __future__ import annotations

import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

import multiprocessing as mp

from bench.common import (
    REDIS_ADDR,
    RESULTS,
    STREAM_KEY,
    HostObserver,
    append_csv,
    enqueue_like_gateway,
    flushdb,
    attempt_budget,
    median,
    aof_current_size,
    count_time_wait,
    open_client,
    redis_port,
    percentile,
    redis_client,
    require_appendonly,
    write_json,
)
def producer(payload: dict) -> None:
    redis = open_client(payload["client_kind"], payload["redis_addr"], timeout=30)
    result: dict = {
        "ok": False,
        "error": "",
        "latencies_ms": [],
        "count": 0,
        "retries": 0,
        "producer_id": payload["producer_id"],
        "started_ns": None,
        "finished_ns": None,
    }
    try:
        payload["barrier"].wait(timeout=180)
    except Exception as exc:
        result["error"] = f"barrier: {exc}"
        payload["queue"].put(result)
        return

    latencies: list[float] = []
    count = 0
    error = ""
    started_ns = time.time_ns()
    for index in range(payload["count"]):
        job_id = f"{payload['run_id']}-p{payload['producer_id']}-{index}"
        client_id = f"p{payload['producer_id']}"
        started = time.perf_counter()
        try:
            now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
            enqueue_like_gateway(redis, payload["stream_key"], job_id, client_id, now)
        except Exception as exc:
            error = f"{type(exc).__name__}: {exc}"
            break
        latencies.append((time.perf_counter() - started) * 1000.0)
        count += 1
        if payload["producer_id"] == 0 and count % 1000 == 0:
            print(
                f"enqueue progress {count}/{payload['count']} retries={redis.retry_count}",
                file=sys.stderr,
                flush=True,
            )
    result.update(
        {
            "ok": error == "",
            "error": error,
            "latencies_ms": latencies,
            "count": count,
            "retries": int(getattr(redis, "retry_count", 0)),
            "started_ns": started_ns,
            "finished_ns": time.time_ns(),
        }
    )
    payload["queue"].put(result)


def _run_once(concurrency: int, messages: int, run_index: int, client_kind: str = "project") -> tuple[dict, HostObserver | None]:
    flushdb()
    time_wait_before = count_time_wait(redis_port())
    run_id = uuid.uuid4().hex[:8]
    base, rem = divmod(messages, concurrency)
    counts = [base + (1 if index < rem else 0) for index in range(concurrency)]
    ctx = mp.get_context("spawn")
    barrier = ctx.Barrier(concurrency + 1)
    queue: mp.Queue = ctx.Queue()
    processes = []
    for producer_id, count in enumerate(counts):
        payload = {
            "redis_addr": REDIS_ADDR,
            "stream_key": STREAM_KEY,
            "run_id": run_id,
            "producer_id": producer_id,
            "count": count,
            "barrier": barrier,
            "queue": queue,
            "client_kind": client_kind,
        }
        proc = ctx.Process(target=producer, args=(payload,))
        proc.start()
        processes.append(proc)

    observer = HostObserver(active_workers=concurrency)
    observer.__enter__()
    try:
        barrier.wait(timeout=180)
        results = []
        # One cell must finish inside the lock budget. Port recycle for 20000
        # messages is about 18 minutes; 1300s leaves a little headroom.
        deadline = time.time() + 1300
        last_beat = 0.0
        while len(results) < concurrency and time.time() < deadline:
            try:
                results.append(queue.get(timeout=5))
            except Exception:
                if all(proc.exitcode is not None for proc in processes):
                    break
            now = time.time()
            if now - last_beat >= 15:
                last_beat = now
                codes = ",".join("." if proc.exitcode is None else str(proc.exitcode) for proc in processes)
                line = f"enqueue heartbeat collected={len(results)}/{concurrency} exit={codes}"
                print(line, flush=True)
                try:
                    (RESULTS / "raw" / "live-heartbeat.txt").write_text(
                        f"{time.strftime('%Y-%m-%dT%H:%M:%S')} {line}\n",
                        encoding="utf-8",
                    )
                except OSError:
                    pass
    except Exception as exc:
        for proc in processes:
            if proc.is_alive():
                proc.terminate()
        return (
            {
                "ok": False,
                "error": f"barrier_or_collect: {exc}",
                "concurrency": concurrency,
                "messages": messages,
                "run_index": run_index,
                "run_id": run_id,
            },
            observer,
        )
    finally:
        for proc in processes:
            proc.join(timeout=30)
            if proc.is_alive():
                proc.terminate()
                proc.join(timeout=10)
        observer.__exit__(None, None, None)

    error = ""
    latencies: list[float] = []
    total = 0
    retries = 0
    started = []
    finished = []
    for item in results:
        total += int(item.get("count") or 0)
        retries += int(item.get("retries") or 0)
        latencies.extend(item.get("latencies_ms") or [])
        if item.get("error"):
            error = str(item["error"])
        if item.get("started_ns") and item.get("finished_ns"):
            started.append(int(item["started_ns"]))
            finished.append(int(item["finished_ns"]))
    if len(results) < concurrency:
        error = (error + "; " if error else "") + f"collect_timeout results={len(results)}/{concurrency}"
    elapsed = ((max(finished) - min(started)) / 1e9) if started and finished else None
    xlen = None
    try:
        xlen = int(redis_client().command("XLEN", STREAM_KEY))
    except Exception as exc:
        error = error or f"xlen: {exc}"
    ok = error == "" and total == messages and xlen == messages and len(results) == concurrency and elapsed is not None
    summary = {
        "ok": ok,
        "error": error,
        "concurrency": concurrency,
        "messages": messages,
        "run_index": run_index,
        "run_id": run_id,
        "elapsed_s": elapsed,
        "count": total,
        "xlen": xlen,
        "retries": retries,
        "msgs_per_s": (total / elapsed) if elapsed else None,
        "p50_ms": percentile(latencies, 50) if latencies else None,
        "p99_ms": percentile(latencies, 99) if latencies else None,
        "producer_errors": [item.get("error") for item in results if item.get("error")],
        "latencies_ms": latencies,
        "client_kind": client_kind,
        "time_wait_before": time_wait_before,
        "time_wait_after": count_time_wait(redis_port()),
        "aof_current_size": aof_current_size(),
    }
    return summary, observer


def execute_cell(concurrency: int, messages: int, runs: int, tag: str, appendonly: str, baseline: dict, wait, client_kind: str) -> dict:
    accepted = []
    discarded = []
    attempt = 0
    while len(accepted) < runs and attempt < attempt_budget(runs):
        attempt += 1
        print(f"enqueue c={concurrency} target_run={len(accepted)+1} attempt={attempt}", flush=True)
        if client_kind == "project":
            from bench.common import wait_for_time_wait

            wait_for_time_wait(port=None, ceiling=1500)
        pre = wait(baseline)
        raw, observer = _run_once(concurrency, messages, len(accepted) + 1, client_kind)
        observation = observer.report(baseline, pre) if observer is not None else {
            "interference": False,
            "interference_reasons": ["observer_missing"],
            "during_summary": {},
            "foreign_processes_top": [],
        }
        latencies = raw.pop("latencies_ms", [])
        raw["interference"] = bool(observation.get("interference"))
        raw["interference_reasons"] = observation.get("interference_reasons") or []
        raw["observation_summary"] = {
            "during": observation.get("during_summary"),
            "foreign_processes_top": observation.get("foreign_processes_top"),
            "reasons": raw["interference_reasons"],
        }
        record = {
            "section": "enqueue",
            "tag": tag,
            "appendonly": appendonly,
            "attempt": attempt,
            "summary": raw,
            "observation": observation,
            "latencies_ms": latencies,
        }
        write_json(RESULTS / "raw" / f"enqueue-{tag}-c{concurrency}-a{attempt}.json", record)
        append_csv(
            {
                "section": "enqueue",
                "tag": tag,
                "appendonly": appendonly,
                "concurrency": concurrency,
                "messages": messages,
                "run_index": raw.get("run_index"),
                "accepted": bool(raw.get("ok") and not raw["interference"]),
                "interference": raw["interference"],
                "msgs_per_s": raw.get("msgs_per_s"),
                "p50_ms": raw.get("p50_ms"),
                "p99_ms": raw.get("p99_ms"),
                "wall_s": raw.get("elapsed_s"),
                "errors": raw.get("error"),
                "retries": raw.get("retries"),
                "load1_median": (observation.get("during_summary") or {}).get("load1_median"),
                "cpu_median": (observation.get("during_summary") or {}).get("cpu_median"),
                "notes": ";".join(raw["interference_reasons"])
                + f";client={client_kind};tw_before={raw.get('time_wait_before')};tw_after={raw.get('time_wait_after')}",
            }
        )
        if raw["interference"] or not raw.get("ok"):
            discarded.append(raw)
            print(
                f"enqueue discarded ok={raw.get('ok')} interference={raw['interference']} error={raw.get('error')} reasons={raw['interference_reasons']}",
                flush=True,
            )
            time.sleep(20)
            continue
        accepted.append(raw)
        print(
            f"enqueue ok c={concurrency} client={client_kind} msgs/s={raw['msgs_per_s']:.2f} p50={raw['p50_ms']:.3f} p99={raw['p99_ms']:.3f} retries={raw['retries']} tw={raw.get('time_wait_before')}->{raw.get('time_wait_after')}",
            flush=True,
        )
    med = {}
    if accepted:
        med = {
            "msgs_per_s": median([item["msgs_per_s"] for item in accepted]),
            "p50_ms": median([item["p50_ms"] for item in accepted]),
            "p99_ms": median([item["p99_ms"] for item in accepted]),
            "runs": len(accepted),
            "each_msgs_per_s": [item["msgs_per_s"] for item in accepted],
            "each_p50_ms": [item["p50_ms"] for item in accepted],
            "each_p99_ms": [item["p99_ms"] for item in accepted],
        }
    return {
        "concurrency": concurrency,
        "messages": messages,
        "median": med,
        "accepted": accepted,
        "discarded": discarded,
    }


def run_matrix(messages: int, runs: int, concurrency: list[int], tag: str, appendonly: str, baseline: dict, wait, client_kind: str = "persistent") -> dict:
    require_appendonly(appendonly)
    if client_kind == "project":
        from bench.common import wait_for_time_wait

        wait_for_time_wait(ceiling=800)
    cells = [execute_cell(value, messages, runs, tag, appendonly, baseline, wait, client_kind) for value in concurrency]
    payload = {
        "section": "enqueue",
        "tag": tag,
        "appendonly": appendonly,
        "client_kind": client_kind,
        "client_note": (
            "worker.queue.redis_stream.RedisClient opens one TCP per command"
            if client_kind == "project"
            else "bench.persistent.PersistentRedisClient reuses one TCP per process; TCP_NODELAY; production client unchanged"
        ),
        "messages": messages,
        "runs_requested": runs,
        "concurrency": concurrency,
        "command_sequence": [
            "HSET job:{id}",
            "LPUSH jobs:recent",
            "LTRIM jobs:recent 0 99",
            "LPUSH jobs:recent:client:{client}",
            "LTRIM jobs:recent:client:{client} 0 49",
            "XADD job:{id}:events",
            "XADD news_comment_jobs",
        ],
        "client": client_kind,
        "percentile": "nearest-rank ceil(p/100*n)",
        "cells": cells,
    }
    write_json(RESULTS / f"enqueue-{tag}.json", payload)
    return payload
