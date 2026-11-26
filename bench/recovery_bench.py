from __future__ import annotations

import argparse
import subprocess
import sys
import threading
import time
import uuid
from collections import Counter
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from bench.common import (
    GROUP_NAME,
    REDIS_ADDR,
    RESULTS,
    STREAM_KEY,
    HostObserver,
    append_csv,
    attempt_budget,
    flushdb,
    make_cfg,
    redis_client,
    require_appendonly,
    write_json,
)
from worker.config import Config
from worker.queue.redis_stream import ensure_group, read_one, xack, xadd


def _pending_raw(redis):
    return redis.command("XPENDING", STREAM_KEY, GROUP_NAME)


def run_crash_reader(args: argparse.Namespace) -> int:
    cfg = make_cfg(
        consumer_name=args.consumer,
        block_ms=Config.block_ms,
        job_lease_ttl_ms=args.lease_ttl or Config.job_lease_ttl_ms,
    )
    redis = redis_client(args.redis, timeout=Config.block_ms / 1000.0 + 15.0)
    ensure_group(redis, cfg)
    token_fn = None
    acquire = None
    if args.lease_ttl:
        from worker.pipeline.runner import build_job_lease_token
        from worker.queue.redis_stream import acquire_job_lease

        token_fn = build_job_lease_token
        acquire = acquire_job_lease
    ids: list[str] = []
    first = None
    last = None
    for _ in range(args.count):
        message = read_one(redis, cfg)
        if message is None:
            print(f"READ_SHORT {len(ids)}", flush=True)
            return 2
        now = time.time_ns()
        if first is None:
            first = now
        last = now
        if acquire is not None:
            token = token_fn(cfg, message)
            if not acquire(redis, cfg, message.fields["job_id"], token):
                print(f"LEASE_FAIL {message.message_id}", flush=True)
                return 3
        ids.append(message.message_id)
    Path(args.id_file).write_text("\n".join(ids), encoding="utf-8")
    print(f"READ_DONE {len(ids)} {first} {last}", flush=True)
    time.sleep(3600)
    return 0


def _recover(cfg: Config, expected: int, use_lease: bool, deadline_s: float) -> dict:
    redis = redis_client(timeout=Config.block_ms / 1000.0 + 15.0)
    acked: list[str] = []
    reclaim_ids: list[str] = []
    new_ids: list[str] = []
    processed: list[str] = []
    lease_busy = 0
    first_claim_ns = None
    token_fn = None
    acquire = None
    release = None
    if use_lease:
        from worker.pipeline.runner import build_job_lease_token
        from worker.queue.redis_stream import acquire_job_lease, release_job_lease

        token_fn = build_job_lease_token
        acquire = acquire_job_lease
        release = release_job_lease
    deadline = time.perf_counter() + deadline_s
    while len(acked) < expected and time.perf_counter() < deadline:
        reclaimed = []
        try:
            from worker.queue.redis_stream import reclaim_pending

            reclaimed = reclaim_pending(redis, cfg)
        except Exception as exc:
            return {"error": f"reclaim: {exc}", "acked": acked, "reclaim_ids": reclaim_ids, "new_ids": new_ids, "processed": processed, "lease_busy": lease_busy, "first_claim_ns": first_claim_ns}
        if reclaimed:
            if first_claim_ns is None:
                first_claim_ns = time.time_ns()
            for message in reclaimed:
                reclaim_ids.append(message.message_id)
                if use_lease:
                    token = token_fn(cfg, message)
                    if not acquire(redis, cfg, message.fields["job_id"], token):
                        lease_busy += 1
                        continue
                    processed.append(message.fields["job_id"])
                    release(redis, message.fields["job_id"], token)
                xack(redis, cfg, message.message_id)
                acked.append(message.message_id)
                if len(acked) % 1000 == 0:
                    print(f"recovery acked {len(acked)}/{expected}", file=sys.stderr, flush=True)
            continue
        message = read_one(redis, cfg)
        if message is not None:
            new_ids.append(message.message_id)
            xack(redis, cfg, message.message_id)
            acked.append(message.message_id)
    return {
        "error": "",
        "acked": acked,
        "reclaim_ids": reclaim_ids,
        "new_ids": new_ids,
        "processed": processed,
        "lease_busy": lease_busy,
        "first_claim_ns": first_claim_ns,
    }


def _run_case(messages: int, min_idle_ms: int, use_lease: bool, lease_ttl_ms: int) -> dict:
    flushdb()
    run_id = uuid.uuid4().hex[:8]
    redis = redis_client()
    cfg = make_cfg(
        consumer_name="bench-recover",
        block_ms=Config.block_ms,
        reclaim_min_idle_ms=min_idle_ms,
        reclaim_batch_size=Config.reclaim_batch_size,
        job_lease_ttl_ms=lease_ttl_ms or Config.job_lease_ttl_ms,
    )
    ensure_group(redis, cfg)
    enqueued: list[str] = []
    enqueue_started = time.perf_counter()
    for index in range(messages):
        message_id = xadd(redis, STREAM_KEY, {"job_id": f"{run_id}-{index}", "retry_count": "0"})
        enqueued.append(str(message_id))
    enqueue_s = time.perf_counter() - enqueue_started

    id_file = RESULTS / "tmp" / f"read-ids-{run_id}.txt"
    id_file.parent.mkdir(parents=True, exist_ok=True)
    cmd = [
        sys.executable,
        "-u",
        str(Path(__file__).resolve()),
        "--role",
        "crash-reader",
        "--redis",
        REDIS_ADDR,
        "--consumer",
        "bench-crash",
        "--count",
        str(messages),
        "--id-file",
        str(id_file),
        "--lease-ttl",
        str(lease_ttl_ms if use_lease else 0),
    ]
    stderr_path = RESULTS / "tmp" / f"crash-{run_id}.stderr.txt"
    stderr_handle = stderr_path.open("w", encoding="utf-8")
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=stderr_handle, text=True)
    assert proc.stdout is not None
    read_started = time.perf_counter()
    box: dict[str, str] = {}

    def _read_line() -> None:
        assert proc.stdout is not None
        box["line"] = proc.stdout.readline()

    reader = threading.Thread(target=_read_line, daemon=True)
    reader.start()
    reader.join(max(120.0, messages * 0.2 + 60.0))
    line = box.get("line", "").strip()
    read_s = time.perf_counter() - read_started
    if not line:
        proc.kill()
        proc.wait(timeout=15)
        stderr_handle.close()
        stderr_tail = stderr_path.read_text(encoding="utf-8", errors="replace")[-1000:]
        return {
            "ok": False,
            "error": f"crash reader timeout after {read_s:.1f}s stderr={stderr_tail}",
            "messages": messages,
            "min_idle_ms": min_idle_ms,
            "use_lease": use_lease,
        }
    if not line.startswith("READ_DONE"):
        proc.kill()
        proc.wait(timeout=15)
        stderr_handle.close()
        return {
            "ok": False,
            "error": f"crash reader failed: {line} stderr={stderr_path.read_text(encoding='utf-8')[-1000:]}",
            "messages": messages,
            "min_idle_ms": min_idle_ms,
            "use_lease": use_lease,
        }
    parts = line.split()
    read_count = int(parts[1])
    first_ns = int(parts[2])
    last_ns = int(parts[3])
    kill_requested_ns = time.time_ns()
    proc.kill()
    proc.wait(timeout=15)
    crash_ns = time.time_ns()
    stderr_handle.close()
    read_ids = [item for item in id_file.read_text(encoding="utf-8").splitlines() if item]
    deadline_s = min_idle_ms / 1000.0 + (lease_ttl_ms / 1000.0 if use_lease else 0.0) + max(60.0, messages * 0.05) + 45.0
    recovered = _recover(cfg, messages, use_lease, deadline_s)
    done_ns = time.time_ns()
    if recovered.get("error"):
        return {
            "ok": False,
            "error": recovered["error"],
            "messages": messages,
            "min_idle_ms": min_idle_ms,
            "use_lease": use_lease,
            "read_count": read_count,
        }
    acked = recovered["acked"]
    pending_raw = _pending_raw(redis_client())
    pending = int(pending_raw[0]) if pending_raw else 0
    xlen = int(redis_client().command("XLEN", STREAM_KEY))
    delivery_counter = Counter(read_ids)
    delivery_counter.update(recovered["reclaim_ids"])
    delivery_counter.update(recovered["new_ids"])
    extra_deliveries = int(sum(count - 1 for count in delivery_counter.values()))
    processed = recovered["processed"]
    duplicate_processing = len(processed) - len(set(processed))
    no_loss = pending == 0 and len(acked) == messages and set(acked) == set(enqueued) == set(read_ids) and xlen == messages
    crash_to_done_ms = (done_ns - crash_ns) / 1e6
    crash_to_first_ms = ((recovered["first_claim_ns"] - crash_ns) / 1e6) if recovered["first_claim_ns"] else None
    age_first_ms = (crash_ns - first_ns) / 1e6
    age_last_ms = (crash_ns - last_ns) / 1e6
    ok = no_loss and read_count == messages and not recovered.get("error")
    if use_lease:
        ok = ok and duplicate_processing == 0 and len(processed) == messages
    summary = {
        "ok": ok,
        "error": "" if ok else "verification failed",
        "messages": messages,
        "min_idle_ms": min_idle_ms,
        "block_ms": Config.block_ms,
        "reclaim_batch_size": Config.reclaim_batch_size,
        "use_lease": use_lease,
        "lease_ttl_ms": lease_ttl_ms if use_lease else None,
        "enqueue_s": enqueue_s,
        "read_s": read_s,
        "read_count": read_count,
        "kill_delay_ms": (crash_ns - kill_requested_ns) / 1e6,
        "age_first_delivery_ms_at_crash": age_first_ms,
        "age_last_delivery_ms_at_crash": age_last_ms,
        "crash_to_first_claim_ms": crash_to_first_ms,
        "crash_to_done_ms": crash_to_done_ms,
        "ack_count": len(acked),
        "pending": pending,
        "pending_raw": pending_raw if isinstance(pending_raw, (int, str, type(None))) else str(pending_raw),
        "xlen": xlen,
        "no_loss": no_loss,
        "crash_deliveries": len(read_ids),
        "reclaim_deliveries": len(recovered["reclaim_ids"]),
        "unexpected_new": len(recovered["new_ids"]),
        "extra_deliveries": extra_deliveries,
        "max_deliveries_per_id": max(delivery_counter.values()) if delivery_counter else 0,
        "lease_busy": recovered["lease_busy"],
        "process_invocations": len(processed),
        "unique_processed": len(set(processed)),
        "duplicate_processing": duplicate_processing,
        "run_id": run_id,
    }
    try:
        id_file.unlink()
        stderr_path.unlink()
    except OSError:
        pass
    return summary


def execute_case(messages: int, min_idle_ms: int, use_lease: bool, lease_ttl_ms: int, repeats: int, tag: str, appendonly: str, baseline: dict, wait) -> dict:
    accepted = []
    discarded = []
    attempt = 0
    while len(accepted) < repeats and attempt < attempt_budget(repeats):
        attempt += 1
        print(
            f"recovery n={messages} min_idle={min_idle_ms} lease={use_lease} target_run={len(accepted)+1} attempt={attempt}",
            flush=True,
        )
        pre = wait(baseline)
        observer = HostObserver(active_workers=2)
        observer.__enter__()
        try:
            raw = _run_case(messages, min_idle_ms, use_lease, lease_ttl_ms)
        finally:
            observer.__exit__(None, None, None)
        observation = observer.report(baseline, pre)
        raw["interference"] = bool(observation.get("interference"))
        raw["interference_reasons"] = observation.get("interference_reasons") or []
        raw["observation_summary"] = {
            "during": observation.get("during_summary"),
            "foreign_processes_top": observation.get("foreign_processes_top"),
            "reasons": raw["interference_reasons"],
        }
        label = "lease" if use_lease else "plain"
        write_json(
            RESULTS / "raw" / f"recovery-{tag}-n{messages}-idle{min_idle_ms}-{label}-a{attempt}.json",
            {"section": "recovery", "tag": tag, "appendonly": appendonly, "attempt": attempt, "summary": raw, "observation": observation},
        )
        append_csv(
            {
                "section": "recovery",
                "tag": tag,
                "appendonly": appendonly,
                "lease": use_lease,
                "messages": messages,
                "min_idle_ms": min_idle_ms,
                "run_index": len(accepted) + 1,
                "accepted": bool(raw.get("ok") and not raw["interference"]),
                "interference": raw["interference"],
                "wall_s": (raw.get("crash_to_done_ms") or 0) / 1000.0,
                "errors": raw.get("error"),
                "ack_count": raw.get("ack_count"),
                "pending": raw.get("pending"),
                "extra_deliveries": raw.get("extra_deliveries"),
                "duplicate_processing": raw.get("duplicate_processing"),
                "crash_to_done_ms": raw.get("crash_to_done_ms"),
                "load1_median": (observation.get("during_summary") or {}).get("load1_median"),
                "cpu_median": (observation.get("during_summary") or {}).get("cpu_median"),
                "notes": ";".join(raw["interference_reasons"]),
            }
        )
        if raw["interference"] or not raw.get("ok"):
            discarded.append(raw)
            print(f"recovery discarded ok={raw.get('ok')} error={raw.get('error')} reasons={raw['interference_reasons']}", flush=True)
            time.sleep(20)
            continue
        accepted.append(raw)
        print(
            f"recovery ok n={messages} idle={min_idle_ms} crash_to_done_ms={raw['crash_to_done_ms']:.1f} extra={raw['extra_deliveries']} dup_proc={raw['duplicate_processing']} pending={raw['pending']}",
            flush=True,
        )
    return {
        "messages": messages,
        "min_idle_ms": min_idle_ms,
        "use_lease": use_lease,
        "lease_ttl_ms": lease_ttl_ms if use_lease else None,
        "accepted": accepted,
        "discarded": discarded,
    }


def run_matrix(tag: str, appendonly: str, baseline: dict, wait) -> dict:
    require_appendonly(appendonly)
    cases = []
    for messages in (100, 1000, 10000):
        repeats = 3 if messages <= 1000 else 1
        for min_idle in (Config.reclaim_min_idle_ms, 5000, 1000):
            cases.append(execute_case(messages, min_idle, False, 0, repeats, tag, appendonly, baseline, wait))
    cases.append(execute_case(100, 1000, True, 8000, 1, tag, appendonly, baseline, wait))
    payload = {
        "section": "recovery",
        "tag": tag,
        "appendonly": appendonly,
        "client": "persistent",
        "client_note": "bench.persistent.PersistentRedisClient, one TCP per process; production RedisClient unchanged",
        "project_reclaim_min_idle_ms": Config.reclaim_min_idle_ms,
        "project_reclaim_min_floor": 1000,
        "project_block_ms": Config.block_ms,
        "project_reclaim_batch_size": Config.reclaim_batch_size,
        "loop": "same as worker/main.py: reclaim_pending(); if empty, read_one() which BLOCKs block_ms",
        "crash": "child XREADGROUP COUNT 1 until N, no XACK, then TerminateProcess",
        "lease_case": "crash consumer acquire_job_lease and is killed without release; recovery follows process_job (skip XACK when lease is busy)",
        "cases": cases,
    }
    write_json(RESULTS / f"recovery-{tag}.json", payload)
    return payload


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--role", default="")
    parser.add_argument("--redis", default=REDIS_ADDR)
    parser.add_argument("--consumer", default="bench-crash")
    parser.add_argument("--count", type=int, default=0)
    parser.add_argument("--id-file", default="")
    parser.add_argument("--lease-ttl", type=int, default=0)
    args = parser.parse_args()
    if args.role == "crash-reader":
        raise SystemExit(run_crash_reader(args))
    raise SystemExit("recovery_bench.py is a worker entry; use python -m bench.run recovery")


if __name__ == "__main__":
    main()
