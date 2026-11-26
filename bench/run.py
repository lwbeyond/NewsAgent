from __future__ import annotations

import argparse
import multiprocessing as mp
import os
import sys
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from bench.common import (
    RESULTS,
    appendonly_mode,
    capture_baseline,
    collect_environment,
    flushdb,
    redis_client,
    wait_until_quiet,
    write_json,
)
from bench.consume_bench import run_matrix as run_consume
from bench.enqueue_bench import _run_once as enqueue_once
from bench.enqueue_bench import enqueue_like_gateway, run_matrix as run_enqueue
from bench.pipeline_bench import run_pipeline
from bench.recovery_bench import run_matrix as run_recovery
from worker.queue.redis_stream import hgetall


def _ints(text: str) -> list[int]:
    return [int(item) for item in text.split(",") if item.strip()]


def _baseline_and_wait():
    baseline = capture_baseline(10)
    write_json(RESULTS / "baseline-last.json", baseline)
    return baseline, wait_until_quiet


def cmd_env() -> None:
    payload = collect_environment()
    payload["appendonly_observed"] = appendonly_mode()
    write_json(RESULTS / "environment.json", payload)
    print(f"wrote {RESULTS / 'environment.json'}", flush=True)


def cmd_probe() -> None:
    from datetime import datetime, timezone

    flushdb()
    redis = redis_client()
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    message_id = enqueue_like_gateway(redis, "news_comment_jobs", "probe-job", "probe-client", now)
    job = hgetall(redis, "job:probe-job")
    missing = [key for key in ("job_id", "status", "retry_count", "client_id", "agent_mode") if key not in job]
    if missing or job.get("status") != "queued" or not message_id:
        raise SystemExit(f"probe enqueue mismatch missing={missing} status={job.get('status')} id={message_id}")
    print(f"probe sequence ok message_id={message_id}", flush=True)
    baseline, wait = _baseline_and_wait()
    pre = wait(baseline)
    raw, observer = enqueue_once(1, 1000, 1)
    observation = observer.report(baseline, pre) if observer is not None else {}
    latencies = raw.pop("latencies_ms", [])
    payload = {
        "kind": "probe",
        "not_a_reported_result": True,
        "sequence_ok": True,
        "message_id": message_id,
        "summary": raw,
        "latency_samples": len(latencies),
        "interference": observation.get("interference"),
        "interference_reasons": observation.get("interference_reasons"),
        "during": observation.get("during_summary"),
    }
    write_json(RESULTS / "probe.json", payload)
    print(
        f"probe msgs/s={raw.get('msgs_per_s')} p50={raw.get('p50_ms')} p99={raw.get('p99_ms')} ok={raw.get('ok')} error={raw.get('error')} interference={payload['interference']}",
        flush=True,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="NewsAgent Redis Streams bench")
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("env")
    sub.add_parser("probe")

    enqueue = sub.add_parser("enqueue")
    enqueue.add_argument("--messages", type=int, default=20000)
    enqueue.add_argument("--runs", type=int, default=3)
    enqueue.add_argument("--concurrency", default="1,8,32")
    enqueue.add_argument("--tag", required=True)
    enqueue.add_argument("--appendonly", required=True, choices=["yes", "no"])
    enqueue.add_argument("--client", default="persistent", choices=["project", "persistent"])

    consume = sub.add_parser("consume")
    consume.add_argument("--messages", type=int, default=10000)
    consume.add_argument("--runs", type=int, default=3)
    consume.add_argument("--consumers", default="1,2,4,8")
    consume.add_argument("--tag", required=True)
    consume.add_argument("--appendonly", required=True, choices=["yes", "no"])
    consume.add_argument("--client", default="persistent", choices=["persistent"])

    recovery = sub.add_parser("recovery")
    recovery.add_argument("--tag", required=True)
    recovery.add_argument("--appendonly", required=True, choices=["yes", "no"])
    recovery.add_argument("--client", default="persistent", choices=["persistent"])

    pipeline = sub.add_parser("pipeline")
    pipeline.add_argument("--tag", required=True)
    pipeline.add_argument("--appendonly", required=True, choices=["yes", "no"])
    pipeline.add_argument("--jobs", type=int, default=20)

    args = parser.parse_args()
    if args.cmd == "env":
        cmd_env()
        return
    if args.cmd == "probe":
        cmd_probe()
        return

    baseline, wait = _baseline_and_wait()
    if args.cmd == "enqueue":
        conc = _ints(args.concurrency)
        allow_large_project = os.environ.get("BENCH_ALLOW_LARGE_PROJECT") == "1" and sys.platform != "win32"
        if (
            args.client == "project"
            and not allow_large_project
            and (args.messages > 2500 or any(item > 2 for item in conc))
        ):
            raise SystemExit(
                "refusing project-client enqueue above 2500 messages or concurrency > 2; "
                "that path exhausts Windows ephemeral ports. "
                "BENCH_ALLOW_LARGE_PROJECT=1 is honored only off Windows."
            )
        payload = run_enqueue(
            args.messages, args.runs, conc, args.tag, args.appendonly, baseline, wait, args.client
        )
        if any(len(cell.get("accepted") or []) < args.runs for cell in payload["cells"]):
            raise SystemExit(2)
        return
    if args.cmd == "consume":
        run_consume(args.messages, args.runs, _ints(args.consumers), args.tag, args.appendonly, baseline, wait)
        return
    if args.cmd == "recovery":
        run_recovery(args.tag, args.appendonly, baseline, wait)
        return
    if args.cmd == "pipeline":
        result = run_pipeline(args.tag, args.appendonly, baseline, wait, larger_jobs=args.jobs)
        if result.get("interference"):
            print("pipeline interference, rerunning once", flush=True)
            time_mod = __import__("time")
            time_mod.sleep(20)
            baseline, wait = _baseline_and_wait()
            run_pipeline(args.tag + "-rerun", args.appendonly, baseline, wait, larger_jobs=args.jobs)
        return
    raise SystemExit(f"unknown command {args.cmd}")


if __name__ == "__main__":
    mp.freeze_support()
    import faulthandler

    fatal = RESULTS / "raw" / "fatal.log"
    fatal.parent.mkdir(parents=True, exist_ok=True)
    fatal_handle = open(fatal, "ab", buffering=0)
    faulthandler.enable(fatal_handle, all_threads=True)
    code = 0
    try:
        main()
    except SystemExit as exc:
        code = exc.code if isinstance(exc.code, int) else 1
        raise
    except BaseException:
        code = 1
        raise
    finally:
        try:
            (RESULTS / "raw" / "cell-exit.txt").write_text(str(code), encoding="utf-8")
        except OSError:
            pass
