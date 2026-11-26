from __future__ import annotations

import csv
import ctypes
import json
import math
import os
import subprocess
import sys
import threading
import time
from ctypes import wintypes
from dataclasses import replace
from pathlib import Path
from typing import Any, Callable

from worker.config import Config
from worker.queue.redis_stream import RedisClient, RedisConnectionError, hset, xadd

REPO = Path(__file__).resolve().parents[1]
RESULTS = REPO / "bench" / "results"
REDIS_ADDR = os.environ.get("BENCH_REDIS_ADDR", "127.0.0.1:6390")
STREAM_KEY = "news_comment_jobs"


def redis_port(addr: str = REDIS_ADDR) -> int:
    return int(addr.rsplit(":", 1)[1])
GROUP_NAME = "ai_workers"
CONTAINER = "newsagent-bench-redis"

# Interference is not "our own load raised loadavg". A group is rerun when the
# machine was already busy before the load started, another Docker container
# got hot, a non-bench process took a large CPU slice, or WSL loadavg during
# the run exceeded a ceiling that includes this group's own worker count.
CPU_MARGIN_POINTS = 15.0
LOAD_MARGIN = 1.5
CONTAINER_CPU_LIMIT = 30.0
FOREIGN_CPU_SECONDS = 8.0
FOREIGN_CPU_WALL_FRACTION = 0.25
LOAD_SLACK = 4.0


def attempt_budget(runs: int) -> int:
    """Accepted runs required, plus discarded retries.

    BENCH_EXTRA_ATTEMPTS=0 keeps a single try inside one lock hold.
    The driver retries a failed cell only after releasing the lock.
    """
    raw = os.environ.get("BENCH_EXTRA_ATTEMPTS", "2")
    try:
        extra = max(0, int(raw))
    except ValueError:
        extra = 2
    return runs + extra

INFRA_PROCESS_NAMES = {
    "system",
    "idle",
    "registry",
    "secure system",
    "memory compression",
    "csrss",
    "smss",
    "wininit",
    "services",
    "lsass",
    "svchost",
    "dwm",
    "fontdrvhost",
    "sihost",
    "ctfmon",
    "explorer",
    "shellexperiencehost",
    "startmenuexperiencehost",
    "searchhost",
    "searchindexer",
    "runtimebroker",
    "taskhostw",
    "conhost",
    "dllhost",
    "wmiprvse",
    "audiodg",
    "spoolsv",
    "securityhealthservice",
    "msmpeng",
    "nissrv",
    "tiworker",
    "trustedinstaller",
    "mousocoreworker",
    "applicationframehost",
    "textinputhost",
    "lockapp",
    "systemsettings",
    "comppkgsrv",
    "backgroundtaskhost",
    "smartscreen",
    "phoneexperiencehost",
    "widgetservice",
    "widgets",
    "docker desktop",
    "com.docker.backend",
    "com.docker.backend.exe",
    "com.docker.build",
    "docker",
    "dockerd",
    "vmmem",
    "vmmemwsl",
    "wsl",
    "wslhost",
    "wslservice",
    "wslrelay",
}


class FILETIME(ctypes.Structure):
    _fields_ = [
        ("dwLowDateTime", wintypes.DWORD),
        ("dwHighDateTime", wintypes.DWORD),
    ]


def assert_bench_redis(addr: str = REDIS_ADDR) -> None:
    allowed = {
        "127.0.0.1:6390",
        "127.0.0.1:6379",
        "newsagent-bench-redis:6379",
        "newsagent-bench-redis-linux:6379",
    }
    if addr not in allowed and not addr.endswith(":6390"):
        raise SystemExit(f"refusing to touch non-bench redis at {addr}")


def open_client(kind: str, addr: str = REDIS_ADDR, timeout: float = 30.0):
    """kind=project is worker.queue.redis_stream.RedisClient (new TCP per command).

    kind=persistent is bench.persistent.PersistentRedisClient (one TCP per process).
    Neither path retries a command: a retry could repeat an XADD, and retrying
    WinError 10048 only stretches a port-exhausted run.
    """
    assert_bench_redis(addr)
    if kind == "project":
        client = RedisClient(addr, timeout=timeout)
        client.retry_count = 0
        client.bench_client = "project"
        return client
    if kind == "persistent":
        from bench.persistent import PersistentRedisClient

        return PersistentRedisClient(addr, timeout=timeout)
    raise SystemExit(f"unknown redis client kind {kind}")


def redis_client(addr: str = REDIS_ADDR, timeout: float = 30.0):
    """Harness client for flush, XLEN, and consume/recovery. One TCP, no retry."""
    return open_client("persistent", addr, timeout=timeout)


def count_time_wait(port: int | None = 6390) -> int | None:
    """TCP sockets in TIME_WAIT.

    port set: foreign port must match (local ports such as 63900 do not).
    port None: every TIME_WAIT socket. Ephemeral ports are a single pool.
    """
    try:
        if os.name == "nt":
            completed = subprocess.run(
                ["netstat", "-ano", "-p", "tcp"],
                capture_output=True,
                text=True,
                encoding="oem",
                errors="replace",
                timeout=40,
                check=False,
            )
            count = 0
            for line in (completed.stdout or "").splitlines():
                parts = line.split()
                if len(parts) < 4 or parts[0] != "TCP" or parts[3] != "TIME_WAIT":
                    continue
                if port is None:
                    count += 1
                    continue
                foreign = parts[2]
                host, _, foreign_port = foreign.rpartition(":")
                if host and foreign_port == str(port):
                    count += 1
            return count
        count = 0
        for name in ("/proc/net/tcp", "/proc/net/tcp6"):
            path = Path(name)
            if not path.exists():
                continue
            for index, line in enumerate(path.read_text(encoding="utf-8", errors="replace").splitlines()):
                if index == 0:
                    continue
                cols = line.split()
                if len(cols) < 4 or cols[3] != "06":
                    continue
                remote = cols[2]
                if port is None:
                    count += 1
                    continue
                _addr, _sep, hex_port = remote.rpartition(":")
                try:
                    if int(hex_port, 16) == port:
                        count += 1
                except ValueError:
                    continue
        return count
    except (OSError, subprocess.TimeoutExpired):
        return None


def wait_for_time_wait(port: int | None = None, ceiling: int = 1500, max_wait_s: float = 180.0) -> int | None:
    """Used before a new-connection run so TIME_WAIT from the previous run can drain."""
    env_max = os.environ.get("BENCH_TIME_WAIT_MAX_S")
    if env_max:
        max_wait_s = float(env_max)
    latest = count_time_wait(port)
    deadline = time.perf_counter() + max_wait_s
    while latest is not None and latest > ceiling and time.perf_counter() < deadline:
        print(f"time_wait port={port} count={latest} above {ceiling}, sleeping 5s", flush=True)
        time.sleep(5)
        latest = count_time_wait(port)
    print(f"time_wait port={port} count={latest}", flush=True)
    return latest


def aof_current_size(addr: str = REDIS_ADDR) -> int | None:
    try:
        raw = redis_client(addr, timeout=10).command("INFO", "persistence")
    except Exception:
        return None
    for line in str(raw).splitlines():
        if line.startswith("aof_current_size:"):
            try:
                return int(line.split(":", 1)[1])
            except ValueError:
                return None
    return None


def make_cfg(**overrides: Any) -> Config:
    return replace(Config(), redis_addr=REDIS_ADDR, stream_key=STREAM_KEY, group_name=GROUP_NAME, **overrides)


def flushdb(addr: str = REDIS_ADDR) -> None:
    redis_client(addr).command("FLUSHDB")


def appendonly_mode(addr: str = REDIS_ADDR) -> str:
    raw = redis_client(addr, timeout=10).command("CONFIG", "GET", "appendonly")
    if isinstance(raw, list) and len(raw) >= 2:
        return str(raw[1])
    return str(raw)


def require_appendonly(expected: str, addr: str = REDIS_ADDR) -> str:
    mode = appendonly_mode(addr)
    if mode != expected:
        raise SystemExit(f"appendonly is {mode}, expected {expected}")
    return mode


def enqueue_like_gateway(redis: RedisClient, stream_key: str, job_id: str, client_id: str, now: str) -> str:
    """Replay gateway saveAndEnqueue Redis commands from handlers_jobs.go.

    HSET job hash, LPUSH/LTRIM recent lists (global and per client), XADD the
    per-job event stream, then XADD the job stream. Each call uses the project
    client, which opens a new TCP connection per command.
    """
    hset(
        redis,
        f"job:{job_id}",
        {
            "job_id": job_id,
            "status": "queued",
            "retry_count": "0",
            "url": "",
            "title": "bench",
            "text": "bench payload",
            "image_urls": "[]",
            "style": "skill_contract",
            "agent_mode": "mock",
            "client_id": client_id,
            "enable_rag": "false",
            "enable_reddit": "false",
            "enable_exact_cache": "false",
            "enable_semantic_cache": "false",
            "generate_images": "false",
            "created_at": now,
            "updated_at": now,
        },
    )
    redis.command("LPUSH", "jobs:recent", job_id)
    redis.command("LTRIM", "jobs:recent", "0", "99")
    client_key = f"jobs:recent:client:{client_id}"
    redis.command("LPUSH", client_key, job_id)
    redis.command("LTRIM", client_key, "0", "49")
    xadd(
        redis,
        f"job:{job_id}:events",
        {
            "job_id": job_id,
            "status": "queued",
            "timestamp": now,
            "source": "gateway",
        },
    )
    return xadd(redis, stream_key, {"job_id": job_id, "retry_count": "0"})


def percentile(values: list[float], pct: float) -> float:
    if not values:
        raise ValueError("empty sample")
    ordered = sorted(values)
    rank = math.ceil((pct / 100.0) * len(ordered))
    index = min(len(ordered) - 1, max(0, rank - 1))
    return float(ordered[index])


def median(values: list[float]) -> float:
    ordered = sorted(values)
    count = len(ordered)
    if count == 0:
        raise ValueError("empty sample")
    mid = count // 2
    if count % 2 == 1:
        return float(ordered[mid])
    return float((ordered[mid - 1] + ordered[mid]) / 2.0)


def _filetime_to_int(value: FILETIME) -> int:
    return (int(value.dwHighDateTime) << 32) + int(value.dwLowDateTime)


def system_times() -> tuple[int, int, int]:
    if os.name != "nt":
        parts = Path("/proc/stat").read_text(encoding="utf-8").splitlines()[0].split()
        nums = [int(item) for item in parts[1:8]]
        user = nums[0] + nums[1]
        idle = nums[3]
        system = nums[2] + nums[4] + nums[5] + nums[6]
        nonidle = user + system
        return idle, idle + nonidle, 0
    idle, kernel, user = FILETIME(), FILETIME(), FILETIME()
    ok = ctypes.windll.kernel32.GetSystemTimes(
        ctypes.byref(idle), ctypes.byref(kernel), ctypes.byref(user)
    )
    if not ok:
        raise OSError("GetSystemTimes failed")
    return _filetime_to_int(idle), _filetime_to_int(kernel), _filetime_to_int(user)


def cpu_percent(previous: tuple[int, int, int], current: tuple[int, int, int]) -> float:
    idle = current[0] - previous[0]
    kernel = current[1] - previous[1]
    user = current[2] - previous[2]
    total = kernel + user
    if total <= 0:
        return 0.0
    busy = (kernel - idle) + user
    return 100.0 * busy / total


def read_loadavg() -> dict[str, Any] | None:
    proc_load = Path("/proc/loadavg")
    if proc_load.exists():
        raw = proc_load.read_text(encoding="utf-8").strip()
        parts = raw.split()
        if len(parts) >= 3:
            try:
                return {"1": float(parts[0]), "5": float(parts[1]), "15": float(parts[2]), "raw": raw, "source": "/proc/loadavg"}
            except ValueError:
                pass
    attempts = [
        (["wsl.exe", "-e", "cat", "/proc/loadavg"], "wsl:/proc/loadavg"),
        (["docker", "exec", CONTAINER, "cat", "/proc/loadavg"], "docker:/proc/loadavg"),
    ]
    for cmd, source in attempts:
        try:
            completed = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=15,
                check=False,
            )
        except (OSError, subprocess.TimeoutExpired):
            continue
        raw = (completed.stdout or "").strip()
        parts = raw.split()
        if completed.returncode == 0 and len(parts) >= 3:
            try:
                return {
                    "1": float(parts[0]),
                    "5": float(parts[1]),
                    "15": float(parts[2]),
                    "raw": raw,
                    "source": source,
                }
            except ValueError:
                continue
    return None


def docker_stats() -> list[dict[str, Any]]:
    try:
        completed = subprocess.run(
            ["docker", "stats", "--no-stream", "--format", "{{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}"],
            capture_output=True,
            text=True,
            timeout=20,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return []
    rows = []
    for line in (completed.stdout or "").splitlines():
        parts = line.split("\t")
        if len(parts) < 2:
            continue
        cpu_text = parts[1].strip().rstrip("%")
        try:
            cpu = float(cpu_text)
        except ValueError:
            cpu = None
        rows.append({"name": parts[0].strip(), "cpu_percent": cpu, "mem": parts[2].strip() if len(parts) > 2 else ""})
    return rows


def _process_snapshot() -> list[dict[str, Any]]:
    if os.name != "nt":
        return []
    script = (
        "Get-CimInstance Win32_Process | "
        "Select-Object ProcessId, ParentProcessId, Name, UserModeTime, KernelModeTime | "
        "ConvertTo-Json -Compress"
    )
    completed = subprocess.run(
        ["powershell", "-NoProfile", "-Command", script],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    text = (completed.stdout or "").strip()
    if not text:
        return []
    try:
        payload = json.loads(text)
    except json.JSONDecodeError:
        return []
    if isinstance(payload, dict):
        payload = [payload]
    rows = []
    for item in payload:
        try:
            user = int(item.get("UserModeTime") or 0)
            kernel = int(item.get("KernelModeTime") or 0)
            rows.append(
                {
                    "pid": int(item["ProcessId"]),
                    "ppid": int(item.get("ParentProcessId") or 0),
                    "name": str(item.get("Name") or ""),
                    "cpu_100ns": user + kernel,
                }
            )
        except (KeyError, TypeError, ValueError):
            continue
    return rows


def _descendant_pids(snapshot: list[dict[str, Any]], root_pid: int) -> set[int]:
    children: dict[int, list[int]] = {}
    for row in snapshot:
        children.setdefault(row["ppid"], []).append(row["pid"])
    seen = {root_pid}
    stack = [root_pid]
    while stack:
        current = stack.pop()
        for child in children.get(current, []):
            if child not in seen:
                seen.add(child)
                stack.append(child)
    return seen


def _summarize_window(samples: list[dict[str, Any]]) -> dict[str, Any]:
    cpus = [float(item["cpu_percent"]) for item in samples if item.get("cpu_percent") is not None]
    loads = [float(item["loadavg"]["1"]) for item in samples if item.get("loadavg")]
    container_max: dict[str, float] = {}
    for item in samples:
        for row in item.get("containers") or []:
            if row.get("cpu_percent") is None:
                continue
            name = row["name"]
            container_max[name] = max(container_max.get(name, 0.0), float(row["cpu_percent"]))
    return {
        "samples": len(samples),
        "cpu_median": median(cpus) if cpus else None,
        "cpu_max": max(cpus) if cpus else None,
        "load1_median": median(loads) if loads else None,
        "load1_max": max(loads) if loads else None,
        "loadavg_source": next((item["loadavg"]["source"] for item in samples if item.get("loadavg")), None),
        "container_max": container_max,
    }


class HostObserver:
    """Sample WSL /proc/loadavg, Windows host CPU, and docker stats while a run is in flight."""

    def __init__(self, active_workers: int) -> None:
        self.active_workers = active_workers
        self.samples: list[dict[str, Any]] = []
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._proc_start: list[dict[str, Any]] = []
        self.wall_s = 0.0
        self._started = 0.0

    def __enter__(self) -> "HostObserver":
        self._proc_start = _process_snapshot()
        self._started = time.perf_counter()
        self._thread = threading.Thread(target=self._loop, name="bench-host-observer", daemon=True)
        self._thread.start()
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=20)
        self.wall_s = time.perf_counter() - self._started

    def _loop(self) -> None:
        previous = system_times()
        while not self._stop.wait(3.0):
            current = system_times()
            try:
                cpu = cpu_percent(previous, current)
            except OSError:
                cpu = None
            previous = current
            self.samples.append(
                {
                    "t_unix": time.time(),
                    "cpu_percent": cpu,
                    "loadavg": read_loadavg(),
                    "containers": docker_stats(),
                }
            )

    def report(self, baseline: dict[str, Any], pre: dict[str, Any]) -> dict[str, Any]:
        during = _summarize_window(self.samples)
        end_snapshot = _process_snapshot()
        own = _descendant_pids(end_snapshot, os.getpid())
        start_cpu = {row["pid"]: row["cpu_100ns"] for row in self._proc_start}
        foreign = []
        for row in end_snapshot:
            if row["pid"] in own:
                continue
            if row["name"].lower() in INFRA_PROCESS_NAMES:
                continue
            delta_100ns = row["cpu_100ns"] - start_cpu.get(row["pid"], 0)
            if delta_100ns <= 0:
                continue
            cpu_seconds = delta_100ns / 10_000_000.0
            if cpu_seconds < 1.0:
                continue
            foreign.append({"pid": row["pid"], "name": row["name"], "cpu_seconds": round(cpu_seconds, 3)})
        foreign.sort(key=lambda item: item["cpu_seconds"], reverse=True)
        reasons = judge_interference(baseline, pre, during, foreign[:8], self.wall_s, self.active_workers)
        return {
            "baseline": baseline,
            "pre": pre,
            "during_summary": during,
            "during_samples": self.samples,
            "foreign_processes_top": foreign[:8],
            "wall_s": self.wall_s,
            "active_workers": self.active_workers,
            "interference": bool(reasons),
            "interference_reasons": reasons,
        }


COMPETITOR_NAMES = {
    "python",
    "python.exe",
    "node",
    "node.exe",
    "go",
    "go.exe",
    "wrk",
    "wrk.exe",
    "java",
    "java.exe",
    "php",
    "php.exe",
    "mysql",
    "mysqld",
    "redis-server",
    "redis-server.exe",
    "locust",
    "k6",
    "hey",
    "vegeta",
    "pytest",
    "pytest.exe",
}


def judge_interference(
    baseline: dict[str, Any],
    pre: dict[str, Any],
    during: dict[str, Any],
    foreign: list[dict[str, Any]],
    wall_s: float,
    active_workers: int,
) -> list[str]:
    reasons: list[str] = []
    base_cpu = baseline.get("cpu_median")
    pre_cpu = pre.get("cpu_median")
    if base_cpu is not None and pre_cpu is not None and pre_cpu > base_cpu + CPU_MARGIN_POINTS:
        reasons.append(f"pre_cpu {pre_cpu:.1f} > baseline {base_cpu:.1f}+{CPU_MARGIN_POINTS}")
    base_load = baseline.get("load1_median")
    pre_load = pre.get("load1_median")
    if base_load is not None and pre_load is not None and pre_load > base_load + LOAD_MARGIN:
        reasons.append(f"pre_loadavg {pre_load:.2f} > baseline {base_load:.2f}+{LOAD_MARGIN}")
    for name, cpu in (during.get("container_max") or {}).items():
        if name != CONTAINER and cpu is not None and float(cpu) >= CONTAINER_CPU_LIMIT:
            reasons.append(f"container {name} cpu {cpu:.1f}%")
    threshold = max(FOREIGN_CPU_SECONDS, FOREIGN_CPU_WALL_FRACTION * max(wall_s, 0.1))
    for proc in foreign:
        if proc["name"].lower() not in COMPETITOR_NAMES:
            continue
        if proc["cpu_seconds"] >= threshold:
            reasons.append(f"process {proc['name']} pid {proc['pid']} cpu_s {proc['cpu_seconds']}")
    load_median = during.get("load1_median")
    if base_load is not None and load_median is not None:
        ceiling = base_load + max(1, active_workers) + LOAD_SLACK
        if load_median > ceiling:
            reasons.append(
                f"during_loadavg {load_median:.2f} > ceiling {ceiling:.2f} (baseline+workers+{LOAD_SLACK})"
            )
    return reasons


def sample_window(seconds: float) -> dict[str, Any]:
    samples: list[dict[str, Any]] = []
    previous = system_times()
    deadline = time.perf_counter() + seconds
    while time.perf_counter() < deadline:
        time.sleep(2.0)
        current = system_times()
        try:
            cpu = cpu_percent(previous, current)
        except OSError:
            cpu = None
        previous = current
        samples.append({"t_unix": time.time(), "cpu_percent": cpu, "loadavg": read_loadavg(), "containers": docker_stats()})
    summary = _summarize_window(samples)
    summary["raw_samples"] = samples
    return summary


def capture_baseline(seconds: float = 10.0) -> dict[str, Any]:
    """Wait until WSL loadavg and host CPU look idle, then sample that window.

    The 1-minute loadavg decays slowly after another bench releases the lock.
    Capturing immediately would treat that tail as the idle baseline.
    """
    print("waiting for an idle window before the baseline sample", flush=True)
    latest = sample_window(seconds)
    for _ in range(18):
        load = latest.get("load1_median")
        cpu = latest.get("cpu_median")
        hot = [
            name
            for name, value in (latest.get("container_max") or {}).items()
            if name != CONTAINER and value is not None and value >= CONTAINER_CPU_LIMIT
        ]
        idle = load is not None and load < 2.0 and (cpu is None or cpu < 25.0) and not hot
        print(
            f"idle-check load1={load} cpu={cpu} hot={hot} accepted={idle}",
            flush=True,
        )
        if idle:
            return latest
        time.sleep(10)
        latest = sample_window(seconds)
    print("idle wait expired; using the latest window as baseline", flush=True)
    return latest


def wait_until_quiet(baseline: dict[str, Any], max_wait_s: float = 120.0) -> dict[str, Any]:
    started = time.perf_counter()
    latest = sample_window(8.0)
    while True:
        reasons = []
        base_cpu = baseline.get("cpu_median")
        pre_cpu = latest.get("cpu_median")
        base_load = baseline.get("load1_median")
        pre_load = latest.get("load1_median")
        if base_cpu is not None and pre_cpu is not None and pre_cpu > base_cpu + CPU_MARGIN_POINTS:
            reasons.append("cpu")
        if base_load is not None and pre_load is not None and pre_load > base_load + LOAD_MARGIN:
            reasons.append("loadavg")
        containers = latest.get("container_max") or {}
        hot = [name for name, cpu in containers.items() if name != CONTAINER and cpu is not None and cpu >= CONTAINER_CPU_LIMIT]
        if hot:
            reasons.append("container")
        if not reasons:
            return latest
        if time.perf_counter() - started > max_wait_s:
            print(f"quiet wait expired: {reasons}", flush=True)
            return latest
        print(f"host not quiet ({reasons}), sleeping 15s", flush=True)
        time.sleep(15.0)
        latest = sample_window(8.0)


def write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


CSV_FIELDS = [
    "section",
    "tag",
    "appendonly",
    "concurrency",
    "consumers",
    "lease",
    "messages",
    "min_idle_ms",
    "run_index",
    "accepted",
    "interference",
    "msgs_per_s",
    "p50_ms",
    "p99_ms",
    "service_p50_ms",
    "service_p99_ms",
    "wall_s",
    "errors",
    "retries",
    "ack_count",
    "pending",
    "extra_deliveries",
    "duplicate_processing",
    "crash_to_done_ms",
    "load1_median",
    "cpu_median",
    "notes",
]


def append_csv(row: dict[str, Any]) -> None:
    RESULTS.mkdir(parents=True, exist_ok=True)
    path = RESULTS / "runs.csv"
    exists = path.exists()
    with path.open("a", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=CSV_FIELDS, extrasaction="ignore")
        if not exists:
            writer.writeheader()
        writer.writerow({key: row.get(key, "") for key in CSV_FIELDS})


def collect_environment() -> dict[str, Any]:
    def run(cmd: list[str], timeout: int = 30) -> str:
        try:
            completed = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, check=False)
        except (OSError, subprocess.TimeoutExpired) as exc:
            return f"error: {exc}"
        return ((completed.stdout or "") + (completed.stderr or "")).strip()

    info = redis_client(timeout=10).command("INFO", "server")
    persistence = redis_client(timeout=10).command("INFO", "persistence")
    memory = redis_client(timeout=10).command("INFO", "memory")
    parsed = {}
    for blob in (info, persistence, memory):
        if not isinstance(blob, str):
            continue
        for line in blob.splitlines():
            if not line or line.startswith("#") or ":" not in line:
                continue
            key, value = line.split(":", 1)
            if key in {
                "redis_version",
                "redis_mode",
                "os",
                "process_id",
                "tcp_port",
                "aof_enabled",
                "aof_current_size",
                "appendonly",
                "used_memory",
                "used_memory_human",
                "maxmemory",
            }:
                parsed[key] = value.strip()
    config_rows = {}
    for key in ("appendonly", "appendfsync", "save", "protected-mode"):
        raw = redis_client(timeout=10).command("CONFIG", "GET", key)
        if isinstance(raw, list) and len(raw) >= 2:
            config_rows[key] = raw[1]
    import importlib.util

    redis_py = importlib.util.find_spec("redis")
    cpu = run(
        [
            "powershell",
            "-NoProfile",
            "-Command",
            "Get-CimInstance Win32_Processor | Select-Object Name, NumberOfCores, NumberOfLogicalProcessors | ConvertTo-Json -Compress",
        ]
    )
    mem = run(
        [
            "powershell",
            "-NoProfile",
            "-Command",
            "(Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory",
        ]
    )
    return {
        "collected_at_unix": time.time(),
        "redis_addr": REDIS_ADDR,
        "container": CONTAINER,
        "project_client": "worker.queue.redis_stream.RedisClient",
        "redis_py_installed": redis_py is not None,
        "redis_info": parsed,
        "redis_config": config_rows,
        "go_version": run(["go", "version"]),
        "python_version": run([sys.executable, "-V"]),
        "python_executable": sys.executable,
        "node_version": run(["node", "-v"]),
        "docker_version": run(["docker", "version", "--format", "{{.Server.Version}}"]),
        "docker_info": run(["docker", "info", "--format", "CPUs={{.NCPU}} MemTotal={{.MemTotal}} OperatingSystem={{.OperatingSystem}} OSType={{.OSType}}"]),
        "docker_inspect": run(
            [
                "docker",
                "inspect",
                CONTAINER,
                "--format",
                "{{json .Config.Cmd}} image={{.Config.Image}} memory={{.HostConfig.Memory}} nano_cpus={{.HostConfig.NanoCpus}}",
            ]
        ),
        "cpu": cpu,
        "total_physical_memory_bytes": mem.strip(),
        "loadavg_now": read_loadavg(),
        "stream_key": STREAM_KEY,
        "group_name": GROUP_NAME,
        "block_ms": Config.block_ms,
        "reclaim_min_idle_ms_default": Config.reclaim_min_idle_ms,
        "reclaim_batch_size": Config.reclaim_batch_size,
        "job_lease_ttl_ms_default": Config.job_lease_ttl_ms,
        "xreadgroup": "COUNT 1 BLOCK <block_ms>",
    }


def run_attempts(make_run: Callable[[int], dict[str, Any]], runs: int, extra_attempts: int = 2) -> dict[str, Any]:
    accepted: list[dict[str, Any]] = []
    discarded: list[dict[str, Any]] = []
    attempt = 0
    while len(accepted) < runs and attempt < runs + extra_attempts:
        attempt += 1
        result = make_run(len(accepted) + 1)
        result["attempt"] = attempt
        if result.get("interference"):
            print(f"discarding run because of interference: {result.get('interference_reasons')}", flush=True)
            discarded.append(result)
            time.sleep(20)
            continue
        if not result.get("ok", True):
            print(f"run failed: {result.get('error')}", flush=True)
            discarded.append(result)
            continue
        accepted.append(result)
    return {"accepted": accepted, "discarded": discarded, "attempts": attempt}
