"""Append Windows host CPU, WSL loadavg, and docker stats until the process is stopped.

Used while a benchmark runs inside a Linux container, where /proc/stat is the
Docker Desktop VM and not the Windows host. One JSON object per line.
"""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path

from bench.common import cpu_percent, docker_stats, read_loadavg, system_times


def main() -> None:
    path = Path(sys.argv[1])
    path.parent.mkdir(parents=True, exist_ok=True)
    previous = system_times()
    while True:
        time.sleep(3)
        current = system_times()
        try:
            cpu = cpu_percent(previous, current)
        except OSError:
            cpu = None
        previous = current
        row = {
            "t_unix": time.time(),
            "cpu_percent": cpu,
            "loadavg": read_loadavg(),
            "containers": docker_stats(),
        }
        with path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(row, ensure_ascii=False) + "\n")


if __name__ == "__main__":
    main()
