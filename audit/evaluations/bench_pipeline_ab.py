"""CPU and wall time per message with STABILIZE_PG_PIPELINE on and off, on one machine (#117, E12).

Runs bench_processor.py's unprofiled scenario ROUNDS times for each setting, alternating, and prints the
lowest and the median of each. Timings on a shared CI host vary between runs, so the lowest of several
runs is the figure to compare. Nothing is judged here.

    STABILIZE_PROBE_DSN=postgresql://... python audit/evaluations/bench_pipeline_ab.py [ROUNDS]
"""

from __future__ import annotations

import json
import os
import statistics
import subprocess
import sys
from pathlib import Path

SWITCH = "STABILIZE_PG_PIPELINE"
BENCH = Path(__file__).with_name("bench_processor.py")
FIGURES = ("cpu_ms_per_message", "wall_ms_per_message")


def once(setting: str) -> dict[str, float]:
    env = dict(os.environ)
    env[SWITCH] = setting
    env["STABILIZE_CIRCUIT_BREAKER_ENABLED"] = "false"
    done = subprocess.run(
        [sys.executable, str(BENCH), "--only", "unprofiled"], env=env, capture_output=True, text=True, timeout=600
    )
    for line in done.stdout.splitlines():
        if line.startswith("unprofiled: "):
            found = json.loads(line.split(": ", 1)[1])
            return {name: float(found[name]) for name in FIGURES}
    raise SystemExit(f"bench_processor.py printed no unprofiled line (exit {done.returncode}):\n{done.stdout[-2000:]}")


def main() -> int:
    rounds = int(sys.argv[1]) if len(sys.argv) > 1 else 5
    import psycopg

    print(f"psycopg {psycopg.__version__} ({psycopg.pq.__impl__}), {rounds} rounds of each setting", flush=True)
    runs: dict[str, list[dict[str, float]]] = {"1": [], "0": []}
    for index in range(rounds):
        for setting in ("1", "0") if index % 2 == 0 else ("0", "1"):
            runs[setting].append(once(setting))
            print(f"  round {index + 1} {SWITCH}={setting}: {runs[setting][-1]}", flush=True)
    summary: dict[str, dict[str, float]] = {}
    for setting, label in (("1", "on"), ("0", "off")):
        for name in FIGURES:
            values = [run[name] for run in runs[setting]]
            summary.setdefault(label, {})[f"{name}_lowest"] = min(values)
            summary[label][f"{name}_median"] = statistics.median(values)
    for name in FIGURES:
        on, off = summary["on"][f"{name}_lowest"], summary["off"][f"{name}_lowest"]
        print(
            f"[INFO] {name}: lowest {on:.2f} on, {off:.2f} off ({(on - off) / off * 100:+.1f}%); "
            f"median {summary['on'][f'{name}_median']:.2f} on, {summary['off'][f'{name}_median']:.2f} off"
        )
    print("AB " + json.dumps({"driver": psycopg.pq.__impl__, **summary}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
