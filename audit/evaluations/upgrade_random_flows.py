"""Random workflows in flight under one release finish under another, and under two that take turns (#149).

The workflows are those of probe_random_flows.py, without milestone gates and cancel regions. Each has a
SQLite file of its own in UPGRADE_DIR. A phase runs under the interpreter that starts it:

  --phase draw    (the older release) keep the workflows that this release alone ends as the model expects in
                  three delivery orders, start each again and handle a part of its messages
  --phase some    handle 1 to 6 more messages of each workflow
  --phase finish  (this checkout) handle the rest, then compare statuses, runs per stage and inputs

  order  joins, splits, choices, slots, mutexes, children, retries, signals and failures
  loop   the same with a backward jump
  grow   the same with instances added by a running stage
  stop   the same with stages that stop their own branch
  CONTROL  a model that expects one more run of the first stage is refuted

draw, finish              work in flight at an upgrade
draw, some, ..., finish   both releases beside each other, when `some` runs under each of them in turn

FLOWS is the number of seeds of each mode (default 150), FIRST the first one, JOBS the number of processes.
"""

from __future__ import annotations

import collections
import contextlib
import json
import logging
import multiprocessing
import os
import random
import sqlite3
import sys
import tempfile
import time
from datetime import timedelta
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).parent))
logging.disable(logging.CRITICAL)

from _random_engine import CALLS, FLOWS, RUNS, ShuffledQueue, begin, processor, put_away, register, traced  # noqa: E402
from _random_flows import Node, spec  # noqa: E402
from probe_random_flows import judge  # noqa: E402

import stabilize  # noqa: E402
from stabilize import SqliteWorkflowStore  # noqa: E402

MODES = ("order", "loop", "grow", "stop")
ORDERS = 3
LIMIT_S = float(os.environ.get("LIMIT_S", "8"))
FOLDER = Path(os.environ.get("UPGRADE_DIR", "/tmp/stabilize-upgrade-flows"))
RELEASE = f"{stabilize.__version__} ({'published' if 'site-packages' in stabilize.__file__ else 'checkout'})"
State = dict[str, Any]


def drawn(mode: str, seed: int) -> dict[str, Node]:
    """The workflow of a seed, without the milestones and regions that need an operator or changed their rule."""
    nodes = spec(seed, loops=mode == "loop", stops=mode == "stop", grows=mode == "grow")
    for node in nodes.values():
        node.milestone = node.region = None
    return nodes


def handle(folder: Path, name: str, state: State, rng: random.Random, at_most: int | None) -> list[str]:
    """Handle *at_most* messages of a workflow, or all of them; what differs from the model when it is at its end."""
    mode, seed = name.split("-")
    nodes = drawn(mode, int(seed))
    url = f"sqlite:///{folder}/flow.db"
    store = SqliteWorkflowStore(url, create_tables=not state)
    queue = ShuffledQueue(url, table_name="queue_messages", lock_duration=timedelta(seconds=60), max_attempts=200)
    queue.rng, queue.width = rng, rng.randint(1, 4)
    engine = processor(store, queue)
    if not state:
        state.update(flow=begin(store, queue, nodes, name), runs=[], calls=[], trace=[], handled={})
    flow = state["flow"]
    FLOWS[flow] = nodes
    RUNS[flow] = [(ref, frozenset(keys)) for ref, keys in state["runs"]]
    CALLS.update({(flow, ref, lap): count for ref, lap, count in state["calls"]})
    state["trace"].append(f"-- under {RELEASE}")
    traced(engine, store, flow, state["trace"].append, deep=False)
    handled, ends = 0, time.monotonic() + LIMIT_S
    while time.monotonic() < ends:
        if at_most is not None and handled >= at_most:
            queue.width = 0
        try:
            worked = engine.process_one()
        except Exception as error:
            state["trace"].append(f"!! {type(error).__name__}: {error}")
            worked = True
        handled += bool(worked)
        if worked:
            continue
        if queue.width == 0 or queue.size() == 0:
            break
        time.sleep(0.004)
    state["handled"][RELEASE] = state["handled"].get(RELEASE, 0) + handled
    state["runs"] = [(ref, sorted(keys)) for ref, keys in RUNS[flow]]
    state["calls"] = [(ref, lap, count) for (of, ref, lap), count in CALLS.items() if of == flow]
    wrong: list[str] = []
    if at_most is None:
        ended = store.retrieve(flow)
        wrong = judge(ended, nodes, exact=True)
        state["refuted"] = bool(judge(ended, nodes, exact=True, extra=1))
        wrong += [f"left in the queue: {message}" for message in queued(folder)]
        if wrong:
            failed = [s for s in ended.stages if "exception" in s.context]
            state["trace"] += [f"{s.ref_id} failed: {s.context['exception']}" for s in failed]
    put_away(engine, queue, store)
    return wrong


def queued(folder: Path) -> list[str]:
    """The messages in the queue of a workflow, each with the seconds until it is due and until its lock ends."""
    with contextlib.closing(sqlite3.connect(f"file:{folder}/flow.db?mode=ro", uri=True)) as database:
        rows = database.execute(
            "SELECT message_type, attempts, ROUND((julianday(deliver_at) - julianday('now')) * 86400),"
            " ROUND((julianday(locked_until) - julianday('now')) * 86400), payload FROM queue_messages"
        ).fetchall()
    return [
        f"{kind} attempts={attempts} due={due} locked={lock} {payload[:300]}"
        for kind, attempts, due, lock, payload in rows
    ]


def draw(name: str) -> tuple[str, bool]:
    """Start the workflow in UPGRADE_DIR if the release at work ends it as expected in each of ORDERS orders."""
    lengths = []
    for order in range(ORDERS):
        with tempfile.TemporaryDirectory(dir="/dev/shm" if os.path.isdir("/dev/shm") else None) as folder:
            state: State = {}
            if handle(Path(folder), name, state, random.Random(f"{name} {order}"), None):
                return name, False
            lengths.append(sum(state["handled"].values()))
    state = {}
    (FOLDER / name).mkdir(parents=True)
    part = random.Random(f"{name} part").randint(1, max(1, lengths[0] - 1))
    handle(FOLDER / name, name, state, random.Random(f"{name} 0"), part)
    (FOLDER / name / "state.json").write_text(json.dumps(state))
    return name, True


def go_on(job: tuple[str, int | None]) -> tuple[str, list[str], State]:
    name, turn = job
    file = FOLDER / name / "state.json"
    state = json.loads(file.read_text())
    rng = random.Random(f"{name} {turn} {len(state['trace'])}")
    wrong = handle(FOLDER / name, name, state, rng, None if turn is None else rng.randint(1, 6))
    file.write_text(json.dumps(state))
    return name, wrong, state


def main() -> int:
    phase = sys.argv[sys.argv.index("--phase") + 1]
    print(f"[INFO] phase {phase}: stabilize {RELEASE} from {stabilize.__file__}")
    register()
    with multiprocessing.Pool(int(os.environ.get("JOBS", "4")), register) as pool:
        if phase == "draw":
            first, amount = int(os.environ.get("FIRST", "1")), int(os.environ.get("FLOWS", "150"))
            names = [f"{mode}-{seed}" for mode in MODES for seed in range(first, first + amount)]
            kept = collections.Counter(name.split("-")[0] for name, ok in pool.imap_unordered(draw, names) if ok)
            print(f"[INFO] of {amount} workflows of each mode, this release alone ends as expected: {dict(kept)}")
            return 0 if all(kept[mode] for mode in MODES) else 1
        names = sorted(file.parent.name for file in FOLDER.glob("*/state.json"))
        turn = None if phase == "finish" else 1
        results = list(pool.imap_unordered(go_on, [(name, turn) for name in names]))
    total: collections.Counter[str] = collections.Counter()
    for _name, _wrong, state in results:
        total.update(state["handled"])
    print(f"[INFO] {len(results)} workflows, messages handled so far by release: {dict(total)}")
    if phase != "finish":
        return 0 if results else 1
    refuted = sum(state["refuted"] for _name, _wrong, state in results)
    print(f"[{'PASS' if refuted else 'FAIL'}] CONTROL a wrong model is refuted by {refuted} workflows")
    bad = 0 if refuted else 1
    for mode in MODES:
        ran = [r for r in results if r[0].startswith(f"{mode}-")]
        wrong = sorted(r for r in ran if r[1])
        bad += len(wrong) + (not ran)
        verdict = "PASS" if ran and not wrong else "FAIL"
        print(f"[{verdict}] {mode} {len(wrong)} of {len(ran)} workflows differ")
        for name, differences, _state in wrong[:25]:
            print(f"    {name}: {'; '.join(differences[:4])}")
        for name, _differences, state in wrong[:2]:
            print("\n        ".join([f"    {name} handled:", *state["trace"][-150:]]))
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
