"""Random workflows end as the flow control guide says, whatever the delivery order (#149, #150).

_random_flows.py draws workflows of 3 to 9 stages with AND, OR, multi-merge, discriminator and N-of-M joins,
OR splits, disabled stages, deferred choices, milestones, mutexes, slots, before- and after-stages, tasks that
poll, retry, suspend or fail, and backward jumps. It also says what must become of each stage. The probe runs
them on the engine and compares.

  order    messages are handled in a random order: statuses, runs per stage and visible outputs match
  loop     the same for workflows with a backward jump
  pause    as order, with pauses of the workflow in between
  cancel   the workflow is canceled at a random moment and leaves no stage open
  restart  stages that have completed are restarted, on the way and after the end: as order otherwise
  crash    the process dies at random transaction boundaries and is started again with recovery: statuses
           match, and each stage runs at least as often as it must
  stale    message locks run out while messages are held, and messages are delivered twice: as crash
  threads  PostgreSQL (STABILIZE_PROBE_DSN), 3 threaded processors, 25 workflows at a time: as order
  CONTROL  a model that expects one more run of the first stage is refuted by the first workflow

FLOWS is the number of workflows of each mode (default 150), JOBS the number of processes, FIRST the first
seed and MODES the modes to run. A mode stops once 10 of its workflows differ. A failure prints its mode and
seed; `probe_random_flows.py MODE SEED` runs that workflow alone.

    PYTHON=.venv/bin/python python audit/evaluations/probe_random_flows.py
"""

from __future__ import annotations

import collections
import logging
import multiprocessing
import os
import random
import sys
import tempfile
import time
from contextlib import contextmanager
from datetime import timedelta
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).parent))
logging.disable(logging.CRITICAL)

from _random_flows import DONE, Fate, Node, expected, halted, spec  # noqa: E402
from _random_operator import Operator  # noqa: E402

from stabilize import (  # noqa: E402
    Orchestrator,
    QueueProcessor,
    SqliteQueue,
    SqliteWorkflowStore,
    StageExecution,
    Task,
    TaskExecution,
    TaskRegistry,
    TaskResult,
    Workflow,
)
from stabilize.errors import TransientError  # noqa: E402
from stabilize.models.stage import JoinType, SplitType  # noqa: E402
from stabilize.queue.messages import SignalStage  # noqa: E402
from stabilize.recovery import recover_on_startup  # noqa: E402
from stabilize.resilience.config import HandlerConfig  # noqa: E402
from stabilize.stages.builder import StageDefinitionBuilder, register_builder  # noqa: E402
from stabilize.tasks.interface import RetryableTask  # noqa: E402

LIMIT_S = float(os.environ.get("LIMIT_S", "15"))
ENOUGH = 10
MUST_HAPPEN = {
    "crash": ["restarts"],
    "stale": ["repeated deliveries"],
    "pause": ["pauses"],
    "cancel": ["cancellations"],
    "restart": ["restarts on the way", "restarts after the end"],
}
ERRORS: list[str] = []
HAPPENED: collections.Counter[str] = collections.Counter()
FLOWS: dict[str, dict[str, Node]] = {}
RUNS: dict[str, list[tuple[str, frozenset[str]]]] = collections.defaultdict(list)
CALLS: collections.Counter[tuple[str, str, int]] = collections.Counter()


class Died(BaseException):
    pass


class Body(RetryableTask):
    def get_timeout(self) -> timedelta:
        return timedelta(seconds=60)

    def get_backoff_period(self, stage: StageExecution, duration: timedelta) -> timedelta:
        return timedelta(milliseconds=1)

    def execute(self, stage: StageExecution) -> TaskResult:
        flow = stage.execution.id
        node = FLOWS[flow][stage.ref_id]
        lap = int(stage.context.get("lap") or 0)
        CALLS[flow, node.ref, lap] += 1
        called = CALLS[flow, node.ref, lap]
        if node.body == "poll" and called % 3:
            return TaskResult.running()
        if node.body == "flaky" and called % 2:
            raise TransientError("again", retry_after=0.001)
        if node.body == "signal" and stage.context.get("_signal_name") != "go":
            return TaskResult.suspend()
        RUNS[flow].append((node.ref, frozenset(k[5:] for k in stage.context if k.startswith("from_"))))
        if node.body == "fail":
            return TaskResult.terminal("meant to fail")
        if node.jump and lap < node.jump[1]:
            return TaskResult.jump_to(node.jump[0], context={"lap": lap + 1})
        outputs = {f"from_{node.ref}": 1, **({"lap": lap} if lap else {})}
        if node.body == "continue":
            return TaskResult.failed_continue("meant to go on", outputs=outputs)
        return TaskResult.success(outputs=outputs)


class Quiet(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        if stage.type == "child":
            RUNS[stage.execution.id].append((stage.name, frozenset()))
        return TaskResult.success()


class Family(StageDefinitionBuilder):
    @property
    def type(self) -> str:
        return "family"

    def before_stages(self, stage: StageExecution, graph: Any) -> None:
        self._add(stage, graph, "before")

    def after_stages(self, stage: StageExecution, graph: Any) -> None:
        self._add(stage, graph, "after")

    def _add(self, stage: StageExecution, graph: Any, place: str) -> None:
        for i in range(int(stage.context.get(place) or 0)):
            child = StageExecution(ref_id=f"{stage.ref_id}<{place}{i}", type="child", name=f"{stage.ref_id}.{place}{i}")
            child.tasks = [TaskExecution.create("quiet", "quiet", stage_start=True, stage_end=True)]
            graph.append(child)


def build(nodes: dict[str, Node]) -> list[StageExecution]:
    stages = []
    for node in nodes.values():
        names = ["quiet", "body"] if node.body == "two" else ["body"]
        context: dict[str, Any] = {"before": node.before, "after": node.after}
        if node.disabled:
            context["stageEnabled"] = {"type": "expression", "expression": "1 == 2"}
        if node.group and node.claim == "on_complete":
            context["deferredChoiceClaim"] = "on_complete"
        stage = StageExecution(
            ref_id=node.ref,
            type="family",
            name=node.ref,
            requisite_stage_ref_ids=set(node.needs),
            context=context,
            join_type=JoinType[node.join],
            join_threshold=node.threshold,
            tasks=[
                TaskExecution.create(name, name, stage_start=i == 0, stage_end=i == len(names) - 1)
                for i, name in enumerate(names)
            ],
        )
        if node.split:
            stage.split_type = SplitType.OR
            stage.split_conditions = {s: "1 == 1" if chosen else "1 == 2" for s, chosen in node.split.items()}
        stage.mutex_key, stage.deferred_choice_group = node.mutex, node.group
        if node.slot:
            stage.concurrency_key, stage.concurrency_limit = node.slot
        if node.milestone:
            stage.milestone_ref_id, stage.milestone_status = node.milestone
        stages.append(stage)
    return stages


class ShuffledQueue(SqliteQueue):
    """Holds up to *width* claimed messages, as other workers would, and hands out one of them at random."""

    rng = random.Random(0)
    width = 1
    slow = 0.0

    def poll_one(self) -> Any:
        self.held = getattr(self, "held", [])
        if len(self.held) < self.width:
            self.held += super().poll_many(self.width - len(self.held))
        if not self.held:
            return None
        message = self.held.pop(self.rng.randrange(len(self.held)))
        if self.rng.random() < self.slow:
            time.sleep(1.5 * self.lock_duration.total_seconds())
        HAPPENED["repeated deliveries"] += (message.attempts or 0) > 1
        return message


def mortal(store: Any, rng: random.Random, chance: float) -> None:
    original = store.transaction

    @contextmanager
    def transaction(*args: Any, **kwargs: Any) -> Any:
        if rng.random() < chance:
            raise Died
        with original(*args, **kwargs) as txn:
            yield txn
        if rng.random() < chance:
            raise Died

    store.transaction = transaction


def processor(store: Any, queue: Any) -> QueueProcessor:
    registry = TaskRegistry()
    registry.register("body", Body)
    registry.register("quiet", Quiet)
    config = HandlerConfig(handler_retry_delay_seconds=0.01, max_stage_wait_retries=400)
    made = QueueProcessor(queue, store=store, task_registry=registry, handler_config=config)
    made.config.retry_delay = timedelta(milliseconds=5)
    return made


def begin(store: Any, queue: Any, nodes: dict[str, Node], label: str) -> str:
    try:
        workflow = Workflow.create(application="random", name=label, stages=build(nodes))
    except ValueError:
        for node in nodes.values():
            node.milestone = None
        workflow = Workflow.create(application="random", name=label, stages=build(nodes))
    FLOWS[workflow.id] = nodes
    store.store(workflow)
    for stage in workflow.stages:
        if nodes[stage.ref_id].body == "signal":
            queue.push(
                SignalStage(
                    execution_type=workflow.type.value,
                    execution_id=workflow.id,
                    stage_id=stage.id,
                    signal_name="go",
                    persistent=True,
                )
            )
    Orchestrator(queue, store=store).start(workflow)
    return str(workflow.id)


def judge_canceled(workflow: Workflow) -> list[str]:
    left = [f"{s.ref_id} is {s.status.name}" for s in workflow.stages if not s.status.is_complete]
    return [f"canceled, and {', '.join(left)}"] if left else []


def judge(
    workflow: Workflow,
    nodes: dict[str, Node],
    exact: bool,
    extra: int = 0,
    restarted: collections.Counter[str] | None = None,
) -> list[str]:
    """The differences between what the workflow came to and what the model expects of it."""
    if workflow.status.name == "CANCELED" and workflow.is_canceled:
        return judge_canceled(workflow)
    top = {s.ref_id: s for s in workflow.stages if s.parent_stage_id is None}
    seen = {ref: s.status.name for ref, s in top.items()}
    fates = expected(nodes, seen)
    ran = collections.Counter(ref for ref, _keys in RUNS[workflow.id])
    fates["s0"].low += extra
    for ref, times in (restarted or {}).items():
        fates[ref].high += times * fates[ref].high
        for other in nodes.values():
            if ref not in other.needs or not nodes[ref].split.get(other.ref, True):
                fates[other.ref].sees -= {ref}
    wrong = []
    failed = any("TERMINAL" in f.status for f in fates.values())
    want = ["TERMINAL", "CANCELED"] if failed and restarted else ["TERMINAL"] if failed else ["SUCCEEDED"]
    if workflow.status.name not in want:
        wrong.append(f"workflow is {workflow.status.name}, not {'/'.join(want)}")
    open_stages = [s.ref_id for s in workflow.stages if s.status.name in ("RUNNING", "SUSPENDED", "PAUSED", "BUFFERED")]
    if open_stages:
        wrong.append(f"left open: {open_stages}")
    stuck = halted(nodes, fates) if failed else set()
    for ref, fate in fates.items():
        if failed:
            if ref in stuck and ran[ref]:
                wrong.append(f"{ref} ran {ran[ref]} times behind a stage that failed")
            if exact and ran[ref] > fate.high:
                wrong.append(f"{ref} ran {ran[ref]} times, at most {fate.high}")
            continue
        if seen[ref] not in fate.status:
            wrong.append(f"{ref} is {seen[ref]}, not {'/'.join(sorted(fate.status))}")
        if ran[ref] < fate.low or (exact and ran[ref] > fate.high) or (not fate.high and ran[ref]):
            wrong.append(f"{ref} ran {ran[ref]} times, not {fate.low} to {fate.high}")
        wrong += _inputs(workflow.id, nodes[ref], fate) + _children(ran, nodes[ref], fate, exact)
    wrong += _winners(nodes, seen, fates) if not failed else []
    return wrong


def _inputs(flow: str, node: Node, fate: Fate) -> list[str]:
    missing = [sorted(fate.sees - keys) for ref, keys in RUNS[flow] if ref == node.ref and fate.sees - keys]
    return [f"{node.ref} did not receive the outputs of {missing[0]}"] if missing else []


def _children(ran: collections.Counter[str], node: Node, fate: Fate, exact: bool) -> list[str]:
    wrong = []
    once = 1 if ran[node.ref] else 0
    for place, count, least in (("before", node.before, ran[node.ref] if exact else once), ("after", node.after, once)):
        for i in range(count):
            runs = ran[f"{node.ref}.{place}{i}"]
            if runs < least or (exact and runs > fate.high):
                wrong.append(f"{node.ref}.{place}{i} ran {runs} times, {node.ref} {ran[node.ref]} times")
    return wrong


def _winners(nodes: dict[str, Node], seen: dict[str, str], fates: dict[str, Fate]) -> list[str]:
    members = [n for n in nodes.values() if n.group]
    if not members:
        return []
    alive = [
        n
        for n in members
        if not n.disabled and any(nodes[u].split.get(n.ref, True) and not fates[u].pruned for u in n.needs or [])
    ] or [n for n in members if not n.disabled and not n.needs]
    won = [n.ref for n in members if seen[n.ref] in DONE - {"SKIPPED"}]
    gated = any(n.milestone for n in members)
    if len(won) > 1 or (alive and not won and not gated):
        return [f"the choice between {[n.ref for n in alive]} was won by {won}"]
    return []


def alone(mode: str, seed: int, extra: int = 0) -> list[str]:
    nodes = spec(seed, loops=mode == "loop" or (mode in ("crash", "stale") and seed % 3 == 0))
    if mode == "restart":
        for node in nodes.values():
            node.body = "poll" if node.body == "signal" else node.body
    rng = random.Random(seed * 7919 + 1)
    lock = {"crash": 0.15, "stale": 0.01}.get(mode, 60.0)
    with tempfile.TemporaryDirectory(dir="/dev/shm" if os.path.isdir("/dev/shm") else None) as folder:
        url = f"sqlite:///{folder}/flow.db"

        def opened(create: bool) -> tuple[Any, Any, QueueProcessor]:
            store = SqliteWorkflowStore(url, create_tables=create)
            queue = ShuffledQueue(
                url, table_name="queue_messages", lock_duration=timedelta(seconds=lock), max_attempts=200
            )
            queue.rng, queue.width, queue.slow = rng, rng.randint(1, 4), 0.2 if mode == "stale" else 0.0
            return store, queue, processor(store, queue)

        store, queue, engine = opened(True)
        flow = begin(store, queue, nodes, f"{mode}-{seed}")
        chance = 0.03 if mode == "crash" else 0.0
        mortal(store, rng, chance)
        operator = Operator(mode, rng, flow)
        ends = time.monotonic() + LIMIT_S
        quiet = 0
        while time.monotonic() < ends:
            operator.before_a_message(store, queue)
            try:
                worked = engine.process_one()
            except Died:
                HAPPENED["restarts"] += 1
                queue.close()
                store.close()
                store, queue, engine = opened(False)
                recover_on_startup(store, queue)
                mortal(store, rng, chance)
                continue
            except Exception as error:
                ERRORS.append(f"{type(error).__name__}: {error}")
                continue
            if worked:
                quiet = 0
                continue
            if store.retrieve(flow).status.is_complete:
                quiet += 1
                if (queue.size() == 0 or quiet > 40) and not operator.at_the_end(store, queue):
                    break
            time.sleep(0.004)
        HAPPENED.update(operator.done)
        exact = mode not in ("crash", "stale")
        wrong = judge(store.retrieve(flow), nodes, exact, extra, operator.restarted)
        left = queue.size()
        if left:
            wrong.append(f"{left} messages left in the queue")
        queue.close()
        store.close()
        return wrong


def together(seeds: list[int]) -> list[tuple[str, int, list[str], collections.Counter[str]]]:
    from _backends import dedicated_dsn

    from stabilize import PostgresQueue, PostgresWorkflowStore
    from stabilize.cli.commands import mg_up

    dsn = dedicated_dsn(os.environ["STABILIZE_PROBE_DSN"], "random_flows")
    mg_up(dsn)
    store = PostgresWorkflowStore(dsn)
    queues = [PostgresQueue(dsn, table_name="queue_messages") for _ in range(3)]
    engines = [processor(store, queue) for queue in queues]
    found = []
    try:
        for engine in engines:
            engine.start()
        for start in range(0, len(seeds), 25):
            batch = seeds[start : start + 25]
            flows = {s: begin(store, queues[0], spec(s, loops=s % 4 == 0), f"threads-{s}") for s in batch}
            ends = time.monotonic() + 3 * LIMIT_S
            waiting = set(batch)
            while waiting and time.monotonic() < ends:
                waiting = {s for s in waiting if not store.retrieve(flows[s]).status.is_complete}
                time.sleep(0.05)
            time.sleep(0.5)
            for s in batch:
                wrong = judge(store.retrieve(flows[s]), FLOWS[flows[s]], exact=True)
                if wrong:
                    found.append(("threads", s, wrong, collections.Counter()))
            if len(found) >= ENOUGH:
                break
    finally:
        for engine in engines:
            engine.stop()
        for queue in queues:
            queue.close()
        store.close()
    return found


def _one(job: tuple[str, int]) -> tuple[str, int, list[str], collections.Counter[str]]:
    mode, seed = job
    HAPPENED.clear()
    try:
        wrong = alone(mode, seed)
    except Exception as error:
        wrong = [f"probe error {type(error).__name__}: {error}"]
    return mode, seed, wrong, HAPPENED.copy()


def features(seeds: list[int], loops: bool) -> str:
    count: collections.Counter[str] = collections.Counter()
    for seed in seeds:
        nodes = spec(seed, loops)
        names = {n.join for n in nodes.values()} | {n.body for n in nodes.values()}
        for name in ("split", "disabled", "mutex", "slot", "group", "milestone", "before", "after", "jump"):
            if any(getattr(n, name) for n in nodes.values()):
                names.add(name)
        count.update(names)
    return " ".join(f"{name}={count[name]}" for name in sorted(count))


def main() -> int:
    register_builder(Family())
    if len(sys.argv) == 3:
        mode, seed = sys.argv[1], int(sys.argv[2])
        for node in spec(seed, loops=mode == "loop" or (mode in ("crash", "stale") and seed % 3 == 0)).values():
            print(node)
        print(alone(mode, seed) or "as expected")
        print(dict(HAPPENED))
        print(f"{len(ERRORS)} handler errors: {collections.Counter(ERRORS).most_common(3)}")
        return 0
    amount, first = int(os.environ.get("FLOWS", "150")), int(os.environ.get("FIRST", "1"))
    modes = os.environ.get("MODES", "order loop pause cancel restart crash stale threads").split()
    seeds = list(range(first, first + amount))
    control = alone("order", first, extra=1)
    print(f"[PASS] CONTROL refuted: {control[0]}" if control else "[FAIL] CONTROL the comparison sees nothing")
    print(f"  order: {features(seeds, False)}\n  loop: {features(seeds, True)}")
    bad = 0 if control else 1
    results = []
    for mode in modes:
        if mode == "threads":
            continue
        with multiprocessing.Pool(int(os.environ.get("JOBS", "4")), register_builder, (Family(),)) as pool:
            differ = 0
            for result in pool.imap_unordered(_one, [(mode, seed) for seed in seeds]):
                results.append(result)
                differ += bool(result[2])
                if differ >= ENOUGH:
                    pool.terminate()
                    break
    if "threads" in modes and os.environ.get("STABILIZE_PROBE_DSN"):
        results += [("threads", 0, [], collections.Counter()), *together(seeds)]
    for mode in modes:
        ran = [r for r in results if r[0] == mode]
        wrong = [r for r in ran if r[2]]
        bad += len(wrong)
        if not ran:
            print(f"[SKIP] {mode}: needs STABILIZE_PROBE_DSN")
            continue
        happened: collections.Counter[str] = sum((r[3] for r in ran), collections.Counter())
        idle = [w for w in MUST_HAPPEN.get(mode, []) if not happened[w]]
        bad += len(idle)
        verdict = "[FAIL]" if wrong or idle else "[PASS]"
        checked = amount if mode == "threads" else len(ran)
        print(f"{verdict} {mode} {len(wrong)} of {checked} workflows differ; {dict(happened)}")
        for _mode, seed, differences, _happened in sorted(wrong, key=lambda r: r[1])[:25]:
            print(f"    seed {seed}: {'; '.join(differences[:4])}")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
