from __future__ import annotations

import time

import pytest

from stabilize import Workflow
from stabilize.models.status import WorkflowStatus
from stabilize.persistence.store import WorkflowStore
from stabilize.queue import Queue
from stabilize.queue.messages import CancelStage
from tests import stage_slots_support as slots
from tests.audit_support import drive, make_processor, stage, start

POOL = "pool"


@pytest.fixture(autouse=True)
def _env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STABILIZE_CIRCUIT_BREAKER_ENABLED", "false")
    slots.reset()


def _processor(repository: WorkflowStore, queue: Queue):
    return make_processor(
        repository, queue, slots.TASKS, task_backoff_min_delay_ms=100, task_backoff_max_delay_ms=100
    )


def _run_threaded(repository: WorkflowStore, queue: Queue, wf: Workflow, key: str | None) -> tuple[int, Workflow]:
    processor = _processor(repository, queue)
    processor.config.max_workers = 8
    processor.config.poll_frequency_ms = 5
    peak = 0
    processor.start()
    try:
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline and not repository.retrieve(wf.id).status.is_complete:
            if key is not None:
                peak = max(peak, len(slots.occupying(repository, wf.id, key)))
            time.sleep(0.02)
    finally:
        processor.stop(wait=True, timeout=10)
    return peak, repository.retrieve(wf.id)


def test_no_more_stages_of_one_key_than_its_limit_hold_a_slot_and_all_of_them_complete(
    file_repository: WorkflowStore, file_queue: Queue
) -> None:
    repository, queue = file_repository, file_queue
    peaks, done, ends = [], [], []
    for _ in range(3):
        stages = [slots.capped(f"s{i}", "hold", POOL, 6, hold_polls=6) for i in range(18)]
        wf = start(repository, queue, stages)
        peak, result = _run_threaded(repository, queue, wf, POOL)
        peaks.append(peak)
        done.append(sum(1 for s in result.stages if s.status == WorkflowStatus.SUCCEEDED))
        ends.append(result.status.name)
    assert max(peaks) <= 6, f"stages of one key above its limit of 6: peak holding a slot per round {peaks}"
    assert done == [18, 18, 18], f"stages SUCCEEDED per round {done}"
    assert ends == ["SUCCEEDED"] * 3, ends


def test_stages_without_a_key_all_run_and_complete(file_repository: WorkflowStore, file_queue: Queue) -> None:
    repository, queue = file_repository, file_queue
    wf = start(repository, queue, [stage(f"s{i}", ["hold"], {"hold_polls": 6}) for i in range(18)])
    _, result = _run_threaded(repository, queue, wf, None)
    assert [s.status.name for s in result.stages] == ["SUCCEEDED"] * 18
    assert result.status == WorkflowStatus.SUCCEEDED
    assert all(slots.WAITING not in s.context for s in result.stages)


def test_a_stage_beyond_the_limit_stays_not_started_and_is_marked_waiting(
    repository: WorkflowStore, queue: Queue
) -> None:
    wf = start(repository, queue, [slots.capped(ref, "gate", POOL, 1) for ref in ("a", "b", "c")])
    drive(_processor(repository, queue), repository, wf.id, timeout=2.0, idle=0.5)
    stages = slots.by_ref(repository, wf.id)
    started = sorted(ref for ref, s in stages.items() if s.status != WorkflowStatus.NOT_STARTED)
    assert len(started) == 1, f"stages beyond the limit started: {started} of limit 1"
    waiting = [s for s in stages.values() if s.status == WorkflowStatus.NOT_STARTED]
    assert all(isinstance(s.context.get(slots.WAITING), int) for s in waiting), [s.context for s in waiting]
    assert all(s.start_time is None for s in waiting)


def test_a_waiting_stage_starts_when_the_holder_completes_and_they_never_hold_together(
    repository: WorkflowStore, queue: Queue
) -> None:
    wf = start(repository, queue, [slots.capped(ref, "hold", POOL, 1, hold_polls=3) for ref in ("a", "b", "c")])
    processor = make_processor(
        repository,
        queue,
        slots.TASKS,
        task_backoff_min_delay_ms=100,
        task_backoff_max_delay_ms=100,
        handler_retry_delay_seconds=30.0,
    )
    result = drive(processor, repository, wf.id, timeout=30.0, idle=3.0)
    together = slots.overlapping(wf.id, ["a", "b", "c"])
    assert together == [], f"stages of a key with limit 1 held a slot together: {together}"
    assert {s.ref_id: s.status.name for s in result.stages} == {"a": "SUCCEEDED", "b": "SUCCEEDED", "c": "SUCCEEDED"}
    assert result.status == WorkflowStatus.SUCCEEDED


def test_a_holder_that_fails_and_continues_frees_its_slot(repository: WorkflowStore, queue: Queue) -> None:
    wf = start(
        repository,
        queue,
        [slots.capped("a", "stumble", POOL, 1), slots.capped("b", "hold", POOL, 1, hold_polls=2)],
    )
    processor = make_processor(
        repository,
        queue,
        slots.TASKS,
        task_backoff_min_delay_ms=100,
        task_backoff_max_delay_ms=100,
        handler_retry_delay_seconds=30.0,
    )
    result = drive(processor, repository, wf.id, timeout=20.0, idle=3.0)
    assert slots.overlapping(wf.id, ["a", "b"]) == [], "the failed holder and the waiter held a slot together"
    statuses = {s.ref_id: s.status.name for s in result.stages}
    assert statuses == {"a": "FAILED_CONTINUE", "b": "SUCCEEDED"}, statuses


def test_a_canceled_holder_frees_its_slot(repository: WorkflowStore, queue: Queue) -> None:
    wf = start(repository, queue, [slots.capped(ref, "gate", POOL, 2) for ref in ("a", "b", "c")])
    processor = make_processor(
        repository,
        queue,
        slots.TASKS,
        task_backoff_min_delay_ms=100,
        task_backoff_max_delay_ms=100,
        handler_retry_delay_seconds=30.0,
    )
    drive(processor, repository, wf.id, timeout=1.5, idle=0.5)
    before = slots.by_ref(repository, wf.id)
    held = sorted(ref for ref, s in before.items() if s.status != WorkflowStatus.NOT_STARTED)
    assert len(held) == 2, f"stages beyond the limit started: {held} of limit 2"
    waiter = next(ref for ref in before if ref not in held)
    queue.push(CancelStage(execution_type=wf.type.value, execution_id=wf.id, stage_id=before[held[0]].id))
    drive(processor, repository, wf.id, timeout=3.0, idle=1.0)
    after = slots.by_ref(repository, wf.id)
    assert after[held[0]].status == WorkflowStatus.CANCELED
    assert after[waiter].status == WorkflowStatus.RUNNING, (
        f"the waiter is {after[waiter].status.name} after a holder was canceled"
    )
    assert len(slots.occupying(repository, wf.id, POOL)) == 2
