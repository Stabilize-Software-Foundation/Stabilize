from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import pytest

from stabilize import StageExecution, Task, TaskResult
from stabilize.errors import TransientError
from stabilize.events import SqliteEventStore, configure_event_sourcing
from stabilize.events.base import EventType
from stabilize.events.bus import reset_event_bus
from stabilize.events.recorder import reset_event_recorder
from stabilize.models.status import WorkflowStatus as S
from stabilize.monitor.data import MonitorDataFetcher
from tests.flow_engine import Engine, by_ref, show, stage


@pytest.fixture
def events(tmp_path: Any) -> Iterator[SqliteEventStore]:
    store = SqliteEventStore(f"sqlite:///{tmp_path}/events.db", create_tables=True)
    configure_event_sourcing(store)
    yield store
    reset_event_recorder()
    reset_event_bus()


class Raises(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        raise ValueError("disk is full")


class Returns(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        return TaskResult.terminal("disk is full")


class OwnText(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        return TaskResult(status=S.TERMINAL, context={"exception": "disk is full"})


@pytest.mark.parametrize("task", [Raises, Returns])
def test_a_failed_task_keeps_its_error(events: SqliteEventStore, repository: Any, queue: Any, task: type[Task]) -> None:
    eng = Engine(repository, queue, {"fails": task()})
    wf = eng.run([stage("a", "fails")])
    assert wf.status == S.TERMINAL, show(wf, eng)
    assert "disk is full" in str(by_ref(wf, "a").tasks[0].task_exception_details)
    texts = {e.event_type: e.data.get("error") for e in events.get_events_for_workflow(wf.id)}
    assert texts[EventType.TASK_FAILED] == "disk is full", texts
    assert texts[EventType.STAGE_FAILED] == "disk is full", texts
    view = MonitorDataFetcher(repository, queue).fetch(status_filter="all")
    assert view.error is None
    shown = [t.error for w in view.workflows if w.id == wf.id for s in w.stages for t in s.tasks]
    assert shown == ["disk is full"]


def test_a_text_under_the_exception_key_does_not_stop_the_stage(
    events: SqliteEventStore, repository: Any, queue: Any
) -> None:
    eng = Engine(repository, queue, {"fails": OwnText()})
    wf = eng.run([stage("a", "fails")])
    assert wf.status == S.TERMINAL, show(wf, eng)
    failed = [e.data["error"] for e in events.get_events_for_workflow(wf.id) if e.event_type == EventType.STAGE_FAILED]
    assert failed == ["disk is full"]


def test_a_retried_task_names_its_last_error(events: SqliteEventStore, repository: Any, queue: Any) -> None:
    runs: list[int] = []

    class Busy(Task):
        def execute(self, s: StageExecution) -> TaskResult:
            runs.append(1)
            if len(runs) == 1:
                raise TransientError("db is busy")
            return TaskResult.success()

    eng = Engine(repository, queue, {"busy": Busy()}, task_backoff_min_delay_ms=1, task_backoff_max_delay_ms=5)
    wf = eng.run([stage("a", "busy")])
    assert wf.status == S.SUCCEEDED, show(wf, eng)
    retried = [e.data for e in events.get_events_for_workflow(wf.id) if e.event_type == EventType.TASK_RETRIED]
    assert [str(r["last_error"]).split(" (")[0] for r in retried] == ["db is busy"], f"retried with {retried}"
    assert by_ref(wf, "a").tasks[0].task_exception_details == {}
