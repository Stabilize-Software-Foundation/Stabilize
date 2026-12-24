from __future__ import annotations

from typing import Any

import pytest

from stabilize.errors import ConcurrencyError
from stabilize.models.status import WorkflowStatus as S
from stabilize.queue.messages import CancelStage, CompleteWorkflow, StartStage
from tests.flow_engine import Engine, by_ref, stage


def _lose_the_row_once(store: Any, monkeypatch: pytest.MonkeyPatch) -> list[str]:
    lost: list[str] = []
    transaction = store.transaction

    class Losing:
        def __init__(self, txn: Any) -> None:
            self._txn = txn

        def __getattr__(self, name: str) -> Any:
            return getattr(self._txn, name)

        def update_workflow_status(self, workflow: Any, *, expected_status: str) -> None:
            if not lost:
                lost.append(expected_status)
                raise ConcurrencyError("another worker changed the workflow row")
            self._txn.update_workflow_status(workflow, expected_status=expected_status)

    class Scope:
        def __init__(self, scope: Any) -> None:
            self._scope = scope

        def __enter__(self) -> Any:
            return Losing(self._scope.__enter__())

        def __exit__(self, *exc: Any) -> Any:
            return self._scope.__exit__(*exc)

    monkeypatch.setattr(store, "transaction", lambda queue=None: Scope(transaction(queue)))
    return lost


def _queued(queue: Any, kind: type) -> list[str]:
    found = []
    while (message := queue.poll_one()) is not None:
        if isinstance(message, kind):
            found.append(message.stage_id)
        queue.ack(message)
    return sorted(found)


def test_a_start_that_loses_the_row_queues_each_first_stage_once(
    repository: Any, queue: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    eng = Engine(repository, queue, {})
    wf_id = eng.start([stage("a", "mark"), stage("b", "mark"), stage("c", "mark")])
    lost = _lose_the_row_once(repository, monkeypatch)
    assert eng.processor.process_one()
    monkeypatch.undo()
    wf = repository.retrieve(wf_id)
    assert lost == ["NOT_STARTED"]
    assert wf.status == S.RUNNING
    queued = _queued(queue, StartStage)
    assert queued == sorted(s.id for s in wf.stages), f"{len(queued)} StartStage messages for 3 first stages"


def test_an_end_that_loses_the_row_cancels_each_running_stage_once(
    repository: Any, queue: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    eng = Engine(repository, queue, {})
    wf_id = eng.start([stage("a", "mark"), stage("b", "mark"), stage("c", "mark")])
    assert eng.processor.process_one()
    _queued(queue, StartStage)
    wf = repository.retrieve(wf_id)
    for ref, status in (("a", S.TERMINAL), ("b", S.RUNNING), ("c", S.RUNNING)):
        found = by_ref(wf, ref)
        found.status = status
        repository.store_stage(found)
    lost = _lose_the_row_once(repository, monkeypatch)
    queue.push(CompleteWorkflow(execution_type=wf.type.value, execution_id=wf.id))
    assert eng.processor.process_one()
    monkeypatch.undo()
    assert lost == ["RUNNING"]
    assert repository.retrieve(wf_id).status == S.TERMINAL
    queued = _queued(queue, CancelStage)
    running = sorted(by_ref(wf, ref).id for ref in ("b", "c"))
    assert queued == running, f"{len(queued)} CancelStage messages for 2 running stages"
