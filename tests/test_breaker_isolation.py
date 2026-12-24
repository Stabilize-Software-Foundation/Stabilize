from __future__ import annotations

from typing import Any

import pytest
from resilient_circuit.exceptions import ProtectedCallError
from resilient_circuit.storage import InMemoryStorage, PostgresStorage

from stabilize import StageExecution, Task, TaskResult
from stabilize.models.status import WorkflowStatus as S
from stabilize.queue.messages import CompleteWorkflow
from stabilize.resilience.circuits import WorkflowCircuitFactory
from stabilize.resilience.config import ResilienceConfig
from tests.flow_engine import Engine, show, stage

WINDOW = 10


class Picky(Task):
    def __init__(self) -> None:
        self.runs = 0

    def execute(self, s: StageExecution) -> TaskResult:
        self.runs += 1
        if s.context.get("broken"):
            raise ValueError("broken input")
        return TaskResult.success()


class Recorded(InMemoryStorage):
    def __init__(self) -> None:
        super().__init__()
        self.reads: list[str] = []
        self.writes: list[str] = []
        self.kept: set[str] = set()

    def get_state(self, resource_key: str) -> dict[str, Any] | None:
        self.reads.append(resource_key)
        return super().get_state(resource_key)

    def set_state(self, resource_key: str, *args: Any, **kwargs: Any) -> bool:
        self.writes.append(resource_key)
        self.kept.add(resource_key)
        return super().set_state(resource_key, *args, **kwargs)

    def delete_state(self, resource_key: str) -> bool:
        self.kept.discard(resource_key)
        return super().delete_state(resource_key)


def factory_over(storage: Any) -> WorkflowCircuitFactory:
    factory = WorkflowCircuitFactory(ResilienceConfig(database_url=None))
    factory._storage = storage
    return factory


def broken_stages(count: int = WINDOW) -> list[StageExecution]:
    context = {"broken": True, "continuePipelineOnFailure": True}
    return [stage(f"s{i}", "picky", context=context) for i in range(count)]


def succeed(circuit: Any) -> str:
    return circuit(lambda: "ran")()


def fail(circuit: Any, times: int = WINDOW) -> None:
    def broken() -> None:
        raise ValueError("broken input")

    for _ in range(times):
        with pytest.raises(ValueError):
            circuit(broken)()


def test_the_failures_of_one_workflow_leave_the_next_one_running(repository: Any, queue: Any) -> None:
    eng = Engine(repository, queue, {"picky": Picky()})
    first = eng.run(broken_stages())
    assert {s.status for s in first.stages} == {S.FAILED_CONTINUE}, show(first, eng)
    second = eng.run([stage("a", "picky")], timeout=6)
    assert second.status == S.SUCCEEDED, f"another workflow's failures refused the task: {show(second, eng)}"


def test_a_breaker_still_refuses_the_workflow_that_opened_it(repository: Any, queue: Any) -> None:
    picky = Picky()
    eng = Engine(repository, queue, {"picky": picky})
    stages = broken_stages()
    wf = eng.run([*stages, stage("behind", "picky", {s.ref_id for s in stages})], timeout=6)
    assert wf.status == S.RUNNING and picky.runs == WINDOW, f"runs={picky.runs} {show(wf, eng)}"


def test_breakers_in_postgres_are_kept_per_workflow(postgres_url: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("RC_DB_AUTO_CREATE", "1")
    config = ResilienceConfig(database_url=postgres_url)
    one_process, another = WorkflowCircuitFactory(config), WorkflowCircuitFactory(config)
    assert isinstance(another._storage, PostgresStorage)

    fail(one_process.get_circuit("wf-a", "shell"))
    with pytest.raises(ProtectedCallError):
        succeed(another.get_circuit("wf-a", "shell"))
    assert succeed(another.get_circuit("wf-b", "shell")) == "ran"

    another.clear_workflow_circuits("wf-a")
    assert succeed(WorkflowCircuitFactory(config).get_circuit("wf-a", "shell")) == "ran"


def test_a_breaker_without_a_failure_costs_one_read(monkeypatch: pytest.MonkeyPatch) -> None:
    storage = Recorded()
    circuit = factory_over(storage).get_circuit("wf", "shell")
    assert succeed(circuit) == succeed(circuit) == "ran"
    assert (len(storage.reads), len(storage.writes)) == (1, 0), f"reads={storage.reads} writes={storage.writes}"
    fail(circuit, 1)
    succeed(circuit)
    assert len(storage.writes) == 2


def test_a_breaker_created_again_restores_what_was_stored() -> None:
    storage = Recorded()
    fail(factory_over(storage).get_circuit("wf", "shell"))
    with pytest.raises(ProtectedCallError):
        succeed(factory_over(storage).get_circuit("wf", "shell"))


@pytest.mark.parametrize("completed_by", ["the_same_process", "another_process"])
def test_a_completed_workflow_leaves_no_breaker_behind(repository: Any, queue: Any, completed_by: str) -> None:
    storage = Recorded()
    eng = Engine(repository, queue, {"picky": Picky()}, circuit_factory=factory_over(storage))
    if completed_by == "another_process":
        handler = eng.processor._handlers[CompleteWorkflow]
        assert handler.circuit_factory is not None
        handler.circuit_factory = factory_over(storage)
    wf = eng.run(broken_stages(3))
    assert wf.status == S.SUCCEEDED, show(wf, eng)
    assert storage.writes and not storage.kept, f"still stored: {storage.kept}"


def test_a_storage_that_refuses_the_deletion_does_not_hold_up_the_workflow(repository: Any, queue: Any) -> None:
    class Refusing(Recorded):
        def delete_state(self, resource_key: str) -> bool:
            raise RuntimeError("no connection")

    storage = Refusing()
    eng = Engine(repository, queue, {"picky": Picky()}, circuit_factory=factory_over(storage))
    wf = eng.run(broken_stages(1))
    assert wf.status == S.SUCCEEDED and not eng.errors, show(wf, eng)
    assert storage.kept


def test_a_call_that_ends_after_its_workflow_stores_nothing() -> None:
    storage = Recorded()
    factory = factory_over(storage)
    circuit = factory.get_circuit("wf", "shell")
    factory.clear_workflow_circuits("wf")
    fail(circuit, 1)
    assert not storage.kept
