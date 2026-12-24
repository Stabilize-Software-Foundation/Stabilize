from __future__ import annotations

import time
from datetime import timedelta
from typing import Any

from stabilize import (
    Orchestrator,
    QueueProcessor,
    StageExecution,
    Task,
    TaskExecution,
    TaskRegistry,
    TaskResult,
    Workflow,
)
from stabilize.resilience.config import HandlerConfig


def tasks(names: list[str]) -> list[TaskExecution]:
    last = len(names) - 1
    return [
        TaskExecution.create(f"{name}-{i}", name, stage_start=i == 0, stage_end=i == last)
        for i, name in enumerate(names)
    ]


def stage(
    ref: str,
    names: list[str] | str,
    needs: set[str] | None = None,
    context: dict[str, Any] | None = None,
    **kw: Any,
) -> StageExecution:
    if isinstance(names, str):
        names = [names]
    kw.setdefault("type", "repro")
    return StageExecution(
        ref_id=ref,
        name=ref,
        requisite_stage_ref_ids=set(needs or ()),
        context=dict(context or {}),
        tasks=tasks(names),
        **kw,
    )


class Mark(Task):
    def __init__(self) -> None:
        self.ran: list[str] = []

    def execute(self, stage: StageExecution) -> TaskResult:
        self.ran.append(stage.ref_id)
        return TaskResult.success(outputs={f"from_{stage.ref_id}": len(self.ran)})


class Engine:
    def __init__(
        self, store: Any, queue: Any, registered: dict[str, Any], circuit_factory: Any = None, **cfg: Any
    ) -> None:
        self.store = store
        self.queue = queue
        self.mark = Mark()
        registry = TaskRegistry()
        registry.register("mark", self.mark)
        for name, impl in registered.items():
            registry.register(name, impl)
        cfg.setdefault("handler_retry_delay_seconds", 0.05)
        cfg.setdefault("max_stage_wait_retries", 15)
        self.processor = QueueProcessor(
            queue,
            store=store,
            task_registry=registry,
            handler_config=HandlerConfig(**cfg),
            circuit_factory=circuit_factory,
        )
        self.processor.config.retry_delay = timedelta(milliseconds=50)
        self.errors: list[str] = []

    def start(self, stages: list[StageExecution], context: dict[str, Any] | None = None) -> str:
        wf = Workflow.create(application="repro", name="repro", stages=stages, context=context or {})
        self.store.store(wf)
        Orchestrator(self.queue, store=self.store).start(wf)
        return wf.id

    def drive(self, workflow_id: str, timeout: float = 25.0, idle: float = 1.5) -> Workflow:
        deadline = time.monotonic() + timeout
        last = time.monotonic()
        while time.monotonic() < deadline:
            try:
                worked = self.processor.process_one()
            except Exception as exc:
                self.errors.append(f"{type(exc).__name__}: {exc}")
                worked = True
            if worked:
                last = time.monotonic()
                continue
            wf = self.store.retrieve(workflow_id)
            if wf.status.is_complete or time.monotonic() - last > idle:
                break
            time.sleep(0.01)
        return self.store.retrieve(workflow_id)

    def run(self, stages: list[StageExecution], context: dict[str, Any] | None = None, **kw: Any) -> Workflow:
        return self.drive(self.start(stages, context), **kw)


def show(wf: Workflow, engine: Engine | None = None) -> str:
    """The status of the workflow and of its stages in the order of their names, for a failure message."""
    states = [(s.ref_id, s.status.name) for s in wf.stages]
    text = f"{wf.status.name} " + " ".join(f"{ref}={status}" for ref, status in sorted(states))
    if engine is not None:
        text += f" ran={engine.mark.ran} errors={engine.errors[:3]}"
    return text


def by_ref(wf: Workflow, ref: str) -> StageExecution:
    return next(s for s in wf.stages if s.ref_id == ref)


def on_read(monkeypatch: Any, repository: Any, window: str, act: Any) -> None:
    """Call *act* with the workflow id and the stage's ref_id after the store read a StartStage does in *window*."""
    before = "retrieve_to_start" if hasattr(repository, "retrieve_to_start") else "get_upstream_stages"
    name = {"before_claim": before, "after_claim": "get_merged_ancestor_outputs"}[window]
    original = getattr(repository, name)

    def read(first: str, second: str) -> Any:
        result = original(first, second)
        if name == "retrieve_to_start":
            act(second, next(s.ref_id for s in repository.retrieve(second).stages if s.id == first))
        else:
            act(first, second)
        return result

    monkeypatch.setattr(repository, name, read)
