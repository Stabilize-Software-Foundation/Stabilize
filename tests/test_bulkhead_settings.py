from __future__ import annotations

import logging
import threading
import time
from fractions import Fraction
from typing import Any

import pytest

from stabilize import metrics
from stabilize.errors import TransientError
from stabilize.metrics import MetricsProvider, get_metrics, set_metrics_provider
from stabilize.resilience.bulkheads import TaskBulkheadManager
from stabilize.resilience.circuits import WorkflowCircuitFactory
from stabilize.resilience.config import BulkheadConfig, ResilienceConfig
from stabilize.resilience.executor import execute_with_resilience


class Recording(MetricsProvider):
    def __init__(self) -> None:
        self.histograms: list[tuple[str, float, dict[str, str]]] = []

    def increment(self, name: str, value: float = 1.0, tags: dict[str, str] | None = None) -> None:
        return

    def gauge(self, name: str, value: float, tags: dict[str, str] | None = None) -> None:
        return

    def histogram(self, name: str, value: float, tags: dict[str, str] | None = None) -> None:
        self.histograms.append((name, value, dict(tags or {})))


@pytest.fixture
def recorded() -> Any:
    before = get_metrics()
    provider = Recording()
    set_metrics_provider(provider)
    yield provider
    set_metrics_provider(before)


@pytest.fixture(autouse=True)
def _env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STABILIZE_CIRCUIT_BREAKER_ENABLED", "false")


class Kept(logging.Handler):
    def __init__(self) -> None:
        super().__init__(level=logging.INFO)
        self.lines: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.lines.append(record.getMessage())


@pytest.fixture
def logged() -> Any:
    logger = logging.getLogger("stabilize.resilience.bulkheads")
    kept = Kept()
    level = logger.level
    logger.addHandler(kept)
    logger.setLevel(logging.INFO)
    yield kept.lines
    logger.removeHandler(kept)
    logger.setLevel(level)


def _limit(manager: TaskBulkheadManager, task_type: str) -> int:
    return int(manager.get(task_type).config.max_concurrent_calls)


def _from_env(monkeypatch: pytest.MonkeyPatch, **limits: str) -> TaskBulkheadManager:
    for name, value in limits.items():
        monkeypatch.setenv(f"STABILIZE_BULKHEAD_{name}_MAX_CONCURRENT", value)
    return TaskBulkheadManager(ResilienceConfig.from_env())


def test_a_task_type_named_in_the_environment_gets_its_own_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    manager = _from_env(monkeypatch, FETCH_PAGE="6")
    try:
        assert _limit(manager, "fetch_page") == 6, (
            f"a task type named in the environment got the limit {_limit(manager, 'fetch_page')}"
        )
        assert manager.get("fetch-page") is manager.get("fetch_page")
        assert manager.get("fetch_pages") is not manager.get("fetch_page")
        assert _limit(manager, "shell") == 5
    finally:
        manager.shutdown(wait=False)


def test_a_built_in_task_type_named_in_the_environment_gets_its_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    manager = _from_env(monkeypatch, SHELL="10")
    try:
        assert _limit(manager, "shell") == 10
        assert _limit(manager, "python") == 3
    finally:
        manager.shutdown(wait=False)


def test_the_default_bulkhead_takes_its_limit_from_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    manager = _from_env(monkeypatch, DEFAULT="9")
    try:
        assert _limit(manager, "anything") == 9, (
            f"the default bulkhead got the limit {_limit(manager, 'anything')} from the environment"
        )
        assert _limit(manager, "shell") == 5
    finally:
        manager.shutdown(wait=False)


def test_the_default_bulkhead_takes_its_limit_from_the_config() -> None:
    if "default_bulkhead" not in ResilienceConfig.__dataclass_fields__:
        pytest.fail("ResilienceConfig has no default_bulkhead")
    default = BulkheadConfig(max_concurrent=2, max_queue_size=7)
    manager = TaskBulkheadManager(ResilienceConfig(default_bulkhead=default))
    try:
        assert _limit(manager, "anything") == 2
        assert manager.get("anything").config.max_queue_size == 7
    finally:
        manager.shutdown(wait=False)


def test_an_unconfigured_task_type_shares_the_default_bulkhead_of_five() -> None:
    manager = TaskBulkheadManager(ResilienceConfig())
    try:
        assert manager.get("one") is manager.get("another")
        assert _limit(manager, "one") == 5
        assert manager.get("one").config.max_queue_size == 20
    finally:
        manager.shutdown(wait=False)


@pytest.mark.parametrize("value", ["0", "-2", "many"])
def test_a_limit_below_one_in_the_environment_is_refused_by_name(monkeypatch: pytest.MonkeyPatch, value: str) -> None:
    monkeypatch.setenv("STABILIZE_BULKHEAD_FETCH_PAGE_MAX_CONCURRENT", value)
    try:
        ResilienceConfig.from_env()
    except ValueError as refusal:
        assert "STABILIZE_BULKHEAD_FETCH_PAGE_MAX_CONCURRENT" in str(refusal)
        return
    pytest.fail(f"from_env accepted the bulkhead limit {value!r}")


def _wait_behind(seconds: float) -> None:
    manager = TaskBulkheadManager(
        ResilienceConfig(bulkheads=(("slow", BulkheadConfig(max_concurrent=1)),), database_url=None)
    )

    def work() -> str:
        time.sleep(seconds)
        return "done"

    threads = [
        threading.Thread(target=manager.execute_with_timeout, args=("slow", work), kwargs={"timeout": 20.0})
        for _ in range(2)
    ]
    threads[0].start()
    time.sleep(0.1)
    threads[1].start()
    for thread in threads:
        thread.join(20)
    manager.shutdown(wait=True, timeout=5)


def test_the_wait_for_a_slot_is_recorded_and_logged(recorded: Recording, logged: list[str]) -> None:
    _wait_behind(1.4)
    waits = [(value, tags) for name, value, tags in recorded.histograms if name == "task_bulkhead_wait_seconds"]
    assert waits, "no task_bulkhead_wait_seconds was recorded"
    assert len(waits) == 2
    assert all(tags["task_type"] == "slow" for _, tags in waits)
    assert sorted(value for value, _ in waits)[0] < 0.5
    assert 1.0 < sorted(value for value, _ in waits)[1] < 5.0
    lines = [line for line in logged if "waited" in line]
    assert len(lines) == 1, lines
    assert "slow" in lines[0] and "stabilize_slow" in lines[0] and "limit 1" in lines[0]


def test_a_short_wait_is_recorded_and_not_logged(recorded: Recording, logged: list[str]) -> None:
    if "bulkhead_wait_seconds" not in ResilienceConfig.__dataclass_fields__:
        pytest.fail("ResilienceConfig has no bulkhead_wait_seconds")
    _wait_behind(0.3)
    waits = [value for name, value, _ in recorded.histograms if name == "task_bulkhead_wait_seconds"]
    assert len(waits) == 2
    assert max(waits) < 1.0
    assert [line for line in logged if "waited" in line] == []


def test_the_recording_provider_sees_a_histogram(recorded: Recording) -> None:
    metrics.histogram("probe_seconds", 1.5, task_type="slow")
    assert recorded.histograms == [("probe_seconds", 1.5, {"task_type": "slow"})]


def _second_call_at_shutdown(shut_down_first: bool) -> dict[str, Any]:
    config = ResilienceConfig(bulkheads=(("slow", BulkheadConfig(max_concurrent=1)),), database_url=None)
    manager = TaskBulkheadManager(config)
    circuit = WorkflowCircuitFactory(config).get_circuit("wf", "slow")
    gate = threading.Event()
    entered = threading.Event()
    outcome: dict[str, Any] = {}

    def hold() -> str:
        entered.set()
        gate.wait(30)
        return "held"

    def second() -> None:
        try:
            outcome["value"] = execute_with_resilience(manager, circuit, "slow", lambda: "ran", (), timeout=30.0)
        except BaseException as error:
            outcome["error"] = error

    first = threading.Thread(target=manager.execute_with_timeout, args=("slow", hold), kwargs={"timeout": 30.0})
    first.daemon = True
    first.start()
    try:
        assert entered.wait(10), "the first call did not start"
        if shut_down_first:
            manager.shutdown(wait=False)
        waiter = threading.Thread(target=second, daemon=True)
        waiter.start()
        time.sleep(0.4)
        manager.shutdown(wait=False)
        waiter.join(10)
        assert not waiter.is_alive(), "the second call did not return after the shutdown"
    finally:
        gate.set()
        first.join(10)
    return outcome


def test_a_call_cancelled_by_shutdown_before_it_started_is_retried_not_failed() -> None:
    outcome = _second_call_at_shutdown(shut_down_first=False)
    assert isinstance(outcome.get("error"), TransientError), (
        f"a call cancelled by shutdown before it started ended {outcome!r}"
    )


def test_a_call_made_after_shutdown_is_retried() -> None:
    outcome = _second_call_at_shutdown(shut_down_first=True)
    assert isinstance(outcome.get("error"), TransientError), outcome


def _broken() -> str:
    raise KeyError("the task failed")


def _ran() -> str:
    return "ran"


def _answer(manager: TaskBulkheadManager, circuit: Any, func: Any) -> str:
    try:
        return str(execute_with_resilience(manager, circuit, "slow", func, (), timeout=5.0))
    except TransientError as refused:
        return str(refused).split(" for ")[0]
    except KeyError:
        return "failed"


def _answers(config: ResilienceConfig, calls: list[str]) -> list[str]:
    manager = TaskBulkheadManager(config)
    circuit = WorkflowCircuitFactory(config).get_circuit("wf", "slow")
    gate = threading.Event()
    holder: Any = None
    answers: list[str] = []
    try:
        for call in calls:
            if call == "refused" and holder is None:
                holder = manager.get("slow").execute(gate.wait, 30)
            if call != "refused" and holder is not None:
                gate.set()
                holder.result(10)
                time.sleep(0.2)
                holder = None
            answers.append(_answer(manager, circuit, _broken if call == "fails" else _ran))
    finally:
        gate.set()
        manager.shutdown(wait=False)
    return answers


def _one_slot(threshold: Fraction) -> ResilienceConfig:
    known = "circuit_window" in ResilienceConfig.__dataclass_fields__
    window = {"circuit_window": threshold.denominator} if known else {}
    return ResilienceConfig(
        bulkheads=(("slow", BulkheadConfig(max_concurrent=1, max_queue_size=0)),),
        circuit_failure_threshold=threshold,
        database_url=None,
        **window,
    )


def test_calls_refused_for_capacity_do_not_open_the_circuit() -> None:
    answers = _answers(_one_slot(Fraction(1, 2)), ["refused"] * 4 + ["runs"])
    assert answers == ["Bulkhead full"] * 4 + ["ran"], f"calls refused for capacity were answered {answers}"


def test_calls_that_fail_open_the_circuit() -> None:
    answers = _answers(_one_slot(Fraction(1, 2)), ["fails", "fails", "runs"])
    assert answers == ["failed", "failed", "Circuit breaker open"], answers


def test_a_call_refused_for_capacity_is_not_counted_as_a_success_by_the_circuit() -> None:
    answers = _answers(_one_slot(Fraction(2, 3)), ["refused"] * 3 + ["fails", "fails", "runs"])
    assert answers == ["Bulkhead full"] * 3 + ["failed", "failed", "ran"], (
        f"after three calls refused for capacity and two that failed, the circuit answered {answers}"
    )


def test_two_failures_in_three_calls_open_a_circuit_of_two_in_three() -> None:
    answers = _answers(_one_slot(Fraction(2, 3)), ["runs", "fails", "fails", "runs"])
    assert answers == ["ran", "failed", "failed", "Circuit breaker open"], answers
