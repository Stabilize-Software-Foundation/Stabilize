from __future__ import annotations

import copy
import pickle
import time
from fractions import Fraction
from typing import Any

import pytest

from stabilize.errors import TransientError
from stabilize.resilience.bulkheads import TaskBulkheadManager
from stabilize.resilience.circuits import WorkflowCircuitFactory
from stabilize.resilience.config import ResilienceConfig
from stabilize.resilience.executor import execute_with_resilience

OPEN = "Circuit breaker open"


def _broken() -> str:
    raise KeyError("the task failed")


def _ran() -> str:
    return "ran"


def _answers(config: ResilienceConfig, calls: list[str]) -> list[str]:
    manager = TaskBulkheadManager(config)
    circuit = WorkflowCircuitFactory(config).get_circuit("wf", "http")
    answers: list[str] = []
    try:
        for call in calls:
            if call == "cooldown":
                time.sleep(config.circuit_cooldown_seconds + 0.2)
                continue
            try:
                func = _broken if call == "fails" else _ran
                answers.append(str(execute_with_resilience(manager, circuit, "http", func, (), timeout=5.0)))
            except TransientError as refused:
                answers.append(str(refused).split(" for ")[0])
            except KeyError:
                answers.append("failed")
    finally:
        manager.shutdown(wait=False)
    return answers


def _config(**settings: Any) -> ResilienceConfig:
    if "circuit_window" in settings and "circuit_window" not in ResilienceConfig.__dataclass_fields__:
        pytest.fail("ResilienceConfig has no circuit_window")
    return ResilienceConfig(database_url=None, **settings)


def test_one_failure_in_two_calls_leaves_the_default_circuit_closed() -> None:
    answers = _answers(_config(), ["runs", "fails", "runs", "fails", "runs"])
    assert answers == ["ran", "failed", "ran", "failed", "ran"], (
        f"with the default settings, calls that failed one time in two were answered {answers}"
    )


def test_calls_that_succeed_are_answered_by_the_default_circuit() -> None:
    assert _answers(_config(), ["runs"] * 5) == ["ran"] * 5


def test_the_default_circuit_opens_at_the_fifth_failure_in_its_last_ten_calls() -> None:
    answers = _answers(_config(), ["fails"] * 4 + ["runs"] * 5 + ["fails", "runs"])
    assert answers == ["failed"] * 4 + ["ran"] * 5 + ["failed", OPEN], (
        f"with the default settings, five failures in ten calls were answered {answers}"
    )


def test_the_default_circuit_stays_closed_until_ten_calls_are_recorded() -> None:
    answers = _answers(_config(), ["fails"] * 10 + ["runs"])
    assert answers == ["failed"] * 10 + [OPEN], answers


def test_four_failures_in_the_last_ten_calls_leave_the_default_circuit_closed() -> None:
    answers = _answers(_config(), ["fails"] * 4 + ["runs"] * 6 + ["runs"])
    assert answers == ["failed"] * 4 + ["ran"] * 7


def test_a_failure_that_left_the_window_no_longer_counts() -> None:
    answers = _answers(_config(), ["fails"] * 4 + ["runs"] * 6 + ["fails", "runs"])
    assert answers == ["failed"] * 4 + ["ran"] * 6 + ["failed", "ran"]


def test_the_window_is_the_number_of_calls_the_config_names() -> None:
    config = _config(circuit_window=4)
    assert _answers(config, ["runs", "runs", "fails", "fails", "runs"]) == ["ran", "ran", "failed", "failed", OPEN]
    assert _answers(config, ["fails", "runs", "runs", "runs", "fails", "runs"]) == [
        "failed",
        "ran",
        "ran",
        "ran",
        "failed",
        "ran",
    ]


def test_a_rate_that_is_not_a_whole_number_of_the_window_opens_at_the_next_whole_failure() -> None:
    config = _config(circuit_failure_threshold=Fraction(1, 3), circuit_window=10)
    three = _answers(config, ["runs"] * 7 + ["fails"] * 3 + ["runs"])
    assert three == ["ran"] * 7 + ["failed"] * 3 + ["ran"], three
    four = _answers(config, ["runs"] * 6 + ["fails"] * 4 + ["runs"])
    assert four == ["ran"] * 6 + ["failed"] * 4 + [OPEN], four


def _opened(*after: str) -> list[str]:
    config = _config(
        circuit_failure_threshold=Fraction(1, 2),
        circuit_cooldown_seconds=0.4,
        **({"circuit_window": 2} if "circuit_window" in ResilienceConfig.__dataclass_fields__ else {}),
    )
    answers = _answers(config, ["fails", "fails", "runs", "cooldown", *after])
    assert answers[:3] == ["failed", "failed", OPEN], answers
    return answers[3:]


def test_one_call_that_succeeds_after_the_cooldown_closes_the_circuit() -> None:
    answers = _opened("runs", "fails", "runs")
    assert answers == ["ran", "failed", "ran"], (
        f"after the cooldown, a call that succeeded and one that failed were answered {answers}"
    )


def test_a_call_that_fails_after_the_cooldown_opens_the_circuit_again() -> None:
    assert _opened("fails", "runs") == ["failed", OPEN]


def test_the_window_comes_from_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STABILIZE_CIRCUIT_WINDOW", "4")
    config = ResilienceConfig.from_env()
    assert getattr(config, "circuit_window", None) == 4
    assert ResilienceConfig().circuit_window == 10


@pytest.mark.parametrize("value", ["0", "-3", "ten"])
def test_a_window_below_one_in_the_environment_is_refused_by_name(monkeypatch: pytest.MonkeyPatch, value: str) -> None:
    monkeypatch.setenv("STABILIZE_CIRCUIT_WINDOW", value)
    try:
        ResilienceConfig.from_env()
    except ValueError as refusal:
        assert "STABILIZE_CIRCUIT_WINDOW" in str(refusal)
        return
    pytest.fail(f"from_env accepted the circuit window {value!r}")


@pytest.mark.parametrize("window", [0, -1])
def test_a_window_below_one_in_the_config_is_refused(window: int) -> None:
    with pytest.raises(ValueError, match="circuit_window"):
        WorkflowCircuitFactory(_config(circuit_window=window)).get_circuit("wf", "http")


def test_a_window_other_than_ten_changes_the_config_fingerprint() -> None:
    assert _config(circuit_window=4).config_fingerprint() != _config().config_fingerprint()
    assert _config(circuit_window=10).config_fingerprint() == _config().config_fingerprint()


def test_the_limit_a_circuit_is_built_with_keeps_its_rate_and_its_window() -> None:
    circuit = WorkflowCircuitFactory(_config()).get_circuit("wf", "http")
    limit = circuit.failure_limit
    assert (limit.numerator, limit.denominator) == (5, 10), (limit.numerator, limit.denominator)
    assert Fraction(5, 10) >= limit
    assert not Fraction(4, 10) >= limit
    assert Fraction(4, 10) < limit
    assert not Fraction(5, 10) < limit
    assert limit <= Fraction(1, 2)
    assert not limit <= Fraction(4, 10)
    assert limit > Fraction(4, 10)
    assert not limit > Fraction(1, 2)
    same = type(limit)(Fraction(1, 2), 10)
    assert limit == same
    assert hash(limit) == hash(same)
    assert limit != type(limit)(Fraction(1, 2), 4)
    assert limit != Fraction(1, 2)
    with pytest.raises(TypeError):
        limit + Fraction(1, 4)
    assert copy.deepcopy(limit) == limit
    assert pickle.loads(pickle.dumps(limit)) == limit
    assert circuit.success_limit == Fraction(1, 1)
    third = WorkflowCircuitFactory(_config(circuit_failure_threshold=Fraction(1, 3))).get_circuit("wf", "http")
    assert (third.failure_limit.numerator, third.failure_limit.denominator) == (4, 10)
