# 143: the circuit breaker window follows the reduced fraction

Ticket #143. Found 2026-12-06 while fixing #142 F11. Read from source; not yet reproduced on CI.
Open for the director's decision; nothing is changed by #142.

## EARS spec

- The WorkflowCircuitFactory shall size a circuit's window independently of how
  `circuit_failure_threshold` reduces as a fraction; the window (calls considered) and the
  failure ratio shall each be stated by the configuration and documented with their numbers.
- If the configured ratio cannot be expressed to resilient-circuit with the configured window,
  then the engine shall refuse the configuration at startup with an error naming both values.

## Observed

- `ResilienceConfig.circuit_failure_threshold` defaults to `Fraction(5, 10)`, which Python
  reduces to 1/2. resilient-circuit sizes its execution log by `failure_limit.denominator`
  (`status.py`, `StatusClosed` and `StatusHalfOpen`), so the default window is 2 calls.
- `STABILIZE_CIRCUIT_FAILURE_THRESHOLD=0.3` gives 3/10 and a window of 10; 0.4 gives 2/5 and a
  window of 5; 1.0 gives 1/1 and a window of 1.
- With the default, a workflow's circuit for a task type opens when its last two calls hold one
  failure: one non-transient failure after any other call opens it for
  `circuit_cooldown_seconds` (30). The `ResilienceConfig` docstring says "5/10 = 50%".
- The half-open probe window is the same denominator.
- `tests/test_bulkhead_settings.py::test_calls_that_fail_open_the_circuit` and
  `::test_two_failures_in_three_calls_open_a_circuit_of_two_in_three` pin today's behaviour for
  1/2 and 2/3.

## Synthesis

TECHNICAL PROBLEMS
1. A ratio type that normalises cannot carry a window size.
2. Changing the window changes when breakers trip and recover for every consumer.

SOLUTION DOMAINS
- Circuit breaker with a sliding count window: resilient-circuit (house tool). The window is its
  concept; stabilize passes configuration.

ALTERNATIVES (undecided)
- A window parameter in resilient-circuit, passed by stabilize [RECOMMENDED: states both
  numbers; needs a resilient-circuit release and a floor on it].
- A `Fraction` subclass in stabilize that reports an unreduced denominator [works with
  resilient-circuit as published; relies on how it reads the fraction].
- Keep the behaviour and document it as it is.
