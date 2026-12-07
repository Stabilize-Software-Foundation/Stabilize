# 143: the circuit breaker window follows the reduced fraction

Ticket #143. Found 2026-12-06 while fixing #142 F11. Read from source, then reproduced on published 0.38.0 in CI (pipeline 8720, falsify job 43438). Closed 2026-12-07, released in 0.39.0.
Fixed in 0.39.0: the director's message of 2026-12-06 ("we'll release when all are done") puts every known fault in the release.

## EARS spec

- E1. The WorkflowCircuitFactory shall build each circuit from two stated numbers: `circuit_failure_threshold` (a rate) and `circuit_window` (a count of calls, default 10, `STABILIZE_CIRCUIT_WINDOW`). A closed circuit shall open when its last `circuit_window` calls hold at least ceil(rate x window) failures, and not before `circuit_window` calls have been made.
- E2. With the defaults (1/2 over 10), a circuit shall stay closed through calls that fail one time in two up to 4 failures in the last 10, and shall open at the 5th failure in its last 10 calls (0.38.0: at 1 failure in the last 2).
- E3. A rate that is not a whole number of failures in the window shall round up: 1/3 over 10 opens at 4 failures.
- E4. After the cooldown, one call decides: a call that succeeds closes the circuit and a call that fails opens it for another cooldown (0.38.0: two calls, both of which had to succeed).
- E5. If `circuit_window` or `STABILIZE_CIRCUIT_WINDOW` is not an integer of 1 or more, then the engine shall raise ValueError naming it.
- E6. `ResilienceConfig.config_fingerprint()` shall be unchanged for a window of 10 and shall differ for any other window.
- E7. The engine shall need no release of resilient-circuit newer than its floor (0.8.5).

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

ALTERNATIVES
- How the window reaches resilient-circuit: an object that reports the window as its `denominator` and
  orders against a rate as failures/window, with no arithmetic [CHOSEN: resilient-circuit reads the limit in
  two ways only, `failure_limit.denominator` for the window and `failure_rate >= failure_limit`; an
  operation it does not offer raises TypeError on every Python version; needs no release of another package;
  `tests/test_circuit_window.py` drives the real library on Python 3.11 and 3.14] vs a `Fraction` subclass
  that reports the pair unreduced [REJECTED after pipeline 8722, job 43474: on Python 3.11 `Fraction`
  arithmetic reads the public numerator and denominator and assumes they are reduced, so `limit + 1/4`
  returned an unnormalised 15/20 that does not equal 3/4; 3.14 reads the private pair and was right] vs a
  window parameter in resilient-circuit [REJECTED for 0.39.0: another repository and another release to wait
  for; the finding goes to its agent with the 0.39.0 mail] vs counting the window in stabilize and giving
  the library 1/1 [REJECTED: re-implements the house tool's window] vs keeping the behaviour and documenting
  it [REJECTED: a known fault in a release].
- Default window: 10, as the default `Fraction(5, 10)` and its docstring state [CHOSEN] vs 2, as 0.38.0
  behaves [REJECTED: one failure after one success stops a task type in that workflow for 30 s, and each
  delivery during the cooldown spends an attempt].
- Half-open: one call decides, as docs/guide/resilience.rst has said [CHOSEN: `success_limit=Fraction(1, 1)`,
  the library's own setting for it] vs a window of 10 probes [REJECTED: ten calls reach a dependency that
  is still down before the circuit opens again] vs two probes as 0.38.0 behaves [REJECTED: an accident of the
  same reduction].

MIXED FLEETS
- With PostgreSQL the circuit state of a workflow is shared. A 0.38.0 worker reads it with a window of 2 and
  a 0.39.0 worker with a window of 10; resilient-circuit trims a stored call log to the reader's window. While
  both run, a circuit can be opened by the 0.38.0 worker's rule.
