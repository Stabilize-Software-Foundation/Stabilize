# 148: tests with a fixed drive window fail on a loaded CI host

Ticket: #148 (issuedb). Does not change the wheel.

## EARS spec

- E1. While the CI host is loaded (two pipelines at once),
  `tests/test_stage_slots_exits.py::test_a_waiting_stage_that_is_blocked_on_a_mutex_lets_the_next_one_take_the_slot`
  shall pass: each step shall wait up to 20 s for the state it then asserts, and keep its settle window after that.
- E2. If the engine never reaches that state (its stored mutant: `leave_slot_queue` disabled), then the test shall
  fail on its own assertion with its own message, not on a `TypeError`.
- E3. The four ids of `tests/test_fired_join_late_upstream.py` that failed on a loaded host shall be examined for
  the same construct, and changed the same way where they have it.

## Observed

- Pipeline 9123 (PR 18, the 0.40.0 source), job 45499, Python 3.11, while main's pipeline 9118 ran its proof
  shards: the mutex test `[postgres]` failed with `TypeError: '<' not supported between 'int' and 'NoneType'`. The
  stage `second` had no waiting mark 2.0 s after the start. The same source passed this test in pipelines 9088,
  9103, 9106 and 9118 on both Python versions.
- Pipeline 9076, baseline job (published 0.39.0, a loaded host): the same test and 4 ids of
  `test_fired_join_late_upstream` failed (`('RUNNING', 'NOT_STARTED')` where `('RUNNING', 'SUCCEEDED')` was
  expected after 1.5 s). They passed on 0.39.0 in 9066, 9088 and 9106.

## Cause, read from the tests

`drive(processor, repository, wf.id, timeout=2.0, idle=0.5)` and `joined.run(1.5)` give the workflow a fixed time
to reach a state that needs several polls of a holding task. No engine defect is shown: the state is reached on
every unloaded run, on both releases.

## Synthesis

Solution domain: test synchronisation. Wait on the condition with a deadline, then keep the fixed settle window,
so a stage that wrongly starts later is still seen [CHOSEN] vs a longer fixed window [REJECTED: slows every run
and still fails under more load] vs a retry marker [REJECTED: hides a real failure].

## Change

- `tests/audit_support.py::drive_until(processor, repository, workflow_id, reached, timeout=20.0, drop=None)`.
- The mutex test waits for both waiting marks, for `locker` RUNNING and for `second` RUNNING before each settle
  window, and asserts that both marks exist before it compares them.
- `Joined.reach(expected, seconds)` and `Joined.wait(reached)` in `test_fired_join_late_upstream.py`; the three
  tests reach their positive states through them. The steady-state checks keep their fixed windows.

Not shown by this change: that the tests pass under a load heavier than two pipelines at once.
