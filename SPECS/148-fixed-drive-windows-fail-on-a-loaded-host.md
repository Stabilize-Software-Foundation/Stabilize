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

## 2026-12-11: pipeline 9132 (PR 18 at f22f706), closed

Pipeline 9132 started at 08:55Z while main's pipeline 9118 still ran two manual-proof shards and four red-proof
shards. That is the load under which the mutex test failed in 9123.

- E1: the suite passed on both Python versions, 3,637 passed and 14 skipped in job 45540 (3.14), 3,626 passed and
  25 skipped in job 45542 (3.11, the job that failed in 9123). The baseline on published 0.39.0 (job 45543) passed
  with the changed tests.
- E2: the stored mutants of the mutex test went red on both backends (jobs 45555 and 45556). The proof log prints
  the failing test id and not its message. By the test's text the failure is the assertion "the slot stayed empty
  behind a stage blocked on a mutex", reached after the 20 s wait for `second` runs out. The message was not
  observed.
- E3: the 10 stored diffs of `test_fired_join_late_upstream.py` went red (jobs 45555, 45556 and 45557).
- All manual proofs of 9132: 394 of 394 ids red on their mutant, none failed (jobs 45555, 45556 and 45557, which
  took 66, 69 and 37 minutes).

Not shown: a pass under more than two pipelines at once, and a second pass under this load. One run is one sample
of a failure that showed in one run of five.

Other tests with a fixed drive window were not changed. The ticket covers the five ids that failed on a loaded
host. A further id that fails the same way gets the same change.
