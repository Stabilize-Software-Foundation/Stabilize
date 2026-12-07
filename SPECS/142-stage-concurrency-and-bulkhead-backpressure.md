# 142: stage concurrency limits and bulkhead back-pressure (stabilize 0.39.0)

Ticket: #142 (closed 2026-12-07, released in 0.39.0; the measured result per E-line is in the ticket's closing comment). Source: an audit of a consumer that runs a rolling-pull loop because
`MultiInstanceBuilder` has no `max_concurrency`. Plan approved 2026-12-06.

## Faults (read from source at c72f130, 0.38.0 + 13 commits)

| # | Fault | Where |
|---|---|---|
| F1 | No per-group concurrency cap. Every multi-instance stage requires only the parent, so all instances start together. | `stages/multi_instance_builder.py`, `models/multi_instance.py:34` |
| F2 | `mutex_key` is capacity 1 only, and a blocked stage is re-queued every `retry_delay` (15 s). It starts up to 15 s after the holder finishes. | `handlers/start_stage/starting.py:153-167, 261-283` |
| F3 | The task timeout runs from bulkhead submission, not from when the task starts. A task that waits its whole timeout for a slot is cancelled without running. | `bulkman/threading.py:473` via `resilience/bulkheads.py:138` |
| F4 | A slot wait that expires inside bulkman comes back as `BulkheadTimeoutError` and is reported as `TaskTimeoutError` for a task that never ran. | `resilience/executor.py:108-110, 153-170` |
| F5 | `BulkheadFullError` becomes a `TransientError` and uses one of the task's attempts (default 10). Ten capacity rejections make the task TERMINAL without one execution. | `handlers/run_task/error.py:155-158` |
| F6 | A `RunTask` waiting for a bulkhead slot holds a processor worker thread. With `max_workers=10` and a bulkhead of 3 or 5, the waiters starve every other message. | `resilience/executor.py:93`, `queue/processor/poll_loop.py:114-123` |
| F7 | Custom task classes share one default bulkhead, hard-coded to 5 concurrent / 20 queued. It cannot be configured. | `resilience/bulkheads.py:84-89` |
| F8 | Stage start never checks the status of its workflow. A delayed or re-queued `StartStage` (today a mutex waiter) starts a NOT_STARTED stage after its workflow ended TERMINAL: the stage is planned, set RUNNING with a `start_time`, then CANCELED by the RunTask guard. Found while writing the tests, 2026-12-06. | `handlers/start_stage/starting.py` (`_start_if_ready`) |

The auditor's second point (30 sub-100 ms probes per tool call stay inside `Task.execute()`) is
correct and is not a defect: a one-stage workflow costs 7 messages and 48 transactions
(`SPECS/116`). It gets a documented boundary, no code.

## Decisions

1. **One general primitive, not an MI-only option.** `StageExecution.concurrency_key` +
   `concurrency_limit` (a counting semaphore scoped to one workflow, like `mutex_key`).
   `MultiInstanceBuilder(max_concurrency=N)` sets it on the instances.
2. **No schema change.** The two fields persist through `context` (`_concurrency_key`,
   `_concurrency_limit`), the way `output_reducers` already does (`models/stage/stage.py:128-137`).
   Occupancy is counted from stage rows, so there is no counter that can leak.
3. **No new message type.** A waiting stage is woken with an ordinary `StartStage`. A 0.38
   worker sharing the queue can decode everything.
4. **Mutex keeps its claim logic.** Only its wake-up changes (event instead of 15 s poll).
5. **P5 (bulkhead-aware claiming, fixes F6) touches the claim statement.** It is the riskiest
   package and is independent: P1-P4 are complete without it. I recommend shipping it; cut it
   here if you want the claim path left alone this release.
6. **`cancel_remaining` stays refused (#35).** With a cap it could cancel only waiting
   instances, never running ones; that is a partial behaviour under a name that promises more.
   Its refusal text is corrected, because "every instance is dispatched when the parent
   completes" stops being true.
7. **Release.** The work ships as 0.39.0 at the end of this plan, after the full gate and the
   open-ticket sweep. Approving the plan approves that release and its peer mail.

## EARS spec

Cap (P1)
- E1. Where stages of one workflow declare `concurrency_key` K with `concurrency_limit` N >= 1,
  the engine shall hold at most N of them in RUNNING, PAUSED, SUSPENDED or REDIRECT at any instant.
- E2. While N stages of K occupy slots, when `StartStage` is delivered for another stage of K,
  the engine shall leave it NOT_STARTED, record `_concurrency_waiting_since`, and keep exactly
  one queued `StartStage` for it.
- E3. When a stage of K stops occupying a slot (SUCCEEDED, FAILED_CONTINUE, SKIPPED, CANCELED,
  STOPPED, or a reset to NOT_STARTED), the engine shall start waiting stages of K up to the
  free slots, longest wait first, without waiting for a re-check delay.
- E4. If that wake is lost (process killed between the completion commit and the wake, or the
  completion was handled by a pre-0.39 worker), then the waiting stage shall start at its next
  re-check, at most 300 s later (`STABILIZE_STAGE_SLOT_RECHECK_MAX_S`), or at a recovery sweep.
- E5. If a stage declares a key with a limit that is not an integer of 1 or more, a limit
  without a key, or two stages of one workflow declare one key with different limits, then
  `Workflow` construction shall raise `ValueError` naming the key and the stages.
- E6. `MultiInstanceBuilder.create_fixed`, `create_from_context`, `create_from_collection` and
  `create_dynamic` shall accept `max_concurrency` (default 0 = unlimited); an instance, built or
  added later by `add_multi_instance` / `AddMultiInstance`, shall carry key `mi:<parent ref_id>`
  and that limit.
- E7. Where no stage of a workflow declares a key, the engine shall issue the same statements as
  0.38.0 (`tests/test_query_budget.py` numbers unchanged) and write no new context key.
- E8. The engine shall need no schema change and shall push no message type absent from 0.38.0.
- E8a. The cap shall change when a stage starts and never which stages run:
  - A stage that waits for a slot counts as active when the workflow's final status is decided,
    so a workflow is not concluded while stages wait (one canceled holder does not end it).
  - If a holder ends TERMINAL, then the engine shall not wake the stages that wait: the workflow
    ends TERMINAL and they stay NOT_STARTED, like any stage that never started.
  - If the workflow is canceled, then the stages that wait shall end CANCELED without starting.
  - If a woken stage is blocked on a `mutex_key`, then it shall leave the line and the next
    waiting stage shall take the slot.
  - A synthetic stage shall not inherit the concurrency key of its parent.
- E8b. If `StartStage` is delivered for a NOT_STARTED stage whose workflow is in a complete
  status, then the engine shall leave the stage NOT_STARTED with no `start_time`, mark the
  delivery processed and queue nothing for it (F8). A restart reopens the workflow to RUNNING
  in the transaction that queues the `StartStage`, so it is not refused.

Mutex (P2)
- E9. When the holder of a `mutex_key` completes, a stage blocked on that key shall start
  without waiting for `retry_delay`. Mutual exclusion shall hold as in 0.38.0.

Bulkhead (P3, P4)
- E10. The task timeout shall count from the moment the task function starts. A task that waits
  W seconds for a slot and runs R seconds shall succeed whenever R is below its timeout, for any W.
- E11. If a task cannot get a bulkhead slot (bulkhead full, slot wait expired), then the engine
  shall re-queue its `RunTask` with `retry_count` unchanged, record no retry event and no
  timeout, and run it when capacity returns. A task refused 12 times and then run shall SUCCEED.
- E12. A task that raises `TransientError` itself shall still stop after `max_attempts`
  executions (`probe_transient_retry_bounded` stays green).
- E13. `ResilienceConfig` shall carry `default_bulkhead` (default 5 concurrent, 20 queued, as
  today), settable by `STABILIZE_BULKHEAD_DEFAULT_MAX_CONCURRENT`, and
  `STABILIZE_BULKHEAD_<TYPE>_MAX_CONCURRENT` shall work for any task type name.
- E14. The engine shall record `task_bulkhead_wait_seconds` per task and log at INFO a wait
  above 1 s, naming the bulkhead and its limit.

Claiming (P5)
- E15. While a bulkhead has no free execution slot, the QueueProcessor shall claim no `RunTask`
  for its task types and shall keep claiming every other message. With `max_workers=4`, a
  bulkhead of 1 and 4 queued slow tasks of that type, a second workflow of another type shall
  complete while the first slow task is still running.
- E16. While no bulkhead is saturated, the claim statement shall be the 0.38.0 statement, text
  for text. `STABILIZE_PROCESSOR_BULKHEAD_AWARE_CLAIM=0` shall restore 0.38.0 claiming.
- E17. A `RunTask` claimed beyond the free slots shall be released with its attempt restored.

Docs (P6)
- E18. `docs/guide/flow_control.rst`, `docs/guide/resilience.rst`, `docs/api/*`, the CLI prompt
  text and the changelog shall describe E1-E17, the upgrade rule (the cap is enforced once every
  processor runs 0.39.0) and where the stage boundary belongs (sub-second calls stay in a task).

## Synthesis

TECHNICAL PROBLEMS (implementation order)
1. Admission control over a counted resource under concurrent writers (E1, E2).
2. Wake-up of waiters without a lost wake-up or a poll (E3, E4, E9).
3. Separating time spent waiting for capacity from time spent running (E10, E11).
4. Scheduling: claiming only work that can run now (E15-E17).

SOLUTION DOMAINS
- Admission: this codebase's own workflow admission, `handlers/admission.py` (advisory lock,
  count under the lock, promote oldest waiter). Reused at stage level.
- Counting semaphore, mutex as its N=1 case (WCP-17/39/40 already in the engine).
- Wake-up: condition signalled on state change with a timed fallback (the choice recorded in
  `SPECS/116`, "Wake-up").
- Bulkhead with a bounded queue: bulkman (house tool). Used through its public `execute()` and
  `Future`; nothing is re-implemented.
- Claim filtering: `FOR UPDATE SKIP LOCKED` with a predicate (River, Oban queue-per-kind limits).

ALTERNATIVES
- Where the limit lives: stage-level key + limit [CHOSEN: covers MI, plain parallel stages and
  shared resources with one mechanism] vs `MultiInstanceConfig` only [REJECTED: dynamic
  instances and non-MI fan-outs would need a second mechanism] vs the task bulkhead [REJECTED:
  per process, not per group; waiting stages read RUNNING; F3-F6].
- Occupancy: count stage rows by status under the group lock [CHOSEN: nothing to leak, every
  exit path is covered by the status write itself] vs slot rows in `stage_claims` [REJECTED:
  needs a release on each of about 15 terminal paths; one missed path is a permanent leak] vs
  a counter column [REJECTED: schema change, same leak].
- Persistence: context keys [CHOSEN: no DDL for CI, Trace, Casebound] vs two columns
  [REJECTED: a migration every consumer must run, for a per-workflow scan that the
  `execution_id` index already serves].
- Wake carrier: `StartStage` for the waiter [CHOSEN] vs a new `StartWaitingStages` message
  [REJECTED: a 0.38 worker dead-letters an unknown type, stranding the waiters].
- Wake timing: own transaction right after the completion commits, lock first, plus a re-check
  message per waiter with a doubling delay capped at 300 s [CHOSEN: one lock per transaction so
  no deadlock, bounded delay after a crash, safe against old workers] vs inside the completion
  transaction [REJECTED: takes the group lock while holding stage rows; deadlocks against an
  admission that holds the lock and wants one of those rows] vs no fallback, recovery only
  [REJECTED: `recovery_interval_seconds` defaults to 0, so a lost wake would hang].
- Timeout from start: wrap the callable with a started event over `bulkhead.execute()`
  [CHOSEN: bulkman public API only] vs a bulkman change [REJECTED for now: another repo; the
  finding goes to bulkman's agent over AgentBus at release].
- Capacity refusal: re-queue with the attempt count untouched [CHOSEN] vs raising
  `max_attempts` [REJECTED: moves the cliff].
- F6: exclude saturated task types in the claim [CHOSEN: no writes while waiting] vs claim then
  defer with a delay [REJECTED: one transaction per waiting message per delay, about 100 per
  second for a 500-message backlog at 5 s] vs keep blocking [REJECTED: F6 stands].

## Falsification

Every test is written to fail first, for its stated reason, and the red is observed on CI
before the fix commit (no test runs on vm-1; `STABILIZE_TEST_DSN` set on every run; one
PostgreSQL run at a time).

Red on published 0.38.0 (`audit/evaluations/expect/0.38.0.tests`, each with marker and control):
- F3: bulkhead 1, two tasks of 1 s, timeout 1.5 s. Control: bulkhead 2, both succeed.
- F5: a bulkhead held full for 12 refusals, then freed. Marker: TERMINAL after 0 executions.
  Control: the same task with a free bulkhead succeeds.
- F2: mutex holder runs 1 s, `retry_delay` 30 s. Marker: the blocked stage is NOT_STARTED 5 s
  after the holder finished. Control: both stages SUCCEEDED eventually, never RUNNING together.
- F6: the E15 scenario. Marker: the second workflow is not complete while slow tasks run.

New API, absent in 0.38.0 (`expect/0.38.0.new-api`), proven red by engine mutants with manual
diffs in `audit/redproof/manual/`, written before the implementation:
- admission removed: observed peak above N.
- wake removed, re-check at 60 s: 18 stages of 0.2 s at N=6 do not finish in 30 s.
- wake and re-check both removed: stages never start (the release direction).
- park re-queues twice: more than one queued `StartStage` per waiter.
- lock removed: peak above N under two processors.
- one mutant per exit path that skips its wake: cancel, skip, TERMINAL, stop, jump reset, removal.

New probe `audit/evaluations/probe_stage_concurrency.py`, on SQLite and PostgreSQL, modelled on
`probe_concurrency_limit.py`, with RUNNING counts read through `store.retrieve`:
- A block: 18 instances, N=6, 8 workers, two processors, 3 rounds; peak <= 6.
- B release: all 18 SUCCEEDED, and in less than the re-check delay.
- C lost wake: the process is killed between completion commit and wake; the waiter starts at
  its re-check. D control without the kill.
- E old worker: published 0.38.0 completes a slot holder (extends `probe_mixed_fleet.py`); the
  waiter starts at its re-check.
- F every exit path frees a slot. G dynamic adds respect N. H N-of-M join with a cap.
- I unkeyed control: statement count equals 0.38.0.
New probe `probe_bulkhead_backpressure.py` for E10-E12 and E15, same A/control shape.

Both probes are added to `RED_REGISTER.md` only with their observed red. Existing gates that
must stay green: `test_query_budget.py`, `probe_transient_retry_bounded`, `probe_concurrency_limit`,
`test_mutex_deferred_choice_race.py`, the dynamic multi-instance tests, `probe_mixed_fleet`,
the `bench` job (E16).


## Changes since approval (2026-12-06)

- F8 added, with E8b. It is fixed in this release because a capped fan-out makes it common:
  every waiting stage has a queued `StartStage` when its workflow ends.
- E8a states the rule the wake follows. The wake has one code path, in the store hook, keyed on
  the status a stage is stored with. The plan listed one mutant per exit path (cancel, skip,
  TERMINAL, stop, jump reset, removal); with one code path that is one mutant of the hook, and
  the exits are covered by tests for complete, failed-continue and cancel plus probe block F.
- E5 also refuses a limit without a key and a limit that is not an integer.
- Lint and type-check run in CI, not on the workstation (the plan said `make lint` locally).
- Manual mutant diffs are written with each fix, not before it: a diff needs the fixed source to
  apply to. The red run on the unfixed branch and on published 0.38.0 comes first, as planned.
- The falsify baseline moves from 0.37.0 to 0.38.0 (`.rodmena/ci.yml`, `expect/0.38.0.*`).
- Continuation (a `RunTask` pushed claimed by its own transaction, up to 16 hops) bypasses the
  poll, so P5 also needs the RunTask handler to hand back a task whose bulkhead is saturated.
  It does so only under the threaded processor with the exclusion active; `poll_one`, `drive`
  and `process_one` keep waiting for the slot.
- E3 no longer lists removal: `remove_stage` is called only for the on-failure children of a
  completed stage on restart, and those hold no slot.
- The wake does not fire after a TERMINAL holder, nor in a canceled or completed workflow; the
  mutex wake fires only after SUCCEEDED, FAILED_CONTINUE or SKIPPED. Reason: a stage stored
  TERMINAL precedes the workflow's own TERMINAL by a few messages, and a wake in that window
  would start a stage in a workflow that is ending (the F8 test caught this in design).
- `CompleteWorkflowHandler._determine_final_status` counts stages that wait for a slot as
  active (contract change; its only caller is the handler itself).
- F9 (found 2026-12-06): `create_from_context` and `create_from_collection` set
  `mi_config.count_from_context` / `collection_from_context`, then `create_fixed` replaced the
  config and the two fields were lost. Nothing in the engine reads them. Fixed with the builders.
- The re-check delay grows with how long the stage has waited (handler retry delay up to
  `stage_slot_recheck_max_seconds`), not with `retry_count`: a `StartStage` whose `retry_count`
  passes `max_stage_wait_retries` can be failed TERMINAL by the not-ready path.
- F10 (found 2026-12-06, by reading bulkman 2.0.4): a forced shutdown cancels the calls still
  queued in a bulkhead; the handler waiting on one receives `concurrent.futures.CancelledError`,
  which `is_transient` does not classify, so a task that never ran is marked TERMINAL. Fixed with
  E10: a call that ended before it started raises `BulkheadShutdownError` when the manager is
  shut down (retried as the dispatch race already is), `BulkheadCapacityError` otherwise.
  E10b. If a bulkhead call is cancelled by shutdown before its function starts, then the engine
  shall raise `TransientError`, not fail the task.
- E10a (boundary, stated): `stageTimeoutMs` stays the stage's budget from the moment the stage
  starts, checked when its `RunTask` is delivered. Time a RUNNING stage spends waiting for a
  bulkhead slot counts toward it, as in 0.38.0. A stage held back by `concurrency_limit` is
  NOT_STARTED and its budget has not begun; that is the tool for holding work back.
- E11 detail: the in-worker wait for a slot is bounded by `ResilienceConfig.bulkhead_wait_seconds`
  (30, `STABILIZE_BULKHEAD_WAIT_S`); after it the call is cancelled in bulkman's queue and the
  `RunTask` is re-queued 5 s later. A capacity error raised by the task function itself is
  converted to a plain `TransientError` and spends an attempt (E12).
- E13 detail: a configured bulkhead name matches a task type exactly, or when both give the same
  name once upper-cased with every character outside A-Z and 0-9 replaced by `_`
  (`fetch-page` and `fetch_page` share `STABILIZE_BULKHEAD_FETCH_PAGE_MAX_CONCURRENT`). A value
  that is not an integer of 1 or more raises `ValueError` naming the variable. Contract change:
  a task type that differs from a configured name only in case or punctuation now uses that
  bulkhead; in 0.38.0 it used the default one.
- P5 as built: the hand-back sits in the chain runner (`queue/processor/continuation.py`), the
  one place every message a worker handles passes through, polled or continued. Before a
  `RunTask` is handled the worker reserves an execution slot of its bulkhead
  (`TaskBulkheadManager.reserve`); with none free the message is released, attempt restored
  (E17), and the claim leaves that task type out (`poll_many(limit, skip=...)`) until a slot
  frees, which signals the poll loop. Free slots = limit − bulkman in-flight − reservations not
  yet submitted, so a task that timed out and is still running keeps its slot counted. The
  RunTask handler itself is unchanged by P5. Only task types the manager has seen are skipped; an
  unseen type costs one claim and release. Queue classes that do not set `skips_task_types`
  keep 0.38.0 claiming, and so does `bulkhead_aware_claim=False`.
- P5 cost, to be measured by the probe: with a type skipped, the claim's inner SELECT reads past
  that type's queued `RunTask` rows on every poll.
- F11 (found 2026-12-06, on pipeline 8717): a bulkhead refusal passes through the workflow's
  circuit breaker as a failure. `BulkheadFullError` is not transient by type or name, so
  `_should_trip_circuit` counts it; the default threshold `Fraction(5, 10)` reduces to 1/2 and
  resilient-circuit sizes its window by the denominator, so two refusals open the circuit for
  30 s. Each delivery during the cooldown is a "Circuit breaker open" `TransientError` that spends
  an attempt. Same in 0.38.0. Found because the capacity test, freed after two refusals, did not
  run its task.
  E11a. If a bulkhead call is not started (bulkhead full, slot wait expired, manager shut down),
  then the circuit breaker shall record neither a failure nor a success for it.
  Built in `resilience/executor.py`: the refusal leaves the circuit's wrapper as a
  `CallNotStartedError(BaseException)`, which the wrapper does not record, and is re-raised as the
  original error outside it. ALTERNATIVES: carry the refusal past the wrapper [CHOSEN: no mark
  either way] vs classify it as transient in `_should_trip_circuit` [REJECTED: the wrapper then
  records a success, which closes a half-open circuit on a call that never ran] vs check capacity
  before entering the circuit [REJECTED: the slot wait happens after submission].
- Test correction (2026-12-06): `max_attempts` is queue metadata and is dropped when a message
  is pushed, so the two capacity tests that set `max_attempts=2` on a re-pushed `RunTask` ran
  with the budget of 10. They now use that budget: 12 refusals, then one run (E11); a task that
  raises the capacity error itself ends TERMINAL after 10 executions (E12). The 0.38.0 marker is
  "TERMINAL after 0 executions". New pin: a refused `RunTask` is due again 5 s later.
- Separate ticket, not part of #142: the circuit window follows the reduced denominator of
  `circuit_failure_threshold` (0.5 gives a window of 2, 0.3 a window of 10).
