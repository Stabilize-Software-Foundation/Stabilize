# 147: workflow row held across several round trips

Ticket: #147 (issuedb). Reported by faultline-engine on AgentBus, thread `01M9AB25XD6V7F7N7Z9T418JV7`, 2026-12-08
(FaultLine #48, second report).

State: SUSPECTED, not reproduced.

## Report

On f01 (PostgreSQL 18, 95 ms from the FaultLine host, stabilize 0.39.0) three sessions waited 1,428, 1,420 and
1,244 ms on one `pipeline_executions` row when an engagement finished its last stage. FaultLine infers about 15
statements under the lock and suggests taking the row lock late, or sending the statements under it together.

## EARS spec

- E1. The probe `audit/evaluations/probe_round_trips_per_stage.py` shall print, for published 0.39.0 (falsify job)
  and for the checkout (fleet job), the round trips the process sends between a transaction's UPDATE of a
  `pipeline_executions` row and the end of that transaction, without and with event sourcing (block F, printed,
  not judged).
- E2. While a transaction holds a `pipeline_executions` row it has updated, the engine shall send at most N round
  trips before the transaction ends. N has no value yet: it is set from E1's measurement, and until then this line
  decides nothing.
- E3. If E1 shows more round trips under that lock than the UPDATE, the acknowledgement of the handled message and
  the COMMIT, then the cause shall be named per statement before a change is designed.

## What is known

- Engine statements that lock the row: `update_workflow_status` (`handlers/base.py::claim_workflow_status`, called
  from `start_workflow`, `complete_workflow`, `workflow_control`, `admission` and `orchestrator`),
  `set_config_version`, `store.update_status`, pause, resume and cancel. No `SELECT ... FOR UPDATE` on the table.
- In the bench trace of pipelines 9060 (0.39.0) and 9088 (0.40.0) the `CompleteWorkflow` transaction sends the
  UPDATE, the queue DELETE and COMMIT: two round trips after the UPDATE on both releases. That trace has no event
  sourcing and one final stage.
- Candidate cause on 0.39.0, from the code: a read inside the transaction borrowed a second connection (`BEGIN`,
  arm, SELECT, `COMMIT`, and a wait when the pool was full) while the first held the row. #146 removed that in
  0.40.0. Not shown for this row.

## Synthesis

Technical problems:

1. Measuring lock hold time in round trips, per transaction, on both releases.
2. Shortening it, if the measurement shows a hold beyond the writes the transaction needs.

Solution domains:

- Lock ordering inside a transaction (PostgreSQL manual, explicit locking).
- Statement batching through psycopg pipeline mode, already used for transaction starts and loads (SPECS/117).

Alternatives, not decided; they wait for E1:

- Take the workflow row last in the transaction [candidate: shortest hold; changes the lock order against handlers
  that take the workflow row first, deadlock risk to be analysed].
- Send the writes of a message in one pipeline [candidate: the remaining direction of #117; changes where a
  failing statement surfaces].
- No change [candidate: if 0.40.0 holds the row for the writes only].

## 2026-12-11: E1 on the checkout (pipeline 9103, fleet job 45375)

Block F on 0.40.0, a chain with one first and one last stage, three workflows:

- without event sourcing: 2, 2, 2, 3, 3 and 4 round trips after a status update, 2 after each `config_version`
  update;
- with event sourcing: 4, 4, 4, 6, 7 and 7 after a status update, 2 after each `config_version` update.

The 2 without event sourcing matches the bench trace of `CompleteWorkflow` (the queue DELETE and COMMIT), which
shows the counter counts what the trace shows. At 95 ms a round trip, 7 round trips are about 0.67 s.

The falsify job filtered `[INFO]` lines, so the figure for published 0.39.0 was not printed in 9103.
`falsify_previous.sh` now prints them.

## 2026-12-11: E1 on published 0.39.0 (pipeline 9106, falsify job 45409)

Block F on 0.39.0, the same chain:

- without event sourcing: 2, 2, 2, 3, 3 and 3 round trips after a status update, 2 after each `config_version`
  update;
- with event sourcing: 4, 4, 4, 6, 7 and 7, and 2 after each `config_version` update.

The checkout gave the same counts in 9106 (fleet job 45415) as in 9103, with one 4 where 0.39.0 has a 3 without
event sourcing. That one round trip is not traced yet: the probe prints counts, not the statements behind them.

What this decides:

- The candidate cause written above (reads that took a second connection, #146) is not supported for this
  workload. 0.40.0 holds a workflow row for as many round trips as 0.39.0.
- The chain holds the row for at most 7 round trips (about 0.67 s at 95 ms). FaultLine's 1.4 s is about 15, so
  its workload does something the chain does not: several first stages (one StartStage push each), stages
  running or not started at completion (a CancelStage push or a stage write each), or a wait for a pool
  connection while the row is held. None of these is shown.
- E3 next: print the statements of each such transaction in block F, and run it on a workflow with several
  first stages and several last stages. Asked of FaultLine (thread `01M9AB25XD6V7F7N7Z9T418JV7`): the holder's
  statements and the shape of the engagement.

## 2026-12-11: after the release

- FaultLine (message `01M9J0VXXKMDS4ECZRR7WZ8KRS`) will send the holder's statements from `pg_blocking_pids()`
  joined to `pg_stat_activity`, and the engagement's shape, when the wait shows again on f01. That needs a real
  engagement on production. The ticket stays open until then.
- E3, first step: block F also runs workflows of 2, 2 and 6 stages that all start first and all end last, and
  prints the statements of the longest transaction that held a workflow row. By the code the start transaction
  pushes one `StartStage` for each first stage; the measurement is to show it.

## 2026-12-11: E3, first step measured (pipeline 9123: falsify job 45501 on 0.39.0, fleet job 45507 on 0.40.0)

Workflows of 2, 2 and 6 stages that all start first and all end last. Round trips after a status update:

- published 0.39.0: 2, 2, 2, 4, 4, 10 without event sourcing; 4, 4, 4, 7, 7, 13 with it;
- 0.40.0: 2, 2, 2, 4, 4, 10 without; 4, 5, 5, 7, 7, 13 with.

The statements of the longest transaction, printed by the probe: one `INSERT INTO queue_messages` for each first
stage, then the ack `DELETE`, and with event sourcing one event insert before the pushes and two after the ack.
For 6 first stages that is 7 statements and a COMMIT without event sourcing, and 10 round trips were counted;
for 2 first stages 3 statements and a COMMIT, and 4 were counted.

What this shows:

- CONFIRMED on both releases: the transaction that moves a workflow to RUNNING holds the workflow's row while it
  pushes one `StartStage` for each first stage, each in a round trip of its own. The hold grows with the number
  of first stages: 3 round trips for one, 4 for two, 10 for six (7, 7 and 13 with event sourcing).
- The 2 round trips beyond the statements for six first stages are not traced. psycopg prepares a statement at
  its fifth use on a connection and may send the prepare in a round trip of its own; that would also account for
  the single extra round trip seen earlier. This is a reading of psycopg, not a measurement.
- FaultLine's "about 15" is the size of a start with 8 first stages and event sourcing, or of a completion with
  many stages still running. Its fan-out bench used 24 parallel stages. Which transaction held its row on f01 is
  still not known.

Candidates, now concrete:

- Push the `StartStage` messages of a start in one statement (one multi-row INSERT) [candidate: the hold stops
  growing with the number of first stages; one statement text more in the queue].
- Update the workflow's status last in the start transaction [candidate: shortest hold; changes the lock order].
- Both wait for the director's decision on #147; neither is in 0.40.0.


## 2026-12-24: fixed in 0.41.0

The director asked for a release without known faults, so the hold that pipeline 9123 confirmed is fixed now.

Decision: update the workflow row last, after the stage writes and the messages of the same transaction.

- [CHOSEN] The row last. Queue inserts take no lock that another transaction waits for. `RestartStage` already
  wrote its stages before the workflow row and `CompleteWorkflow` did it the other way round. Both now lock
  stages first and the workflow row second.
- [REJECTED] One multi-row INSERT for the messages: the stage writes of a canceled workflow would still run one
  by one while the row is held.

Requirements that replace E2:

- E4. When a workflow starts, fails, is canceled or is unpaused, the engine shall hold its `pipeline_executions`
  row for a number of round trips that does not depend on the number of stages.
- E5. If a start or an end loses the row to another transaction, then the engine shall queue each message once.
- E6. When `RestartStage` opens an ended workflow again, the engine shall update the workflow row after the stage
  writes and the messages.

Transactions that update the row, each read for this change: `start_running` (start and promotion of waiting
workflows), `CompleteWorkflow`, `RestartStage`, `ResumeStage` (one message), `Orchestrator.unpause`,
`_resume_workflow` (one message), `BUFFERED`, and the start of a canceled or expired workflow (no message). The
promotion of waiting workflows updates one row for each workflow in one transaction, so its hold grows with the
number of workflows it promotes and no longer with their first stages.

Not shown: that this is the wait FaultLine saw on f01. Its holder's statements were never captured.

## VERIFICATION

The numbers are CI jobs of the gate of 0.41.0 (pipeline 10709). The stored faults ran on the same tree in pipeline 10711.

- [x] E4: `tests/test_postgres_round_trips.py::test_the_workflow_row_is_held_no_longer_for_more_stages` passed for `start`, `fail`, `cancel` and `unpause` (jobs 52663 and 52665), and its four cases fail on published 0.40.0 (job 52667). On the stored faults a start and a failure held the row for 11 round trips with 8 stages and 4 with 2, and an unpause for 10 and 3. Block F of `probe_round_trips_per_stage.py` counted 2 or 3 round trips after a status update without event sourcing and 4 or 5 with it, for workflows of up to 6 first and last stages (job 52673). 0.40.0 counted up to 10 and 13 (pipeline 9123)
- [x] E5: `test_a_start_that_loses_the_row_queues_each_first_stage_once` and `test_an_end_that_loses_the_row_cancels_each_running_stage_once` in `tests/test_workflow_row_taken_last.py` passed (jobs 52663 and 52665) and fail on their stored faults
- [x] E6: the `restart` mode of the random workflows on PostgreSQL shows 0 of 150 workflows that differ, with 638 restarts, 300 of them of ended workflows (job 52673). The order of the statements was read in the code and has no test of its own

FaultLine was told on 2026-12-24 that the holder on f01 is still unknown, and was asked for its statements if the wait shows again on 0.41.0 (AgentBus thread `01MA8JDTQ91C05MEDJTSM39C2Z`).
