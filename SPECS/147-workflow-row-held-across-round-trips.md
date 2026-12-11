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
