# 117: cost per message

Ticket #117. Follows E22 of `SPECS/116-processor-throughput-and-bounds.md`, which 0.35.0 did not meet.

## EARS spec

- E1. On PostgreSQL in tenancy mode, 500 preloaded one-stage workflows at 8 workers and a 50 ms poll shall complete at 3 times the published 0.34.6 rate or more, measured in one CI job with the same psycopg implementation on both sides.
- E2. The synchronous path shall issue at most 11 database round trips per message in tenancy mode (0.35.0: about 21, measured by the profile scenario of audit/evaluations/bench_processor.py).
- E3. The change shall keep every invariant of SPECS/116 (at-least-once delivery, one marking transaction per delivery, fenced ack, a mixed fleet with 0.35.0 on one queue).
- E4. If the tenant arm cannot be sent with the first statement of a transaction (a pooler without pipeline support), then the engine shall send it as its own statement, as 0.35.0 does.

## Measured on 0.35.0 (CI pipelines 6536, 6559, 6564, 6570):
- Backlog rate 4.4 to 7.9 workflows a second against 4.3 to 6.7 on 0.34.6 with pure-Python psycopg (1.0 to 1.3 times); 15.1 and 21.4 against 10.4 and 14.6 with the C implementation (1.45 times).
- About 21 round trips per message on the synchronous path, 3.9 tenant arms per message, the driver at the top of the own-time list.

## Technical problems

1. Round trips spent on reads a handler repeats (retrieve_stage is 4 SELECTs per message).
2. One tenant arm statement per transaction, 3.9 per message.
3. Driver cost per round trip (pure-Python psycopg is about twice the C implementation).

## Solution domains

- PostgreSQL extended-protocol pipelining (psycopg pipeline mode) for the arm.
- Single-statement reads with joins or JSON aggregation for the stage and its tasks.
- The existing delivery state in persistence/committed_marks.py to carry what one delivery already read.

## Alternatives

- Arm: pipeline with the first statement [candidate] vs skip the arm on read-only transactions [candidate; saves about 7 percent and touches the fence] vs a session-level setting [REJECTED: wrong tenant on a pooled connection].
- Reads: one statement per stage load [candidate] vs a per-delivery cache [candidate; must not outlive the delivery] vs leaving reads as they are [REJECTED: cannot reach E2].
No alternative is chosen yet. The choice needs a measurement of each on the benchmark first.

Out of scope of #116 by its approved plan; recorded there as NOT MET.

## 2026-12-11: the criterion for a remote database is round trips

Director, 2026-12-11: fix and release. FaultLine (#48) runs with PostgreSQL 95 ms away and sees about 10 s per stage.
Main pipeline 8740 (0.39.0): 156 round trips for the 7 messages of a one-stage workflow in tenancy mode (22.3 a message),
96 statements, 40 transactions. `BEGIN`, the tenant arm and `COMMIT` are 120 of the 156. One more stage in a chain is
about 117 round trips in tenancy mode and about 98 single-tenant.

Added requirements:

- E5. When an engine transaction starts on PostgreSQL, the engine shall send `BEGIN`, the tenant arm when one is due and
  the first statement in one round trip (0.39.0: three in tenancy mode, two single-tenant).
- E6. `retrieve_stage` and `retrieve` shall each take one round trip (0.39.0: 6 and 5 single-tenant, 7 and 6 in tenancy mode).
- E7. One more stage in a chain, single-tenant on the synchronous path, shall cost at most 52 round trips (0.39.0: about 98).
- E8. With `STABILIZE_PG_PIPELINE=0`, or without pipeline support in psycopg or libpq, the engine shall send what 0.39.0 sends.
- E9. If the tenant arm sent with a first statement is refused, then the engine shall roll the transaction back before it
  raises, and shall hand the statement's rows to nobody.
- E10. Where a connection sets `isolation_level`, `read_only` or `deferrable`, the engine shall start its transactions as
  0.39.0 does.
- E11. A connection shall return to the pool with autocommit off. If one does not, the pool shall log it at ERROR and
  switch it off before the next borrow.
- E12. CPU per message on the synchronous path with PostgreSQL on the same host shall be measured with the switch on and
  off in one CI job, for both psycopg implementations, and the default follows the measurement.

Technical problems:

1. psycopg sends `BEGIN` as its own round trip, in pipeline mode too (measured 2026-11-30, 132 against 133).
2. A tenant arm must be checked before anything it guards can be committed or returned.
3. A read of several statements pays a round trip per statement.

Solution domains: PostgreSQL extended-protocol pipelining (psycopg `Connection.pipeline()`, libpq 14); implicit transactions
(the statements before one Sync are one transaction); psycopg's own `executemany`, which already pipelines.

Alternatives:

- Transaction start: autocommit for the length of the engine's transaction, `BEGIN` + arm + first statement in one pipeline,
  autocommit off again at commit or rollback [CHOSEN: public psycopg API only; the hook that arms the tenant already runs
  before the first statement; a leak is caught by the arm's own refusal of an autocommit connection and by the pool's reset]
  vs overriding psycopg's private `_start_query` [REJECTED: private, floor is psycopg 3.0] vs autocommit pools with
  engine-sent `BEGIN` everywhere [REJECTED: a statement path that misses its `BEGIN` commits alone, and hosts borrow from
  the same pool] vs the whole transaction in one pipeline [REJECTED for this release: `rowcount` is unset and errors
  surface at the next sync, which changes every error path].
- Reads: the statements of a load in one pipeline as one implicit transaction, arm first, arm checked before the rows are
  used [CHOSEN: no `BEGIN` or `COMMIT`; one snapshot rule as before under READ COMMITTED] vs one SQL statement with JSON
  aggregation [REJECTED: values come back as JSON text, timestamps and bigints change type] vs client-side binding with
  several statements in one Query [REJECTED: changes parameter binding and drops prepared statements].
- Default: on [candidate] vs on when the measured round trip time is above a threshold [candidate] vs off [candidate].
  Decided by E12.

## 2026-12-11: changes to E8 and E11 after pipeline 9060

- E8 (reworded). With `STABILIZE_PG_PIPELINE=0`, or without pipeline support in psycopg or libpq, the engine shall send one
  statement per round trip and start transactions as 0.39.0 does. The SQL of the two loads differs from 0.39.0 (one
  statement per table, three or four statements).
- E11 (replaced). The pool reset callback that would have switched a returned connection out of autocommit is not built:
  `commit()` and `rollback()` do it, and psycopg_pool calls one of them on every return, so no path reaches the callback.
  In its place: when a statement finds no transaction open on an armed connection whose last transaction did not end
  through `commit()` or `rollback()` (a raw `COMMIT`, or psycopg's `conn.transaction()` block), the engine shall treat it
  as the first statement of a new transaction and arm it. On 0.39.0 that statement ran without the tenant set. This holds
  with the switch on and off.
- E13. If a tenant arm is refused, then the next statement on that connection shall be armed again and refused again. On
  0.39.0 it ran in the open transaction without an arm.
- E14. A frontend `Flush` with nothing sent since the last `Sync` or `Flush` is not a round trip. psycopg sends one after
  the `Sync` that ends a pipeline. The delay probe checks the count against time: check D fails when the counter counts
  more round trips than the delay accounts for.

Measured on 0.39.0 by the delay probe (job 45102): 103.2 round trips for one more stage, 106.8 through the proxy; 1.15 s
a stage at 10 ms a round trip.

## 2026-12-11: what pipelines 9066 and 9076 showed

- A defect of the fix, found by its own tests in 9066: with `STABILIZE_PG_PIPELINE=0`, or with `isolation_level`,
  `read_only` or `deferrable` set by the host, the arm statement met the guard for a transaction that ended without
  `commit()` and recursed until `RecursionError`. The connection now carries `_stabilize_arming` while its arm runs.
  The six tests that were red for it are green in 9076.
- E7 was missed by 1.5 in 9066 (53.5 round trips). `get_upstream_stages`, `get_downstream_stages`,
  `get_synthetic_stages` and `get_merged_ancestor_outputs` now send their SELECTs through `read_together` when the
  thread holds no transaction: one round trip a step, where each call cost a `BEGIN` and a `COMMIT`. Statement
  counts in single mode are unchanged by construction (the same statements, the early return kept). In tenancy
  mode the upstream read of a stage that has requisites sends a second arm. Measured in 9076: 47.5 round trips
  direct and 49.5 through the 10 ms proxy (0.39.0 in the same pipeline: 106.8 and 106.8), and 62 round trips for
  the 7 messages of a one-stage workflow in tenancy mode (0.39.0: 155).
- E15 (new). A read that joins the connection its thread holds shall run inside the holder's transaction, also when
  it is the first statement of the block. In 9076 `get_downstream_stages`, made first inside `store.transaction()`,
  ran as an implicit transaction of its own before the block's `BEGIN`. That cost no round trip and reads the same
  rows under READ COMMITTED, and it added one arm statement per stage completion in tenancy mode (80 statements for
  each extra stage against a limit of 78). `held.joined` marks such a read and `read_together` declines it.
  Test: `test_a_read_made_first_in_a_transaction_block_runs_inside_the_transaction`.
- E8, measured: with the switch off one more stage cost 106.5 round trips in 9076. Published 0.39.0 measured 103.2
  and 106.8 in two runs of the same probe, so the two cannot be told apart by this count. The statement budgets
  hold with the switch off.
- E4 and psycopg before 3.1: `framing` imports `PipelineStatus` on its own and treats a missing one as "no pipeline
  mode", so the module loads and `between_transactions` works there. Not exercised: CI installs psycopg 3.3.10.
- Probe B now allows what the direct run took, plus the budget of round trip times, plus 0.25 s. In 9076 the CI
  host was loaded (200 ms a stage with no proxy) and the fixed limit of 0.77 s failed at 0.82 s.
- E1 (three times the 0.34.6 backlog rate) is NOT MET: 1.41 times in 9066 and 1.17 times in 9076, pure-Python
  psycopg, PostgreSQL on the same host. With the database on the same host the round trips saved are not what
  bounds the rate. Recorded as a missed target of this ticket; it does not hold the release.
- E12 is decided after the A/B step has run to its end. It failed in 9066 on the recursion defect and did not run
  in 9076 because the statement gate before it failed.

## 2026-12-11: pipeline 9088 (commit d259e5f) and the decision of E12

- E12, measured (bench job 45277, PostgreSQL on the same host, synchronous path, lowest of 5 runs):
  pure-Python psycopg 9.09 ms CPU a message with the switch on and 8.73 off (+4.1 %), wall time 13.31 ms on and
  15.17 off (-12.3 %). C psycopg 5.24 ms CPU on and 5.27 off (-0.6 %), wall time 9.70 ms on and 11.32 off
  (-14.3 %). Medians: 9.27 and 9.37 ms CPU, 5.39 and 5.49 ms CPU.
- Decision: the default is on. With the database on the same host, where a round trip costs least, wall time a
  message is 12 to 14 % lower and CPU time differs by 4 % or less in either direction. "On above a measured round
  trip time" [REJECTED: there is no round trip time at which off is faster in this measurement, and a threshold
  would need a probe statement at pool start]. "Off" [REJECTED: 0.39.0's 103 to 107 round trips a stage].
- E7: 49.5 round trips direct and 49.5 through the proxy (fleet job 45278), budget 52. With 9076 that is 47.5 to
  49.5. One-stage workflow in tenancy mode: 62 round trips for 7 messages (5, 10, 6, 6, 6, 7 and 4, plus 2 for
  each claim), 113 statements, 78 for each extra stage.
- E8: 106.5 with the switch off.
- E15: `test_a_read_made_first_in_a_transaction_block_runs_inside_the_transaction` red on published 0.39.0
  (falsify job 45272) and green on the checkout.
- E1: 1.09 times the 0.34.6 rate for 500 preloaded workflows in this run (7.88/s against 7.21/s). NOT MET, as
  recorded above.
- Suites: 3,637 passed and 14 skipped on Python 3.14 (job 45268), 3,626 passed and 25 skipped on 3.11 (45270).
- FaultLine's second report (a workflow row held for 1.4 s) is ticket #147. Block F of the round-trip probe
  prints the round trips sent while such a row is held.

## 2026-12-11: pipeline 9103 (main, merge commit faf0d0a): a second A/B run

- E12, second measurement (bench job 45374, a less loaded host): pure-Python psycopg 3.13 ms CPU a message on and
  2.99 off (+4.7 %), wall time 4.79 ms on and 5.08 off (-5.7 %). C psycopg 1.82 ms CPU on and 1.77 off (+2.8 %),
  wall time 3.62 ms on and 3.89 off (-6.9 %).
- Over both runs: wall time a message 5.7 to 14.3 % lower with the switch on, CPU time between 0.6 % lower and
  4.7 % higher. The decision stands: on by default. The changelog sentence written from 9088 alone ("12 to 14 %",
  "4 % or less") was corrected to the range of both runs before publishing.
- E7 again 49.5 round trips direct and through the proxy (fleet job 45375); 500 preloaded workflows at 1.45 times
  the 0.34.6 rate (E1 NOT MET).
- Suites: 3,637 passed on Python 3.14 (45365), 3,626 on 3.11 (45367). Falsify job 45369: 32 of 32 red on 0.39.0.

## 2026-12-11: pipeline 9106 (main, merge commit c1b0c49): a third A/B run, and what E12 can decide

- E12, third measurement (bench job 45414, a loaded host): pure-Python psycopg 8.86 ms CPU a message on and 7.99
  off (+10.9 %), wall time 12.93 ms on and 12.63 off (+2.4 %); medians 9.37 and 9.70 ms CPU, 13.69 and 16.19 ms
  wall. C psycopg 5.54 ms CPU on and 5.47 off (+1.3 %), wall time 10.08 ms on and 10.72 off (-6.0 %).
- Over the three runs (9088, 9103, 9106), lowest of 5: wall time a message between 14.3 % lower and 2.4 % higher
  with the switch on, CPU time between 0.6 % lower and 10.9 % higher. Per-message times in these three runs
  differ by a factor of 3 between pipelines (3.1, 9.1 and 8.9 ms CPU with pure-Python psycopg), so a difference
  of this size is inside the variation of the CI host. E12 as written ("the default follows the measurement")
  cannot be decided by this benchmark: it does not resolve a difference on the same host.
- Decision, restated: the default is on because of E7, a count that does not vary with host load (49.5 round
  trips a stage against 106.5 with the switch off), and because no cost on the same host was measured beyond the
  run-to-run variation. The changelog says the three runs could not tell the settings apart and gives the ranges.
- Not done: an A/B on a quiet host with enough repetitions to resolve a few per cent.
- Suites on c1b0c49: 3,637 passed on Python 3.14 (45405), 3,626 on 3.11 (45407); falsify job 45409 32 of 32 red
  on 0.39.0; round-trip probe 49.5 and 49.5, 106.5 with the switch off (45415); 500 preloaded workflows at 1.17
  times the 0.34.6 rate (E1 NOT MET).

## 2026-12-11: shipped in 0.40.0; the ticket stays open on E1

- Met: E2 (62 round trips for 7 messages, 8.9 a message), E3, E5, E6, E7 (47.5 to 49.5; with event sourcing 55.8,
  where 0.39.0 took 113.8), E8, E9, E10, E11, E13, E14, E15.
- E4: the fall-back to one statement at a time is tested by the switch and by host transaction settings. A pooler
  without pipeline support was not exercised.
- E12: not decidable by the CI benchmark (see above); default on by E7.
- E1 NOT MET: 1.09, 1.45 and 1.17 times the 0.34.6 rate in pipelines 9088, 9103 and 9106.
- What remains for E1: the writes of a message are one round trip each (stage update, event insert, ack, push,
  COMMIT). Sending them together is not designed. #147 would be shortened by the same change. Whether three times
  the 0.34.6 rate with the database on the same host is still the right target is the director's decision.
- FaultLine was answered in thread `01M9A8A3YN5C9A39NZGME41P94` and reruns its bench on 0.40.0.

