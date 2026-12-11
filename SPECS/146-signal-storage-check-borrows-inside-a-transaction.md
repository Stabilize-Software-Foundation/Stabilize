# 146: the signal-storage check borrows a second connection inside a store transaction

Ticket #146 (open, not started). The ticket description follows; it is the spec and the synthesis record.

STATUS: SUSPECTED. Read in source; not reproduced (no PostgreSQL runs on vm-1, and a CI run needs a branch the director has not authorised). Reported 2026-12-08 by faultline-engine, AgentBus delivery 01M9AC8YV7FYECSTQWW16S7ADZ, thread 01M9AC8YTX1Q3QP3EAJRPASFBK, signed.

EARS SPEC:
- E1. While a store transaction holds a pooled connection, the PostgresWorkflowStore shall borrow no second connection from the same pool on that thread, for any call reachable from the transaction or from a handler that holds it.
- E2. With a pool of max_size 1 and acquire_timeout 1.0 s, when store.supports_signal_storage() is first called inside store.transaction(), the call shall return its answer in under 1 s and shall not raise PoolTimeout (0.39.0 by the report: PoolTimeout after 1 s).
- E3. With a pool of max_size N and N concurrent transactions that each store a completed stage before any signal-storage check has succeeded, all N shall commit, for N = 1 and N = 8.
- E4. If workflow_signals is not reachable, then the check shall leave the caller's transaction usable and the store shall degrade to context buffering as in 0.39.0.
- E5. When a negative answer expires after SIGNAL_STORAGE_RETRY_SECONDS (30 s), the next check made inside a transaction shall meet E1.

REPORTED: FaultLine production, stabilize 0.39.0, pool max 8, QueueProcessor max_workers 12; at 07:59Z and 08:00Z on 2026-12-08, CancelStage and CompleteWorkflow failed with 'psycopg_pool.PoolTimeout: couldn't get a connection after 30.00 sec' under supports_signal_storage; 40 such lines at two restarts.

READ IN SOURCE at v0.39.0:
- persistence/postgres/transaction.py:145 store_stage -> transaction_signals.py:21 _discard_if_complete -> self._store.supports_signal_storage() -> signals.py:93 'with self._borrow() as conn', and store.py:128 _borrow is acquire(self._pool): a second pooled connection while the transaction holds self._conn.
- The answer is cached True only after a success. A cached False expires after 30 s, so the window opens at start and again after each failure.
- PoolTimeout is not in ENGINE_REFUSALS and has no degrading SQLSTATE, so _signal_storage_unusable re-raises it and the caller's transaction fails.
- SAME CLASS, second site: handlers/signal_stage.py:68 _record_delivery(txn, ...) calls self.repository.supports_signal_storage() while it holds txn. handlers/signal_stage.py:155 and handlers/run_task/result.py:212 call it too; whether a transaction is open at those two was not traced.
- In the code since cc026d7 (0.34.0, 2026-10-31); present in v0.36.0 to v0.39.0. Not introduced by 0.39.0.
- No test or probe calls the check inside a transaction (tests/test_signal_transactions.py and probe_signal_storage_degrades.py call it outside one).

TECHNICAL PROBLEMS:
1. A capability check that needs the database, asked from inside a transaction on a bounded pool.
2. A failed statement inside a PostgreSQL transaction aborts it, so the check cannot run bare on the caller's connection.

SOLUTION DOMAINS: PostgreSQL savepoints; psycopg_pool acquisition; this codebase's _check_schema_once, which already runs a once-only check on the connection being borrowed.

ALTERNATIVES (none chosen; needs the reproduction and the director's go):
- The check on the transaction's own connection inside a savepoint [candidate; FaultLine's first suggestion].
- The check once in _borrow beside _check_schema_once, on the connection already held [candidate; covers every caller and the expiry].
- The check at store construction [candidate; does not cover E5].
- A larger pool or fewer workers [REJECTED: moves the threshold, the cycle remains].

WORKAROUND at FaultLine (their release after acb89f2): one call to store.supports_signal_storage() when the store is built. By the source this covers start-up and not E5.

## 2026-12-11: chosen

Director, 2026-12-11: fix and release.

- The check runs in `_borrow` beside `_check_schema_once`, on the connection the borrow already holds, before the borrower
  uses it [CHOSEN: the connection is idle and clean there; covers every caller and the expiry].
- `supports_signal_storage()` answers from the recorded state while its thread holds a borrow of the store, and borrows only
  when the thread holds none.
- Savepoint on the transaction's connection [REJECTED: the check would run on a connection in any state, a failed
  transaction included].
- Check at store construction [REJECTED: does not cover E5].

Class sweep: `tests/borrow_watch.py` records, for every test, each borrow made by a thread that already holds a connection
of the same pool, and each borrow that timed out with the sites that held the pool then. From 0.40.0 a test with such a
borrow fails unless it is marked `second_connection`.

## 2026-12-11: what pipeline 9060 showed, and the design that replaces the one above

Reproduced on published 0.39.0 (falsify job 45102): the signal storage check inside a transaction waited 2.0 s for a second
connection on a pool of one, and 5 of 8 transactions on a pool of eight failed with PoolTimeout.

The class is larger than the report. The borrow watch recorded 2,512 borrows by a thread that already held a connection of
the same pool, at these engine sites (tests job 45098, 3,611 tests):

| Holds a connection in | Borrows a second for | Borrows |
|---|---|---|
| `complete_stage/fan_out.py` `_fan_out_once` | `get_downstream_stages` | 1,556 |
| `jump_to_stage/handler.py` `attempt` | `retrieve_stage` | 408 |
| stage completion, cancel, skip, jump, workflow completion | `supports_signal_storage` (the report) | about 360 |
| `recovery.py` `_recover_workflow`, `_wake_waiting` | queue `has_pending_message_for_*`, `dead_letter_moved_at_ms`, store `pending_signals` | about 125 |
| `complete_stage/split_logic.py` `_update_join_tracking` | `retrieve_stage` | 19 |
| `complete_stage/support.py` | `get_upstream_stages` | 16 |
| `tasks/sub_workflow.py` `_start_child` | `exists` | 8 |
| `complete_stage/deferred.py` `attempt` | `get_downstream_stages` | 4 |

Every stage completion took two connections. The four engine tests on a pool of one (`tests/test_engine_on_a_pool_of_one.py`)
did not finish on the 0.39.0 engine code for that reason.

EARS, replacing E1 to E5 where they named only the signal check:

- E6. While a thread holds a connection of a PostgreSQL pool for a tenant, a read the engine makes on that thread through
  the store or the queue of the same pool and tenant shall run on the held connection and shall take no connection from
  the pool. The reads are `retrieve`, `retrieve_stage`, `get_upstream_stages`, `get_downstream_stages`,
  `get_synthetic_stages`, `get_merged_ancestor_outputs`, `retrieve_execution_summary` (and `exists`),
  `supports_signal_storage`, `pending_signals`, `pending_signal_count`, `pending_signal_latest_ms`,
  `has_pending_message_for_task`, `_for_stage`, `_for_config`, `_for_execution` and `dead_letter_moved_at_ms`.
- E7. A chain, a join, a failing task, a suspended stage resumed by a signal and a cancelled workflow shall each complete
  on a pool of one connection with no borrow waiting for a second.
- E8. If a read whose failure the engine absorbs (`supports_signal_storage`, the three signal reads,
  `dead_letter_moved_at_ms`) fails on a held connection, then the holder's transaction shall stay usable.
- E9. From 0.40.0 a test in which a thread borrows from a pool it already holds shall fail unless it is marked
  `second_connection`.

TECHNICAL PROBLEMS: hold-and-wait on a bounded pool (a thread holding one connection waits for another that only other
threads can release); read-your-writes inside a transaction; isolating a best-effort statement inside a transaction.

SOLUTION DOMAINS: the SQLite store of this codebase, which has one connection per thread, so a store read inside a
transaction has always run on the transaction's connection there; PostgreSQL savepoints (psycopg `conn.transaction()`);
thread-local registries.

ALTERNATIVES:
- Reads join the connection the thread holds, recorded per thread, pool and tenant (`persistence/held.py`) [CHOSEN: one
  mechanism for every site, the handlers stay as they are, PostgreSQL behaves as SQLite does, no connection is taken].
- Read methods on the transaction object and each handler changed to call them [REJECTED: nine call sites now and one more
  for every later handler; a site that is missed needs a second connection again].
- Every borrow re-entrant, writes included [REJECTED: a store write commits, so it would commit the holder's transaction
  half way].
- The signal check in `_borrow` (chosen earlier today) [REJECTED: it fixes one of the nine sites and adds a statement to
  the first borrow of every store].

What changes for a caller: a read made inside a transaction now sees that transaction's own writes, as on SQLite. A read
that fails with a database error fails the transaction it runs in, except the absorbed reads of E8, which run under a
savepoint.

## 2026-12-11: what pipelines 9066 and 9076 showed

- The enforcing borrow watch found no nested borrow in the suite: 3,634 tests passed on Python 3.14 in 9076.
- Pools of one connection (sweep job, 9076): 2,873 of 2,886 passed with 0 nested borrows. The 13 that failed hold
  several connections by design (a second thread reading during a transaction, eight transactions at once, two
  tenants' transactions at once, assertions on pool size and options). The sweep job is removed from the CI
  definition.
- E10 (new). A read made inside `store.transaction()` shall return what that transaction has written and not yet
  committed, and a read from another thread shall not. Test:
  `test_a_read_inside_a_transaction_sees_what_the_transaction_has_written`.
- E11 (new). If a statement of a transaction has failed, then a store read made on that thread before the rollback
  shall raise the database's 25P02 error in less than the pool's wait, on a pool of one connection. Test:
  `test_a_read_after_a_failed_statement_in_its_transaction_fails_at_once_on_a_pool_of_one`. 0.39.0 waited for a
  second connection there. An AST scan of `src/stabilize` found no engine read inside an `except` block within a
  transaction block; reads reached through a call from such a block were not traced.
- E12 (new). A read that joins a held connection shall stay inside the holder's transaction (SPECS/117 E15).

Changed contracts and their callers (review rule). `retrieve`, `retrieve_stage`, `get_upstream_stages`,
`get_downstream_stages`, `get_synthetic_stages`, `get_merged_ancestor_outputs`, `retrieve_execution_summary`,
`exists`, `supports_signal_storage`, the three signal reads, the four `has_pending_message_for_*` lookups and
`dead_letter_moved_at_ms` now run on the connection their thread holds. Callers that run inside a transaction or a
borrow, from the borrow record of pipeline 9060:

- `handlers/complete_stage/fan_out.py::_fan_out_once` -> `get_downstream_stages`: reads the stages it is about to
  start, in the transaction that completes the stage. Reading its own writes is what it needs.
- `handlers/jump_to_stage/handler.py::attempt` -> `retrieve_stage`: reads the target after the transaction's own
  writes. Correct for the same reason.
- `handlers/*` -> `supports_signal_storage`: the probe runs under a savepoint, so a missing table or a refused
  role leaves the handler's transaction usable.
- `recovery.py::_recover_workflow`, `_wake_waiting` -> the queue lookups and `pending_signals`: the lookups read
  committed rows that this thread has not changed. `dead_letter_moved_at_ms` and the signal reads run apart because
  recovery absorbs their failure.
- `_update_join_tracking` -> `retrieve_stage`, `handlers/support.py` -> `get_upstream_stages`,
  `tasks/sub_workflow.py::_start_child` -> `exists`, `deferred.py::attempt` -> `get_downstream_stages`: reads of rows
  the transaction may have written. Each returns what the transaction will commit.
- Callers outside a transaction (the `with_stage` and `with_execution` loads of every handler, the public API):
  unchanged, they borrow as before.

## 2026-12-11: pipeline 9088 (commit d259e5f)

- E10 to E12: `test_a_read_inside_a_transaction_sees_what_the_transaction_has_written`,
  `test_a_read_after_a_failed_statement_in_its_transaction_fails_at_once_on_a_pool_of_one` and
  `test_a_read_made_first_in_a_transaction_block_runs_inside_the_transaction` went red on published 0.39.0 for
  their stated reasons (falsify job 45272: `before the commit, reads of the stage returned`, `the read failed with
  PoolTimeout`, `the read ran outside the transaction it was made in`) and pass on the checkout.
- The suite ran under the borrow watch with no test marked `second_connection`: 3,637 passed on Python 3.14 (job
  45268) and 3,626 on 3.11 (45270). The existing suite on published 0.39.0 passed (baseline job 45271).
- Not exercised: a pooler between the engine and PostgreSQL, a store or queue class of a consumer that overrides
  `_borrow`, and a read reached from an `except` block inside a transaction block other than by lexical nesting.

## 2026-12-11: closed with 0.40.0

Published to PyPI on 2026-12-11, tag `v0.40.0` at 9450317, wheel sha256
`168a5cd0836a5f8dca79574f612dd4634ca244e7379ff99551468f8bb20463b9`. The gate ran on main at c1b0c49 (pipeline
9106); the tagged commit differs from it in `CHANGELOG.md`, `SPECS/` and the red register, and its wheel and
sdist have the same sha256.

- E1, E6: the suite under the borrow watch, 3,637 passed on Python 3.14 (job 45405) and 3,626 on 3.11 (45407).
- E2, E3, E5, E7, E10 to E12: red on published 0.39.0 for their stated reasons (falsify job 45409), green on the
  checkout.
- E4, E8: green, and red on their mutants. Manual red-proofs: 394 of 394 (jobs 45420 to 45422).
- E9: the autouse fixture is in force and no test is marked `second_connection`.
- PyPI install in a fresh environment: 403 installed files equal to the gated wheel; a two-stage SQLite workflow
  SUCCEEDED. PostgreSQL was not run against that install.

FaultLine was answered in thread `01M9AC8YTX1Q3QP3EAJRPASFBK`. It tests 0.40.0 with 12 workers on a pool of 8 and
will report there.

