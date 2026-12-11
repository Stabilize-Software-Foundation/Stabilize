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
