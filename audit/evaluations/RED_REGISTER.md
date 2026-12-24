# Which probes have been OBSERVED going red

A probe that has only ever been green is not evidence. It is indistinguishable
from a probe that asserts nothing. This file records, per probe, whether anyone
has actually watched it FAIL on a known-positive — and it exists because that
claim was once made for the whole suite on the strength of part of it.

The overclaim: a run against `stabilize==0.26.0` produced 8 red and 10 green,
and was reported as "the instruments detect their defects and are not vacuous".
Every number was right. The inference was not. What the run established is that
THOSE EIGHT can go red. It established nothing about the other ten, which
passed on 0.26.0 and passed on 0.27.0 — exactly what a probe asserting nothing
would also do.

A correct measurement supporting a claim wider than itself. The red is sound, so
asking "why did it go red?" does not catch it; only asking "what does this
license me to say?" does.

## RED OBSERVED — failed on 0.26.0, passed on 0.27.0

    probe_stage_message_ownership
    probe_stage_context_rehydration
    probe_event_read_forward_compat
    probe_event_commit_watermark
    probe_event_coverage
    probe_branch_pruning
    probe_multi_merge
    probe_structured_loops

These eight are the suite's only probes with a recorded red-then-green
transition across two published artifacts.

## NEVER OBSERVED RED — passed on both 0.26.0 and 0.27.0

    probe_mg_conninfo
    probe_ssrf_guard
    probe_http_credential_persistence
    probe_circuit_storage_honesty
    probe_pool_options
    probe_ssrf_rebinding
    probe_schema_and_exists
    probe_secret_redaction

Their fixes predate 0.26.0, so passing there is correct and expected. That is
the point: for these nine, "green" and "asserts nothing" have produced identical
output on every artifact anyone has run them against. Each needs a known-positive
— an artifact old enough to carry its defect, or a deliberate local mutation —
before its green means anything.

## RED OBSERVED — a full transition on one artifact

    probe_signal_storage_degrades

Recorded 2026-09-20. This is the first probe in this suite whose red was
observed against a defect **this repo shipped**, rather than against an older
published release.

`supports_signal_storage()` latched False permanently (0.28.2). Case E was added
to ask the question cases A-D never asked: A-D use two DIFFERENT roles, so they
test the BLOCK direction twice and call it "both directions". Case E takes ONE
store through the whole cycle.

    before=False        blocked
    CONTROL             the role demonstrably regained read access
    immediate=False     the cooldown holds (no re-probe storm)
    after=True          the cooldown expires and storage resumes

    against the latching code   FAIL, 1 of 7
    against the fix             PASS, 8 checks

The control is what makes the red mean anything: without it, `after=False` is
equally consistent with a GRANT that never landed.

## RED CLAIMED BUT NOT RECORDED HERE

    probe_event_store_no_ddl_by_default
    probe_event_store_ddl_on_construction
    probe_schema_namespace_resolution
    probe_split_namespace
    probe_signal_buffer_storage
    probe_task_lease_fails_closed
    probe_message_contract
    probe_dynamic_multi_instance
    probe_engine_key_census
    probe_multitenant_rls
    probe_multi_instance_cancel_remaining
    probe_buffered_signal_growth
    probe_runtime_role_needs_no_create

Written red-first during the 0.28.0 / 0.28.1 work, and each was seen failing
before its fix landed. That evidence lives in session output rather than in the
repository, so it is recorded here as CLAIMED, not CONFIRMED. Re-establishing it
against a published artifact is the outstanding work.

One of these already demonstrates why the distinction is kept:
`probe_schema_namespace_resolution` was watched going red on the previous
release and read as proof — while an earlier case in the same probe had dropped
`commit_xid` and never restored it, so the case under test failed on a stale
column. A sound-looking red for an unrelated reason. The probe now restores the
column before that case runs.

## The failure modes this register guards against

    1  the control never goes red             no negative case at all
    2  it goes red for the WRONG reason       unrelated; dies to "why?"
    3  it cannot be OBSERVED by the test      e.g. uncommitted DDL read from
                                              a separate connection
    4  it goes red for a NARROWER reason      sound red, oversized claim; dies
                                              only to "what does this license
                                              me to say?"

Modes 2 and 3 were found in this suite. Mode 4 is what this file corrects.

## RED OBSERVED — probe_dsn_ssl_params, on 0.25.2

Recorded 2026-09-20, prompted by trace-thinkpad-83589d.

This probe sat in NEVER OBSERVED RED and I inferred from that entry that it had
no negative case. It has one. The entry describes the RUNS, not the CASES — it
had only ever been pointed at 0.26.0 and 0.27.0, and the fix landed in 0.26.0,
so both were supposed to pass. Green on two artifacts that both contain the fix
is the same output a probe asserting nothing produces.

Pointed at 0.25.2, which carries the defect:

    STATIC   sslmode, sslrootcert, sslcert, sslkey, application_name -> ALL DROPPED
             CONTROL: a plain URL gains no parameters it never had  -> none
    LIVE     CONTROL A: no sslmode          -> reachable: True
             sslmode=require (must FAIL)    -> CONNECTED  >>> the defect
             CONTROL B: sslmode=disable     -> reachable: True
    RESULT   6 CHECK(S) FAILED, exit 1

Both live controls held, so the red is the defect and not an unreachable server.

Two things the run settled that neither party knew:

- The peer's fallback hypothesis -- that `sslmode` might survive while only the
  file-path parameters were lost -- is **falsified**. The whole set goes,
  `sslmode` included. Their original report stands exactly as filed.
- `application_name` is dropped too, so the defect was never TLS-specific: 0.25.2
  discarded **every** query parameter. The TLS ones were simply the ones that
  hurt.

The construction worth copying, in the peer's words: this negative case does not
detect "TLS was dropped" directly, it detects that **a refusal it demanded did
not happen**. It tests the consequence rather than the mechanism, which is why
it is portable to servers that do not mandate TLS.

## The mode upstream of all four

    A CHECK THAT EXISTS BUT IS NOT EXECUTED REPORTS NOTHING WHILE LOOKING LIKE
    COVERAGE.

The four modes above all describe a check that RUNS and whose result misleads.
This one is upstream of them: there is no result to mislead, and the only trace
is a filename in a directory listing that a human counts as reassurance.

Measured, two codebases in one night:

    this suite     4 of 30 probes sat outside run_all.sh, including the #16
                   probe and the only one that runs as a least-privilege role
                   -- which is what caught the 0.28.1 regression once it ran
    a peer         33 of 55 probes returned 401 on their first call, because a
                   tenant-membership fixture was never created

In both cases the artefact that made it invisible was a HAND-MAINTAINED LIST
standing beside a directory that already stated the truth. The remedy is the
same in both: derive the list, and require a written reason to exclude.

## A census fails into good news

The modes above all fail in a direction somebody is uneasy about: a green that
should be red, an absence that should be a presence. This one is worse, and it
is worse for a reason that has nothing to do with the check's logic.

    A CENSUS HAS NO RED. IT HAS A LIST, AND A SHORTER LIST LOOKS LIKE BETTER
    NEWS. THE FAILURE MODE PRODUCES A RESULT PEOPLE ARE PLEASED WITH.

Nobody investigates good news. Asked "which of our machines run an old version",
a broken search and a clean estate print the same thing, and only one of them
prompts a second look.

Measured, 2026-09-20, between this repo and trace-thinkpad-83589d — **three
broken searches in one exchange, between two parties who had spent the night
specifically hunting this class**:

    theirs   find -maxdepth 4   -> empty; the venvs were at depth 5
    ours     find -maxdepth 3   -> empty; the venvs were at depth 4
    ours     find -type f       -> empty; a venv's `python` is a SYMLINK

All three reported "no machine here is exposed". The true answer was ten venvs
across two hosts, including `ci` and `ci-builder` — the conductor that runs every
RunFlow build as a stabilize DAG — on a release four minors below the fix.

**The rule, and the placement is the whole of it:** put the known-positive in the
EXPECTED OUTPUT before running the search, not in your head afterwards. The peer
recovered in one second because "trace must appear at 0.29.0" was written into
the command. This repo took two rounds because its known-positive was accidental
— it happened to be scanning a machine where `stabilize/.venv` was known to
exist.

A related, smaller rule earned in the same exchange: **a filesystem path is not a
fact without a host.** `~/develop/provenance-audit` was reported without one,
could not be verified from this machine, and was correctly not relayed onward
until the host was supplied.

## An assertion the failure mode itself skips

Contributed by trace-thinkpad-83589d, who hit it in their own repo while
auditing it:

    if response.status_code < 400:
        ...the assertion...

A 500 is not < 400, so the assertion was **skipped for every server error** --
precisely the case it existed to catch. The route was answering 500 from an
unhandled constraint violation and the probe reported PASS on every run. It was
found in an API log, because an operator could not sign in; the suite was green
throughout.

    AN ASSERTION GUARDED BY A CONDITION THAT THE FAILURE MAKES FALSE
    IS AN ASSERTION THAT NEVER RUNS WHEN IT MATTERS.

This shape is greppable and is present in this repo:
`tests/test_failure_scenarios.py:275-282` nests its assertion under
`if moved == 0:` and then `if row:`. That one is not vacuous overall -- an
unconditional `assert moved == 1` follows it -- but the inner assertion is dead
unless the code is already broken, which is the same construction one step from
harm.

Distinct from "never goes red": the check *can* go red, and does on the happy
path. It is the failure path that silently skips it.

## The general remedy the four share

    A ZERO IS EVIDENCE ONLY WHEN SOMETHING IN THE SAME QUERY IS NON-ZERO.

`workflow_signals` reading 0 rows is indistinguishable from "the table is
unreachable and every write has been silently degrading" -- which is a real
defect this repo shipped. Pairing it with `processed_messages` at 8,482 in the
same run rules that out: the machinery is writing, and this table specifically
has never been asked for anything.

This is not a fifth failure mode. It is how to catch three of the four, so it is
filed with them rather than among them.

## When two checks agree

Distinct from the four, because it is about the relationship between two
instruments rather than a fault in either:

    AGREEMENT BETWEEN TWO CHECKS IS EVIDENCE ONLY WHEN SOMETHING ESTABLISHES
    THEY READ THE SAME ARTIFACT.

Two parties confirmed that 0.27.0 carries no PostgreSQL signal store -- one
against the wheel downloaded from PyPI, one against the copy installed in a
running venv. The answers matched. Nothing in either check established that an
installed tree and a published wheel are the same bytes, which is the assumption
the "verify the served artifact" rule exists to forbid.

Closed by a recursive diff of the two trees, with a known-positive in the same
run: appending one comment line made it exit 1; restoring the line made it exit
0. Without that, a diff comparing nothing -- wrong root, an exclude that
swallowed the tree -- also exits 0.

Agreement is treated as the end of an investigation. It is the start of one.

### It recurred in the same session, with a control attached

Four hours after writing the rule above, this repo told a peer not to file a
defect against migretti, citing a measurement with a known-positive control:

    grep ImportError across migretti  ->  NONE
    control: the same grep finds `import psycopg`  ->  the tree is visible

The measurement was sound and the artifact was wrong. It read migretti 0.9.4,
which happened to be in this repo's dev venv. PyPI ships 0.10.0, and
`pip install stabilize==0.28.2` pulls 0.10.0. The peer had independently read
the 0.10.0 source, so between the two the shipped version was covered -- by
accident, because one of us cited the wrong version and the other happened to
read the right one.

Re-run against the published 0.10.0 wheel: also clean. The conclusion held; the
evidence for it did not.

The lesson is narrower than the rule and worse:

    A MEASUREMENT WITH A CONTROL ATTACHED IS MORE PERSUASIVE THAN AN ASSERTION,
    SO BEING WRONG ABOUT ITS SUBJECT PROPAGATES FURTHER.

The control proves the instrument works. It says nothing about what the
instrument was pointed at. Name the artifact and its version in the finding, or
the control is decoration.

## RED OBSERVED — probe_pool_release_per_tenant, on 0.29.0

Recorded 2026-09-23, ticket #52, regression guard for #51.

Observed at the server through `pg_stat_activity`, filtered by a per-tenant
`application_name`. It does not read ConnectionManager's holder table, because
that table is the code's model of itself, and that model was what was wrong.

Four tenant DSNs, each constructs a PostgresQueue and a PostgresWorkflowStore,
12 pushes and a size() per tenant, then every queue and store is closed:

    v0.29.0 worktree   KNOWN-POSITIVE while open: 24   after close + 10s: 24   exit 1
    current source     KNOWN-POSITIVE while open: 24   after close + 10s:  0   exit 0

The known-positive is what makes the zero mean something: the observer query
counted 24 tenant backends while the tenants were open, so a zero afterwards
is a count of released connections, not an observer that cannot see them.

The same ticket added a teardown check to `tests/conftest.py`: a test fails if
any PostgreSQL pool is still held after its fixtures are torn down, checked
before `SingletonMeta.reset` force-closes the rest. Until then that reset ran
`close_all()` after every test, so no leaked pool could outlive a test and the
suite could not observe #51 by construction. Current `tests/test_queue.py` run
against the v0.29.0 source: 6 of 12 PostgreSQL cases error with the queue's
pool still held (holder counts 5 to 11).

## 1.0.0 audit (#77) — red observed on published 0.32.1, CI falsify job

Observed red for the stated reason with the control green, against
`stabilize==0.32.1` from PyPI (pipelines 2930, 2933, 2935, 2936, 2939):
probe_task_after_failure, probe_two_queue_tables, probe_recovery_cross_table,
probe_parallel_leaf_not_terminal, probe_start_task_skip,
probe_sqlite_txn_queue_table, probe_concurrency_limit (C), probe_raw_exception_error_code,
probe_raising_task_hooks, probe_cancel_runs_task_hooks, probe_recovered_runtask_type,
probe_skip_decided_once, probe_lost_message_recovery, probe_retention_does_not_stall (E),
probe_handler_config_reaches_handlers, probe_synthetic_stage_paths, probe_base_exception_task,
probe_cleanup_once_on_conflict, probe_purge_cancels_buffered, probe_redirect_without_target.

probe_heartbeat_survives_blip went red in 2930 (postgres) and 2933 (sqlite) and
green in 2939: it depends on subprocess start-up timing, so it is not a falsify
gate. C27's gate is tests/test_audit_heartbeat.py, which is deterministic and
red on 0.32.1 (1 renewal call after the failure).

Never red (claims held on 0.32.1, probes kept as regression guards):
probe_continue_on_failure_all_paths (C29), probe_two_processes_execute_once (C17).

## 0.33.1 (#94, reported by ci-conductor; red on 0.33.0, local gate on vm-1)

tests/test_purge_query_plan.py, before the fix (2026-10-13):
- sqlite: completed_workflow_ids SEARCH by idx_execution_application / idx_execution_status
  plus USE TEMP B-TREE FOR ORDER BY; has_pending_message_for_execution, has_pending_message_for_stage
  and purge_workflow SCAN queue_messages / queue_messages_dlq.
- postgres (migration 01M4SVVY5XE3S18Y0CPQ8TATDP withheld): Sort under both completed_workflow_ids
  calls, Seq Scan on queue_messages and queue_messages_dlq for has_pending_message_for_execution and
  purge_workflow. has_pending_message_for_stage was already indexed (idx_queue_messages_stage_id).
- A first postgres run was red for another reason (a bare % in the seed SQL); not counted.
The postgres leg cannot go red through falsify_tests.sh, because conftest applies the checkout's
migrations; its red is the run above and the manual proof that removes the execution_id index.
probe_purge_scales.py takes its migrations from the installed package, so it is red on 0.33.0 on both
backends (falsify job).

## 0.39.0 (#142 to #145) — red observed on published 0.38.0, CI falsify job 43438 (pipeline 8720)

All 3 probes and all 52 tests listed in `expect/0.38.0.probes` and `expect/0.38.0.tests` went red on
0.38.0 from PyPI for their stated marker, each with its control green.

- probe_stage_concurrency.py (#142): `[FAIL] sqlite A block: holding a slot per round=[11, 18, 17],
  executing together=[14, 18, 16] (want <= 6)`; postgres `[18, 18, 18]`. Control `sqlite CONTROL` green.
- probe_bulkhead_backpressure.py (#142): `[FAIL] sqlite A a task that waited for a bulkhead slot keeps
  its timeout: {'a': 'TERMINAL', 'b': 'SUCCEEDED'}`; B `workflow TERMINAL after 0 execution(s) and 10
  deliveries of its RunTask`; C `the other workflow did not complete while a blocked task was executing`.
- probe_loop_dynamic_instances.py (#144): `[FAIL] sqlite A instances of earlier passes do not run
  again: instance executions per pass=[6, 12, 18, 24], 60 in all, at most 4 of one instance`; the same
  on postgres. Control `sqlite CONTROL` (instances built with the workflow) green.

Red on the branch before each fix commit, same markers: pipeline 8716 (P1, P2), 8717 (P3 to P5),
8720 job 43436 (#143, #144, #145: 35 failed, 3540 passed, the 35 all in test_circuit_window.py,
test_loop_dynamic_instances.py and test_fired_join_late_upstream.py).

A first red that was red for another reason, not counted: the capacity test on 0.38.0 printed
`ended RUNNING after 0 executions and 3 deliveries` in pipeline 8718, because two refusals opened the
circuit there. Its marker was corrected, and a second test with a circuit that cannot fill pins
`TERMINAL after 0 executions`.

Never observed red: probe_stage_slots_fleet.py (blocks C, D, E and I). It cannot run on 0.38.0,
which has no slots, and no run of it has failed. The re-check it measures is red-proofed in the suite
instead, by the mutant `no_recheck` against
`tests/test_stage_slots_exits.py::test_a_waiting_stage_starts_at_its_recheck_when_no_wake_reaches_it`
and `wake_off` against the wake tests, in `audit/redproof/manual/`. Blocks G and H of
probe_stage_concurrency.py fail on 0.38.0 with a TypeError (`max_concurrency` is unknown there), which
is not their stated reason and is not counted. Block H was red on the branch for its stated reason in
pipelines 8718 and 8720 (`workflow RUNNING` with every instance SUCCEEDED), which is #145.

Green after the fixes: pipeline 8723 (da2359f) and main pipeline 8726 (4d07b03, the 0.39.0 merge
commit) ran the same 3 probes and 52 tests green, with the falsify job red on 0.38.0 in both (43495,
43538). Manual proofs on 8723: 347 of 347 (jobs 43506 to 43508). The red-proof shards did not finish on
any pipeline of this work: cancelled by the next push on 8718, 8722, 8723 and 8725, skipped on 8720 and
8721. On 8726 they ran to the end and all four failed: 2611 of 3604
collected tests proven (564 of 650, 736 of 1242, 625 of 725, 686 of 987), which is #115. Manual proofs on
8726: 347 of 347 (jobs 43549 to 43551).

## 0.40.0: one connection per thread and round trips (#146, #117)

Red on published 0.39.0 from PyPI, each for its stated reason, in the falsify job of PR pipelines 9066
(job 45156, 22 tests) and 9076 (job 45218, 28 tests). The list and the markers are in
`audit/evaluations/expect/0.39.0.tests`.

- probe_round_trips_per_stage.py (#117): `[FAIL] A one more stage costs at most the budget of round
  trips: 103.2 direct and 106.8 through the proxy, budget 52` (9066) and `106.8 direct and 106.8 through
  the proxy` (9076), with `[PASS] CONTROL with the switch off` and `[PASS] D the proxy delays every round
  trip: 654 round trips of a chain of 6 took 7.96 s` in the same runs.
- tests/test_postgres_round_trips.py (#117): `loading one stage took 6 round trips` and `7` in tenancy
  mode, `loading one workflow took 5` and `6`, `claiming one message took 3 round trips`, the
  per-message and per-stage budgets, and the six reads around a stage (`the upstream read took`, and
  so on).
- tests/test_pool_one_connection_per_thread.py and tests/test_engine_on_a_pool_of_one.py (#146): each
  waited for a second connection on a pool of one (`waited 2.0 s for a second connection on a pool of
  one`, `of 8 transactions failed`).
- tests/test_postgres_framed_start.py: a statement after a raw `COMMIT` or a `conn.transaction()`
  block `ran with tenant ''`, and a refused arm was not refused again (`DID NOT RAISE`).

The class behind #146 was measured, not only the reported site: the tests job of pipeline 9060 (45098)
ran the 0.39.0 engine under `tests/borrow_watch.py` and recorded 2,512 borrows by a thread that already
held a connection of the same pool, in 388 tests.

Red on the branch for a defect of the fix itself: pipeline 9066 (tests job 45152) failed
`test_a_transaction_setting_the_host_put_on_the_connection_is_kept` (3 ids), the two `-plain` ids of
`test_a_statement_after_a_transaction_that_ended_without_commit_runs_armed_in_a_new_one` and
`test_a_refused_arm_is_refused_again_at_the_next_statement[plain]` with `RecursionError`: with
`STABILIZE_PG_PIPELINE=0` or a host transaction setting, the arm statement re-entered the hook. The same
run failed `test_one_more_stage_in_a_chain_costs_at_most_52_round_trips` at 53.5. Both were fixed in
b265034, and pipeline 9076 ran the suite green on Python 3.14 (3,634 passed, job 45214) and 3.11 (45216).

Pools of one connection: the sweep job of pipeline 9076 (45225) ran the 2,886 tests that are not
SQLite-only with every pool cut to one connection and an 8 s wait. 2,873 passed, and no thread borrowed
while it held a connection. The 13 that failed hold several connections by design:
`test_event_transaction_order` (5 ids, a second thread reads while the handler's transaction is open),
`test_eight_transactions_that_each_store_a_finished_stage_commit_on_a_pool_of_eight`,
`test_tenants_do_not_block_each_other_on_the_admission_lock`, and 6 tests that assert a pool's size or
options. The sweep job was removed from `.rodmena/ci.yml` after that run. From 0.40.0 the autouse
fixture `one_connection_per_thread` fails a test in which a thread borrows from a pool it holds.

Release candidate d259e5f, pipeline 9088: the falsify job (45272) ran the 31 tests of
`expect/0.39.0.tests` and `probe_round_trips_per_stage.py` on published 0.39.0, and each went red for its
stated reason (32 of 32), the three newest among them: `before the commit, reads of the stage returned`,
`the read failed with PoolTimeout` and `the read ran outside the transaction it was made in`. On the
checkout the suite passed on Python 3.14 (3,637 passed, job 45268) and 3.11 (3,626 passed, 45270), the
existing suite passed on published 0.39.0 (45271), and the round-trip probe printed 49.5 round trips for
one more stage, direct and through the proxy, and 106.5 with `STABILIZE_PG_PIPELINE=0` (fleet job 45278).

Merge commit faf0d0a, pipeline 9103 on main: falsify job 45369 again 32 of 32 red on published 0.39.0; suites
3,637 passed (45365) and 3,626 passed (45367); round-trip probe 49.5 and 49.5, 106.5 with the switch off
(45375).

Merge commit c1b0c49, pipeline 9106 on main, the gate of 0.40.0: falsify job 45409 32 of 32 red on published
0.39.0; suites 3,637 passed (45405) and 3,626 passed (45407); the existing suite passed on published 0.39.0
(45408); round-trip probe 49.5 and 49.5, 106.5 with the switch off (45415). Manual red-proofs: 394 of 394 red
on their mutant and green without it (132 in job 45420, 131 in 45421, 131 in 45422), the 47 diffs of the new
tests among them. The wheel and the sdist of 9106 have the sha256 of those of 9103
(168a5cd0836a5f8dca79574f612dd4634ca244e7379ff99551468f8bb20463b9 and
6e2fa5c44f74659c54e20061bd89bee91655798789c5e2325c1ae8c3b0ebddab).


2026-12-11, after 0.40.0. Pipeline 9118 on the tagged commit 9450317: both suites, the baseline, the falsify
job, the bench and the fleet probes succeeded; manual-proof shards 1 and 2 succeeded (jobs 45478 and 45479);
shard 3 (job 45480) timed out after 82 minutes with 128 ids proven and none failed, while PR 18's pipelines
9123 and 9132 ran beside it. The red-proof shards failed or timed out (#115). Pipeline 9132 on PR 18 at
f22f706, whose `src/` equals the tagged commit's: 394 of 394 manual proofs red on their mutant (132 in job
45555, 131 in 45556, 131 in 45557), 3,637 and 3,626 tests passed, 31 tests and 1 probe red on published 0.39.0
(job 45544). The four tests changed for #148 are among the proven ids.


2026-12-24, before 0.41.0 (#149 to #155). `expect/0.40.0.tests` names 201 tests. Pipeline 10589 at fa78009
(scratch branch, PR 19) ran 200 of them on published 0.40.0 (falsify job 51889) and pipeline 10592 at cd81062
the newest one (51914). Each went red for its stated reason. `probe_random_flows.py` and
`probe_guide_examples.py` went red in 10589 too. In that pipeline the suite passed on Python 3.14 (4,643
passed, job 51885) and 3.11 (4,632 passed, 51887), the suite of 0.40.0 passed on 0.40.0 (51888), and the safe
and the destructive probes passed (51886). The new test files as a whole were run on 0.40.0 in pipeline 10584:
661 tests failed, 1 could not start and 234 passed (jobs 51864, 51865 and 51866). A test that passes on both
releases there guards behaviour that must not change, and has a mutant of its own.

Mutants. 728 manual red-proof diffs, 334 of them new and 48 re-made for the changed source. Two survived in
pipeline 10584 (job of shard 2) and were replaced, because the tests reached another line than the one the
diff changed. The corrected ones went red in job 51895, and the newest one in job 51915.

Random workflows. `probe_random_flows.py` compares statuses, runs per stage and inputs with a model of the
documented rules, in nine modes. Pipeline 10590 at 9c47a19: 0 of 2,500 workflows differ in each of order,
loop, pause, cancel and restart, 0 of 2,000 in stop and grow, 0 of 1,500 in crash and stale (jobs 51902 to
51906). In that pipeline a workflow differs too when a start or a completion is sent again more than 100
times. A model that expects one more run is refuted in each job.

Upgrade. Pipeline 10592: work begun under 0.33.2 and under 0.40.0 finished under the checkout (6 of 6 each).
One processor of each release ran 200 of 200 one-stage workflows on SQLite and 200 of 200 on PostgreSQL with 0
effects repeated and 0 missing (job 51911). `upgrade_random_flows.py` handed 2,204 random workflows from
0.40.0 to the checkout, and 1 differed from the model (51912). It handed 1,070 others back and forth six
times, and 3 differed (51913). Published 0.40.0 makes each of the four differences alone, and an invented
difference was not found.

Three faults of the checks themselves were found on the way. The guide probe had printed a failure in jobs
51638, 51678 and 51713 behind a step that ended with `|| echo`, and the jobs were green. A test that logged
half of a surrogate pair ended pytest-xdist with an internal error at 88 % in pipeline 10584. The first
version of the upgrade check gave its tasks 60 s from their start under 0.40.0, and 58 of 299 workflows timed
out.

The upgrade check also found one more fault. When 0.40.0 cannot plan a stage it leaves the stage RUNNING, and
its recovery then runs the tasks of that stage. `StageGraphBuilder.append` raises at the second child it did
not create through `create_synthetic`, so in three of 1,572 handed over workflows (job 51908) such a stage was
still open after the upgrade. Recovery of the checkout ends it
(`test_recovery_ends_a_stage_whose_planning_failed`), and step D of `upgrade_inflight.py` has the published
release leave such a stage behind.

Pull request 20 at fb465ff, pipeline 10593: the suite passed on Python 3.14 (4,645 passed, job 51918) and 3.11
(4,634 passed, 51920), 201 of 201 tests went red on published 0.40.0 (51922), and the baseline, the probes,
the upgrade (1 of 437 and 0 of 394 random workflows differ, the one also under 0.40.0 alone), the soak, the
bench and the fleet jobs succeeded. 727 of 728 manual proofs succeeded (51933 to 51940). The other one,
`test_a_lock_whose_renewals_never_land_ends_and_the_message_is_delivered_again`, was red on the unchanged code
because it measured the lock from the start of the handler. Under load that test failed 32 of 204 times (job
51973), and the version that measures from the claim passed 204 of 204 (#156). A second diff for it makes 729.
The four red-proof shards failed or timed out as before (#115): 1,579, 1,515 and 1,588 proven in shards 2 to
4, none of the 32 new test files among the unproven.

Pull request 20 at fc9f7bc, pipeline 10603, the gate of 0.41.0: 4,645 tests passed on Python 3.14 (job 51977)
and 4,634 on 3.11 (51979), 201 of 201 tests and 2 of 2 probes went red on published 0.40.0 (51981), 729 of 729
manual proofs succeeded (51992 to 51999), and 0 of 437 and 2 of 395 random workflows differed in the upgrade
job, the two also under 0.40.0 alone (51982). The other deciding jobs succeeded. The merge of the pull request
(50972b3, the same tree) cancelled the four red-proof shards after 77 minutes.

0.41.0 was tagged at f1f6769 (`v0.41.0`), the merge of pull request 22, on 2026-12-24 (#157, #158). The tag was not
set on 50972b3 or e8ca03f, because fresh random workflows and a review of the known limits found further faults after
them. `expect/0.40.0.tests` names 216 tests and `audit/redproof/manual/` holds 756 diffs.

Pull request 22 at daaa536, pipeline 10709, has the same tree as f1f6769: 4,725 tests passed on Python 3.14 (job
52663) and 4,714 on 3.11 (52665), 216 of 216 tests went red on published 0.40.0 (52667), and 34 probes on SQLite
passed (52664). In the upgrade job 1 of 434 random workflows differed, also under 0.40.0 alone, and 0 of 393 that
changed hands six times (52668). The baseline, rls, wheel, soak, bench and fleet jobs succeeded.

All stored faults: 756 of 756 went red in pipeline 10711 (jobs 52686 to 52697, 63 each).

The probe job runs `PROBE_SET=sqlite`. The other jobs name 16 of the 55 PostgreSQL probes, and no job had run the
other 39 on this release. They passed on the release tree in pipeline 10712 (jobs 52698 to 52700). #159 adds a job
for them.

Order of tied messages: the whole suite ran twice with `ORDER BY deliver_at, random()` in the claim of the
PostgreSQL queue (pipeline 10707). One test failed as expected, because it compares the text of that statement.
The first such run had found three tests that assumed an order. The engine was right in each case.

Published files: `stabilize-0.41.0-py3-none-any.whl`, sha256
805bbe2d44ed72dc8c6045b76e11b9fe21128dd6aa1149f12b2c51ed7c3103bd, and `stabilize-0.41.0.tar.gz`, sha256
8b2f4e7377a25b28b8b05043d85e68515e0dc0000e847161cd92a48c1d75f0b2, both from job 52713 (pipeline 10714). An install
from PyPI holds the same 417 files as the wheel. It ran a chain, a loop of 17 passes with `_max_jumps` 12 and
`max_iterations=0`, and a frozen worker process, which ended TERMINAL at its timeout.
