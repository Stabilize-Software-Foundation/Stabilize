# #154: Statements in the guide that the engine does not keep

- Ticket: issuedb #154
- Status: closed 2026-12-24

## EARS SPEC

- [REQ-01] The flow control guide shall describe OR-join activation as the engine does it, with pruned edges.
  - Why: C22. The guide says the split writes `_activated_branches`.
- [REQ-02] The flow control guide shall state that `max_iterations` limits a `LoopBuilder` loop and `_max_jumps` does not.
  - Why: C24, asked by faultline-engine.
- [REQ-03] The guide shall state that `RestartStage` leaves completed downstream stages as they are.
  - Why: C20.
- [REQ-04] The guide shall state that `stageTimeoutMs` is checked when a task is delivered, so a suspended stage does not time out.
  - Why: C21.
- [REQ-05] The events guide shall show a `SnapshotPolicy` example that runs as printed.
  - Why: C52.
- [REQ-06] The operations guide shall name the grants a runtime role needs, including `SELECT` on `stabilize_tenancy`.
  - Why: C23, reported by Tollgate.
- [REQ-07] The operations guide shall state that the circuit breakers keep their state in `MG_DATABASE_URL` when it is set.
  - Why: C23.
- [REQ-08] The task guide shall state that `max_output_size` limits what is stored and not the memory of the run.
  - Why: C32.
- [REQ-09] WITHDRAWN: moved to #150 REQ-16, because it changes the engine and not the guide.
- [REQ-10] The guide shall describe the behaviour that #149 to #153 change.
- [REQ-11] The guide shall name only source paths that exist.
  - Why: five of the named files had become packages.

## SYNTHESIS

Solution domain: documentation that follows the tested behaviour; concept: each corrected statement names the test that shows it.

## VERIFICATION

CI pipeline 10589 at commit `fa78009`, tests on the fixes and on `stabilize==0.40.0` from PyPI.

The gate of pull request 20 at fc9f7bc, pipeline 10603, ran the same tests again: 4,645 passed on Python 3.14 (job 51977) and 4,634 on 3.11 (51979), 201 of 201 red on 0.40.0 (51981), 729 of 729 manual proofs (51992 to 51999).

- [x] REQ-01: `docs/guide/flow_control.rst`, OR-join section, read against `dag/readiness.py`; `tests/test_workflow_control_flow_patterns_combined.py::test_or_split_with_or_join_end_to_end` and `tests/test_branch_pruning.py` pass in the suite
- [x] REQ-02: `docs/guide/flow_control.rst`, loop section; `probe_random_flows.py` loop mode runs loops of more passes than `_max_jumps`, and `tests/test_jumps_through_joins.py::test_the_log_names_the_limit_that_applies` asserts the log line
- [x] REQ-03: `docs/guide/flow_control.rst`, section Restarting a stage; `tests/test_dynamic_multi_instance_edges.py::test_a_restarted_succeeded_stage_whose_downstream_already_ran_completes_the_workflow_again` passes in the suite
- [x] REQ-04: `docs/guide/resilience.rst` read against the only check of the budget, `handlers/run_task/handler.py:244`; no test runs a suspended stage past its budget
- [x] REQ-05: `probe_guide_examples.py` on the checkout and on 0.40.0 (guide job), check `snapshot`
- [x] REQ-06: `docs/guide/persistence.rst` names `SELECT` on `stabilize_tenancy`; `mg-check-grants` tests pass in the suite
- [x] REQ-07: `probe_guide_examples.py` on the checkout and on 0.40.0 (guide job), check `breaker`
- [x] REQ-08: `docs/guide/tasks.rst` read against `tasks/shell`; `tests/test_builtin_task_contracts.py::test_python_task_keeps_its_result_when_stdout_is_truncated` passes
- [x] REQ-10: the sections named in `CHANGELOG.md` under #149 to #153 were read against the changed code; `sphinx-build` finished in the guide job
- [x] REQ-11: `probe_guide_examples.py` on the checkout and on 0.40.0 (guide job), check `paths`
