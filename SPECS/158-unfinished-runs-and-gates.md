# #158: Outputs lost behind an unfinished run, gates that close in a failing workflow, and a win lost to a restart

- Ticket: issuedb #158
- Status: closed

## EARS SPEC

- [REQ-01] If a later run of a stage ends unfinished (CANCELED, STOPPED, SKIPPED or TERMINAL), then the engine shall supply the outputs of its last complete run.
  - Why: random workflows 1400025 (stop) and 1400856 (grow). A multi-merge stage completed one run, its next run was canceled, and the stages further behind lost the outputs that the stage between them had used.
- [REQ-02] When a later run of a stage ends as SUCCEEDED or FAILED_CONTINUE, the engine shall supply the outputs of that run.
- [REQ-03] When a stage that ended with an unfinished run is reset again, the engine shall keep the outputs of its last complete run.
- [REQ-04] When a stage with `output_reducers` is planned, the engine shall reduce the outputs that REQ-01 and REQ-02 define.
  - Why: the reducers and the `stageEnabled` expression read the stored outputs of the upstream stages directly.
- [REQ-05] When the engine evaluates a `stageEnabled` expression that names a stage, it shall use the outputs that REQ-01 and REQ-02 define.
- [REQ-06] While a stage without a parent is TERMINAL, the engine shall keep a gated stage in NOT_STARTED unless its milestone has the required status.
  - Why: random workflow 1400991 (restart). In a workflow that was about to end as TERMINAL, the gated stage was skipped or left alone, depending on the order of the messages. After a restart of the failed stage a skipped one stayed skipped, and the stages behind it ran.
- [REQ-08] If a workflow has a TERMINAL stage and only gated stages are left to run, then the engine shall end the workflow as TERMINAL.
  - Why: random workflows 1501660, 1501732 and 1501964 (restart). After a restart of another stage, the first version of REQ-06 left the workflow RUNNING.
- [REQ-09] While another stage of such a workflow is running, the engine shall not end the workflow for a gated stage.
- [REQ-07] When a failed stage is restarted and the milestone then reaches the required status, the engine shall start the gated stage.
- [REQ-10] When the winner of a deferred choice is restarted, the engine shall keep its win.
  - Why: random workflow 1501253 (restart). The restart released the win. A sibling that was still running completed first and won, so the stages behind both members ran.
- [REQ-11] If a restarted winner fails, is skipped or is canceled, then the engine shall release its win.
  - Why: an operator changes to the other branch by restarting a loser. In 0.40.0 the loser was pruned again after the winner had failed in its second run, and nobody could win the choice any more.

- [REQ-12] If a canceled workflow has a STOPPED stage with `completeOtherBranchesThenFail`, then the engine shall end the workflow as TERMINAL.
  - Why: the full suite on Python 3.11 (CI job 52461). The workflow ended as CANCELED when the stage behind a running one was canceled first, and as TERMINAL in every other order.

## SYNTHESIS

Solution domain: snapshot reads of a versioned value; state machine guards.

- REQ-01 to REQ-03: keep the entry `_last_complete_run` until a run ends as SUCCEEDED or FAILED_CONTINUE [CHOSEN: one rule for every status, and the entry exists already].
- Copy the earlier outputs back into `stage.outputs` when a run is canceled [REJECTED: `stage.outputs` is documented as the latest run, and an unfinished run can have outputs of its own].
- REQ-04 and REQ-05: one function, `outputs_read`, for the stages that are read as objects [CHOSEN]; a new store method [REJECTED: every store would have to add it].
- REQ-06: hold the gate while the workflow is about to fail [CHOSEN: a workflow with a TERMINAL stage ends without waiting for the gated stage]; hold it behind any halted stage [REJECTED: a workflow with a STOPPED branch goes on, and a gate that never closes would keep it open].

- REQ-10: keep the claim over the restart [CHOSEN: the stages behind the winner have run and are not reset by a restart]; mark each sibling as a loser when the choice is won [REJECTED: a loser restarted at the same time could still take the win].
- A jump still releases the win. It resets the stages behind the winner as well, so the new pass decides the choice again.

Callers whose contract changes:

- `record_settle_row` is called when a stage is skipped or canceled. It now releases a win as well. A stage that completed never reaches either call.

- `set_stage_status` and `_end` keep the entry for unfinished runs. Readers of the entry: `merged_ancestors` in both stores through `context_if_unfinished`, `last_outputs`, `outputs_read`. `rearm` replaces it only after a complete run, because `fires_again` and `_rearm_multi_merge` act on completed stages.
- `gate_of` has one caller, `_held_at_milestone`. Its WAIT branch registers the stage with the milestone and sends the start message again after the retry delay. That message is dropped when the workflow has ended. When only gated stages are left it sends `CompleteWorkflow` instead (`fails_at_its_gates`).

The model of the random workflows had a fault of its own: it evaluated the split of a stage that fails. The engine does not, and the guide says so for skipped stages. The model now follows the engine's rule, and it reports a gated stage that was skipped because of a failure. Random workflow 2000738 (restart) showed a second fault of the model. A stage behind a choice ran, the winner was restarted, and the workflow then failed and canceled it. The model had forgotten the first win.

## VERIFICATION

- [x] REQ-01: `tests/test_runs_that_do_not_finish.py::test_a_later_run_that_does_not_finish_leaves_the_outputs_of_the_finished_one` passed on SQLite and PostgreSQL (CI job 52396, 744 tests passed); three of its cases fail on published 0.40.0 and all fail on a stored fault (job 52278); random workflows 1400025 and 1400856 came out as expected 100 of 100 times each (job 52399)
- [x] REQ-02: the `succeeded` and `SUCCEEDED` cases of `tests/test_decision_reads.py` and `tests/test_runs_that_do_not_finish.py` passed on SQLite and PostgreSQL (CI job 52396, 744 tests passed), and fail on their stored faults (jobs 52278 and 52279)
- [x] REQ-03: `tests/test_decision_reads.py::test_a_reset_keeps_the_outputs_of_the_last_complete_run_for_their_readers` passed on SQLite and PostgreSQL (CI job 52396, 744 tests passed), and fails on its stored faults (job 52279)
- [x] REQ-04: the `reducer` cases of `tests/test_runs_that_do_not_finish.py::test_a_join_that_started_reads_the_last_complete_run_of_each_stage_it_requires` passed on SQLite and PostgreSQL (CI job 52396, 744 tests passed), and fail on a stored fault (job 52278)
- [x] REQ-05: the `expression` cases of the same test passed on SQLite and PostgreSQL (CI job 52396, 744 tests passed), and fail on a stored fault (job 52278)
- [x] REQ-06: `tests/test_joins_choices_milestones.py::test_a_gated_stage_waits_for_the_restart_of_the_stage_that_failed_before_its_milestone` passed on SQLite and PostgreSQL (CI job 52396, 744 tests passed), and fails on a stored fault (job 52280); random workflow 1400991 came out as expected 100 of 100 times (job 52399)
- [x] REQ-07: the same test restarts the failed stage and the gated stage then runs
- [x] REQ-08: `tests/test_joins_choices_milestones.py::test_a_reopened_workflow_that_failed_ends_when_only_gated_stages_are_left` passed on SQLite and PostgreSQL (CI job 52396, 744 tests passed), and fails on its stored faults (job 52280); random workflows 1501660, 1501732 and 1501964 came out as expected 100 of 100 times each (job 52399)
- [x] REQ-09: the `two` case of the same test has another stage running when the gate is evaluated, and that stage ends before the workflow does
- [x] REQ-10: `tests/test_restarted_winners.py::test_a_sibling_that_still_runs_does_not_take_the_win_of_a_restarted_member` passed on SQLite and PostgreSQL (CI job 52396, 744 tests passed) in both claim modes, fails on published 0.40.0 (job 52419) and on a stored fault (job 52398); random workflow 1501253 came out as expected 600 of 600 times (job 52330)
- [x] REQ-11: `tests/test_restarted_winners.py::test_a_restarted_winner_that_does_not_complete_leaves_the_choice_open` passed on SQLite and PostgreSQL (CI job 52396, 744 tests passed), and fails on two stored faults (job 52398)
- [x] REQ-12: `tests/test_stopped_branches.py::test_the_order_of_the_cancellations_does_not_decide_how_a_workflow_ends` passed on SQLite and PostgreSQL (job 52487), fails on published 0.40.0 (job 52485) and on two stored faults (job 52486). `audit/evaluations/check_cancel_order.py` compared 937,114 canceled workflows in each order of their cancellations and none ended in two ways (job 52484); with the fault put back it found 25,945 (job 52497). The test that failed in job 52461 passed 100 of 100 times (job 52489)

Random workflows on fresh seeds (pipeline 10671): 0 of 10,000 differ in restart, 0 of 4,000 in stop and grow, 0 of 6,000 in order, loop, pause and cancel, 0 of 3,000 in crash and stale.

## Tests that assumed an order

PostgreSQL gives the messages of one transaction the same `deliver_at`, and the queue orders by that column only. The order of such messages is open, and the engine promises none. Five tests assumed one and failed now and then: the two golden workflows (job 52501), `test_a_restarted_winner_that_does_not_complete_leaves_the_choice_open` (job 52536), `test_a_stage_that_was_waiting_is_not_started_after_its_workflow_ended` (job 52622), `test_a_join_behind_a_failed_branch_does_not_end_the_workflow_while_another_branch_runs` (job 52621) and `test_on_complete_two_terminal_members_end_the_workflow_once` (job 52625). The last three were found by running the whole suite twice with `ORDER BY deliver_at, random()`. The engine was right in each case, and the tests now fix the order they need or accept both.

The release tree (daaa536, merged as f1f6769 with the same files) passed the gate in pipeline 10709, and all 756 stored faults made their tests fail in pipeline 10711.
