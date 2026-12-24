# #150: Jumps through joins, nested loops and loop bodies

- Ticket: issuedb #150
- Status: closed 2026-12-24

## EARS SPEC

- [REQ-01] When a stage jumps forward, the engine shall start each stage outside the jump path whose upstreams the jump completed.
  - Why: C8. A join behind the jumping stage never started.
- [REQ-02] When a stage jumps backward, the engine shall reset every stage on the path from the target to the jumping stage.
  - Why: C62. A join on the path kept its old result and the workflow never ended.
- [REQ-03] When a stage jumps backward, the engine shall leave a join that is not on that path unchanged.
- [REQ-04] When an outer loop starts a new pass, the engine shall give its inner loop the full iteration budget again.
  - Why: C4, C4d, C4e.
- [REQ-05] While an inner loop runs, the engine shall keep the iteration count of the outer loop unchanged.
  - Why: C5b. 0.40.0 never ended the outer loop.
- [REQ-06] When a loop condition reads `loop_iteration`, the engine shall supply the count of that loop in its current pass.
  - Why: C4b.
- [REQ-07] When a `repeat_until` loop never meets its condition, the engine shall run the body `max_iterations` times.
  - Why: C63. 0.40.0 ran it once more.
- [REQ-08] When a loop body declares requisites inside the body, `LoopBuilder` shall keep them.
  - Why: C16.
- [REQ-09] When a loop body stage declares no requisite, `LoopBuilder` shall place it after the previous stage of the list.
- [REQ-10] If a workflow stored by 0.40.0 is inside a loop, then the engine shall continue it from the stored count.
- [REQ-11] When a loop ends, the engine shall give the stage behind it the variables of the last pass.
- [REQ-12] When an outer loop starts a new pass, the engine shall restore the context that the inner loop's stages declared.
- [REQ-13] When a jump targets a multi-merge stage, the engine shall run that stage once for the jump.
- [REQ-14] When the engine follows a chain of stages for a jump, it shall not recurse per stage.
  - Why: a chain longer than the Python recursion limit failed the jump.
- [REQ-15] The engine shall keep the latest 100 entries of the jump history of a stage.
  - Why: assumption: 100 entries are enough to read a loop. 0.40.0 kept every entry in the stage context.
- [REQ-16] When no jump limit applies, the engine shall log the number of the jump without a limit.
  - Why: C24, moved here from #154 REQ-09. The log said `jump #1/12` for a loop that the limit does not cover.
- [REQ-17] When a jump, a loop or a restart enters a stage again, the engine shall run each before-stage once in that pass.
  - Why: with a fixed `ref_id` the workflow stopped, and without one the before-stages added up from pass to pass.
- [REQ-18] When a jump, a loop or a restart enters a stage again, the engine shall run the synthetic stages at every depth again.
  - Why: only the direct children were reset.
- [REQ-19] When a jump enters a stage again, the engine shall remove the on-failure stages of the earlier pass.
  - Why: they ran as after-stages of a pass that succeeded.
- [REQ-20] When a join is restarted, the engine shall keep the record of the branches that a split left out of it.
  - Why: a restarted multi-merge stage ran for branches that had not been chosen (random workflows with restarts).
- [REQ-21] When a restart returns an ended workflow to RUNNING, the engine shall start each stage that can start.
  - Why: the start of a stage that arrived after the end was dropped, and the restarted workflow then waited for it (random workflow 10).
- [REQ-22] When a stage fails, the engine shall send no cancellation for that stage.
  - Why: the message had no effect on the failed stage, and it canceled the stage when a restart came before it (random workflow 12075).
- [REQ-23] If a `StartTask` message belongs to an earlier run of its task, then the engine shall ignore the message.
  - Why: a worker that held the message during a jump started the task of the next run. The stage then stayed RUNNING for good (random workflow 20190).
- [REQ-24] If a jump interrupts the run of a multi-merge stage, then the engine shall run that stage for the same upstream again.
  - Why: the first form of REQ-13 counted the interrupted run as done (random workflow 20012).
- [REQ-25] When no upstream of a multi-merge stage completes again after a jump, the engine shall run that stage once.
  - Why: the stages behind it need its outputs, and an AND join in its place runs once too (random workflow 20287).
- [REQ-26] While an ancestor runs again, the engine shall give a stage behind a finished reader of it the outputs of its last complete run.
  - Why: the stage started without these outputs (random workflow 20256).
- [REQ-27] While a branch of a loop pass has not completed, the engine shall give the stages of that pass no outputs from its earlier pass.
  - Why: a discriminator inside a loop starts before all its branches have completed.
- [REQ-28] If a restarted stage of an ended workflow cannot start, then the engine shall end the workflow again.
  - Why: the workflow was RUNNING with no message left (random workflow 30951).
- [REQ-29] When a stage is planned again, the engine shall remove each copied value that no ancestor supplies now.
  - Why: a stage in a loop read the outputs of a branch that the current pass had left out. The guide says that a stage reads its ancestors again.
- [REQ-30] If the stage declared a value for such a key, then the engine shall restore the declared value.
  - Why: the caller's own value applies whenever no ancestor replaces it.
- [REQ-31] When a jump or a restart resets a stage, the engine shall discard each message of that stage that a worker holds.
  - Why: only the messages in the queue were deleted. A `SkipStage` that a worker held skipped the stage in the next pass (random workflow 40200).
- [REQ-32] When a jump or a restart resets a stage, the engine shall count a reader that can start as one that has started.
  - Why: a `SkipStage` for the reader was on its way during the jump. The stage behind it ran without the outputs (random workflow 101992).
- [REQ-33] When a member of a deferred choice without a winner runs again, the engine shall decide the choice from the new result.
  - Why: the failed choice kept an owner. A restarted member lost to it even when it succeeded, and the workflow ended SUCCEEDED without a winner (random restart 330129).
- [REQ-34] If the new result is a failure, then the engine shall end the workflow as TERMINAL.
  - Why: the same owner turned the second failure into SKIPPED.
- [REQ-35] If a stage was claimed before its ancestor was reset, then the engine shall plan the stage with that ancestor's last complete run.
  - Why: a worker died between the claim and the plan, and a jump came before the redelivery (random workflow 61608).
- [REQ-36] When a multi-merge stage is armed for its next firing, the engine shall release the mutex of the stage and of its children.
  - Why: a restarted upstream with the same mutex and the armed stage waited for each other for good.
- [REQ-37] If a task of a stage ran before the stage started, then the engine shall reset the tasks of that stage when it starts.
  - Why: a 0.40.0 worker can run a task of a stage that a jump has reset. The stage then starts, its first task counts as done, and the workflow stays RUNNING (loop 10286, both releases on one queue).

## SYNTHESIS

### Technical Problems

1. The set of stages a jump invalidates or releases (REQ-01 to REQ-03).
2. One counter per loop, carried through merges that are last-write-wins (REQ-04 to REQ-07, REQ-10).
3. A body graph that the builder replaced by a chain (REQ-08, REQ-09).
4. A message that outlives the run it was sent for (REQ-22, REQ-23, REQ-31, REQ-37).
5. State of the run before that others still depend on (REQ-13, REQ-20, REQ-24 to REQ-27, REQ-29, REQ-30, REQ-32 to REQ-36).
6. A workflow that is open and has no message left (REQ-21, REQ-28).

### Solution Domains

1. Graph reachability: the path set is the intersection of the target's descendants and the source's ancestors.
2. Namespaced state: a map from the loop's own reference to its count, merged by key.
3. Graph composition: sources and sinks of a subgraph are joined to the entry and the condition.
4. Fencing token: the generation of a task, which `RunTask` and `CompleteTask` already compare.
5. Versioned reads: a reader that has read one version is followed by readers of the same version.
6. Liveness: the message that reopens a workflow also sends the one that can close it.

### Alternatives

- REQ-04: a map `_loop_iterations` keyed by loop [CHOSEN: survives nesting and parallel loops]; clear the shared counter at the outer entry [REJECTED: the merge brings the ancestor value back]; keep the count on the condition's row only [REJECTED: a jump resets that row].
- REQ-02: seed the reset with the path set, then apply the existing closure [CHOSEN]; reset every descendant of the target [REJECTED: runs unrelated branches again].
- REQ-23: compare the generation [CHOSEN: all four senders set it since 0.34.0]; refuse the start while the stage is NOT_STARTED [REJECTED: the next run may have started already].
- REQ-31: record the deleted messages that were delivered as processed and refuse them right after the stage is read [CHOSEN: a handler stores against the version it read, so a later reset makes it start over and meet the check]; rely on the mark alone [REJECTED: `StartStage` claims its stage in an earlier transaction, and `CancelStage` cancels the task in this process first]; a generation in each message type [REJECTED: a stage without tasks has none, and old messages carry none].
- REQ-25: run once without an upstream [CHOSEN]; skip the stage [REJECTED: the jump has cleared its outputs, and the stages behind it would be skipped too].
- REQ-26: keep the outputs with the ref_ids of their readers in `_last_complete_run` until the stage completes again [CHOSEN]; keep them in `outputs` [REJECTED: the tasks of the next run would merge into them]; give them to every stage [REJECTED: breaks REQ-27].
- REQ-28: send `CompleteWorkflow` with the restart [CHOSEN]; refuse the restart [REJECTED: the caller may restart the missing upstream next].
- REQ-33: store no owner for a choice that nobody won, and remove the one 0.40.0 stored [CHOSEN: the count of settled members already says that all failed]; release the owner in each restart and jump [REJECTED: two more places that must know about choices].
- REQ-36: release the mutex claim with the row that arms the stage [CHOSEN: the choice claims stay, so a decided choice stays decided]; take over the claim of an owner that is NOT_STARTED [REJECTED: under READ COMMITTED a second starter can read an owner that has just started as NOT_STARTED].
- REQ-35: count the stage itself among the readers of the last run [CHOSEN]; reset a claimed stage with the jump [REJECTED: it lies outside the scope of the jump].
- REQ-37: reset the tasks at the claim [CHOSEN: one check of the statuses already loaded]; send `CompleteStage` for it [REJECTED: the early run read the values of the pass before]; leave it to recovery [REJECTED: a deployment may run none].
- REQ-32: count the stages whose join is met [CHOSEN]; count every stage that has not started [REJECTED: a loop with any stage behind it would store its outputs twice].

### Falsification of the plan

- A 0.40.0 worker reads `_loop_iteration` only. The new code publishes both, so a mixed fleet behaves as 0.40.0 does.
- `STABILIZE_MERGE_STRICT` raises when unordered ancestors write one key. The merge joins the maps of this key and does not report it.
- A `StartTask` without a generation comes from a release before 0.34.0 and is accepted, as before.
- A 0.40.0 worker leaves `_last_complete_run` on a stage that completes. The read ignores it, because the stage is complete.
- The key for the last run must not be one that a task writes. `ShellTask` stores the output of a failed attempt as `_last_outputs`, which was the first name chosen here.
- The ancestor read loads the context of unfinished ancestors only. An AND join has none.
- `_max_jumps` still does not limit `LoopBuilder` loops. `max_iterations` does. The guide states it.

## VERIFICATION

CI pipeline 10589 at commit `fa78009`, tests on the fixes and on `stabilize==0.40.0` from PyPI.

The gate of pull request 20 at fc9f7bc, pipeline 10603, ran the same tests again: 4,645 passed on Python 3.14 (job 51977) and 4,634 on 3.11 (51979), 201 of 201 red on 0.40.0 (51981), 729 of 729 manual proofs (51992 to 51999).

- [x] REQ-01: `tests/test_jumps_through_joins.py::test_a_forward_jump_does_not_strand_a_join` 4 passed (2 of 4 failed on 0.40.0)
- [x] REQ-02: `tests/test_jumps_through_joins.py::test_a_backward_jump_through_a_join_finishes` 8 passed (4 of 8 failed on 0.40.0)
- [x] REQ-03: `tests/test_jump_fanin.py::test_fan_in_stage_not_reset_on_backward_jump` 2 passed; `tests/test_jump_fanin_traversal.py::test_fan_in_with_external_upstream` 1 passed
- [x] REQ-04: `tests/test_nested_loops.py::test_an_inner_counter_loop_gets_its_budget_on_every_outer_pass` 2 passed (2 of 2 failed on 0.40.0); `tests/test_nested_loops.py::test_an_inner_repeat_until_gets_its_budget_on_every_outer_pass` 2 passed (2 of 2 failed on 0.40.0); `tests/test_nested_loops.py::test_an_exhausted_inner_loop_gets_its_budget_on_every_outer_pass` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-05: `tests/test_nested_loops.py::test_an_outer_loop_stops_at_its_own_max_iterations` 2 passed (2 of 2 failed on 0.40.0); `tests/test_nested_loops.py::test_max_iterations_bounds_an_outer_loop_around_an_inner_one` 2 passed (also passes on 0.40.0)
- [x] REQ-06: `tests/test_nested_loops.py::test_every_counter_alias_counts_passes` 6 passed (2 of 6 failed on 0.40.0); `tests/test_nested_loops.py::test_repeat_until_counts_passes` 4 passed (also passes on 0.40.0)
- [x] REQ-07: `tests/test_nested_loops.py::test_max_iterations_bounds_the_body_runs` 4 passed (2 of 4 failed on 0.40.0)
- [x] REQ-08: `tests/test_nested_loops.py::test_a_loop_body_keeps_its_declared_graph` 1 passed (1 of 1 failed on 0.40.0)
- [x] REQ-09: `tests/test_nested_loops.py::test_a_loop_body_without_declared_requisites_runs_in_list_order` 1 passed (1 of 1 failed on 0.40.0)
- [x] REQ-10: `tests/test_nested_loops.py::test_a_loop_stage_stored_by_an_older_release_keeps_its_count` 1 passed (also passes on 0.40.0)
- [x] REQ-11: `tests/test_nested_loops.py::test_a_loop_hands_its_final_variables_to_the_stage_behind_it` 4 passed (2 of 4 failed on 0.40.0)
- [x] REQ-12: `tests/test_nested_loops.py::test_an_inner_loop_starts_from_its_declared_variables_on_every_outer_pass` 4 passed (4 of 4 failed on 0.40.0)
- [x] REQ-13: `tests/test_jumps_through_joins.py::test_a_jump_runs_a_multi_merge_once` 8 passed (6 of 8 failed on 0.40.0)
- [x] REQ-14: `tests/test_jumps_through_joins.py::test_a_jump_target_is_found_behind_a_long_chain` 1 passed (1 of 1 failed on 0.40.0)
- [x] REQ-15: `tests/test_jumps_through_joins.py::test_the_jump_history_does_not_grow_without_a_bound` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-16: `tests/test_jumps_through_joins.py::test_the_log_names_the_limit_that_applies` 4 passed (2 of 4 failed on 0.40.0)
- [x] REQ-17: `tests/test_stage_reentry.py::test_each_pass_of_a_jump_runs_the_before_stages_once` 4 passed (4 of 4 failed on 0.40.0); `tests/test_stage_reentry.py::test_a_restart_runs_the_before_stages_once_more` 4 passed (4 of 4 failed on 0.40.0)
- [x] REQ-18: `tests/test_stage_reentry.py::test_the_children_of_a_child_run_again_too` 4 passed (4 of 4 failed on 0.40.0)
- [x] REQ-19: `tests/test_stage_reentry.py::test_a_retry_from_an_on_failure_stage_does_not_run_that_stage_again` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-20: `tests/test_stage_reentry.py::test_a_restart_keeps_the_choice_of_the_split_before_a_merge` 4 passed (4 of 4 failed on 0.40.0)
- [x] REQ-21: `tests/test_stage_reentry.py::test_a_restart_of_an_ended_workflow_starts_what_was_about_to_start` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-22: `tests/test_stage_reentry.py::test_a_failed_stage_leaves_no_cancellation_that_could_meet_its_restart` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-23: `tests/test_held_deliveries.py::test_a_task_start_counts_for_its_own_run` 8 passed (4 of 8 failed on 0.40.0)
- [x] REQ-24: `tests/test_jumps_through_joins.py::test_a_firing_that_a_jump_interrupts_runs_again` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-25: `tests/test_jumps_through_joins.py::test_a_merge_runs_in_each_pass_of_a_loop` 4 passed (4 of 4 failed on 0.40.0)
- [x] REQ-26: `tests/test_held_deliveries.py::test_a_stage_reads_the_last_outputs_of_an_ancestor_that_runs_again` 6 passed (6 of 6 failed on 0.40.0)
- [x] REQ-27: `tests/test_held_deliveries.py::test_a_pass_of_a_loop_does_not_read_a_branch_of_the_pass_before_that_has_not_finished` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-28: `tests/test_stage_reentry.py::test_a_restart_of_a_stage_that_can_never_start_ends_the_workflow_again` 4 passed (4 of 4 failed on 0.40.0)
- [x] REQ-29: `tests/test_stage_reentry.py::test_a_pass_reads_nothing_from_a_branch_that_it_leaves_out` 4 passed (4 of 4 failed on 0.40.0)
- [x] REQ-30: `tests/test_stage_reentry.py::test_a_pass_reads_nothing_from_a_branch_that_it_leaves_out` 4 passed (4 of 4 failed on 0.40.0)
- [x] REQ-31: `tests/test_held_deliveries.py::test_a_message_that_a_worker_holds_over_a_reset_has_no_effect` 18 passed (18 of 18 failed on 0.40.0); `tests/test_held_deliveries.py::test_a_message_whose_stage_is_reset_while_it_is_handled_has_no_effect` 18 passed (18 of 18 failed on 0.40.0)
- [x] REQ-32: `tests/test_held_deliveries.py::test_a_stage_behind_one_that_is_being_skipped_reads_the_last_outputs_of_an_ancestor_that_runs_again` 4 passed (4 of 4 failed on 0.40.0)
- [x] REQ-33: `tests/test_failed_choices.py::test_the_failed_member_of_a_choice_nobody_won_wins_it_when_a_restart_succeeds` 2 passed (2 of 2 failed on 0.40.0); `tests/test_failed_choices.py::test_the_pruned_member_of_a_choice_nobody_won_wins_it_when_a_restart_succeeds` 2 passed (2 of 2 failed on 0.40.0); `tests/test_failed_choices.py::test_a_choice_nobody_won_is_decided_again_after_a_jump` 2 passed (2 of 2 failed on 0.40.0); `tests/test_failed_choices.py::test_the_claim_an_older_release_left_on_a_choice_nobody_won_does_not_decide_it` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-34: `tests/test_failed_choices.py::test_a_restarted_member_that_fails_again_fails_the_workflow_again` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-35: `tests/test_held_deliveries.py::test_a_claimed_stage_is_planned_with_the_last_outputs_of_an_ancestor_that_runs_again` 4 passed (4 of 4 failed on 0.40.0)
- [x] REQ-36: `tests/test_slot_and_mutex_release.py::test_a_merge_that_waits_for_its_next_firing_holds_no_mutex` 4 passed (4 of 4 failed on 0.40.0)
- [x] REQ-37: `tests/test_held_deliveries.py::test_a_stage_whose_task_ran_before_the_stage_started_runs_all_its_tasks` 4 passed (4 of 4 failed on 0.40.0)
