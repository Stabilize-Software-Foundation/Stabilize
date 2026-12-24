# #149: Stage start, joins, choices, milestones, composite stages and recovery

- Ticket: issuedb #149
- Status: closed 2026-12-24

## EARS SPEC

- [REQ-01] If another transaction changes the stage row while `StartStage` claims or plans it, then the engine shall run the start again on the new row.
  - Why: 0.40.0 acknowledged the message and the stage never started, or stayed RUNNING without a plan (C1, C2).
- [REQ-02] If a second `StartStage` arrives while a live message holds the claim, then the engine shall leave the stage to the claiming message.
- [REQ-03] When a multi-merge stage has an upstream that a split did not select, the engine shall fire once per live upstream only.
  - Why: C3.
- [REQ-04] While a milestone stage has not reached the required status, the engine shall keep the gated stage in NOT_STARTED.
  - Why: C6. 0.40.0 started it at once.
- [REQ-05] When a milestone stage starts or completes, the engine shall evaluate the stages that wait for it.
- [REQ-06] If `milestone_status` is not the name of a status, then `Workflow.create` shall raise `ValueError`.
  - Why: C66.
- [REQ-07] If a member of a deferred choice was skipped or never started, then the engine shall let another member of the group start.
  - Why: C7.
- [REQ-08] While a jump target waits for a slot or a mutex, the engine shall keep the marker that lets it start without its upstreams.
  - Why: C10.
- [REQ-09] If an N-of-M join can no longer reach its threshold and no upstream halted, then the engine shall end the join as TERMINAL.
  - Why: C11. 0.40.0 waited `max_stage_wait_retries` times, one hour by default.
- [REQ-10] When the engine evaluates a `stageEnabled` expression, it shall use the context that the tasks of the stage would receive.
  - Why: C17.
- [REQ-11] If planning a stage fails, then the engine shall end the stage with its failure status, with or without declared tasks.
  - Why: C68.
- [REQ-12] If completing a synthetic stage raises an error, then the engine shall complete the parent stage.
  - Why: C69.
- [REQ-13] While an after-stage is SUSPENDED, PAUSED or BUFFERED, the engine shall keep the parent stage RUNNING.
  - Why: C13.
- [REQ-14] When a stage ends with a failure, the engine shall cancel its synthetic children that are active.
  - Why: C15.
- [REQ-15] If a before-stage halted, then recovery shall re-issue the completion of the parent and no `StartTask`.
  - Why: C9. 0.40.0 ran the parent's tasks after their setup had failed.
- [REQ-16] When recovery decides whether a NOT_STARTED stage can start, it shall apply the same readiness rule as `StartStage`.
  - Why: C19.
- [REQ-17] While a sibling branch has a stage that can still start, the engine shall not complete a workflow because one branch was cancelled.
  - Why: C12.
- [REQ-18] While a workflow is cancelled as a whole, the engine shall complete it as CANCELED when no stage is active.
- [REQ-19] If a synthetic child ends as FAILED_CONTINUE, then the engine shall start the next child of the chain.
  - Why: found while #149 was built. The chain stopped and the parent stayed RUNNING.
- [REQ-20] When recovery finds a stage whose tasks succeeded and whose after-stages did not start, it shall continue with the after-stages.
- [REQ-21] If a `CompleteStage` is repeated while a synthetic child is SUSPENDED, then the engine shall leave the child unchanged.
- [REQ-22] If the parent of a synthetic stage has ended, then the engine shall cancel the synthetic stage instead of starting it.
- [REQ-23] If a milestone can no longer be reached, then the engine shall skip the gated stage.
  - Why: the milestone sits behind a halted stage, so no message would wake the gated stage.
- [REQ-24] When a condition uses `and` or `or`, the evaluator shall stop at the first operand that decides the result.
  - Why: `a is not None and a.x > 1` raised an error for a missing `a`.
- [REQ-25] If a milestone stage cannot start before the stage it gates has ended, then `Workflow.create` shall raise `ValueError`.
- [REQ-26] When a split leaves out its own edge into a discriminator or N-of-M join, the engine shall complete the splitting stage.
  - Why: one transaction wrote the join row from two reads and conflicted with itself on every retry (random workflow 1).
- [REQ-27] When an upstream completes after a multi-merge stage has completed, the engine shall run the multi-merge stage once for that upstream.
  - Why: `docs/guide/flow_control.rst` promises one run for each upstream (random workflow 2).
- [REQ-28] While a completed multi-merge stage has a completed upstream without a firing, the engine shall keep the workflow RUNNING.
  - Why: the completion could overtake the queued start.
- [REQ-29] When a branch completes after the join of its before-stages or after-stages, the engine shall continue the parent stage.
  - Why: the parent stayed RUNNING without a message.
- [REQ-30] When a multi-merge stage fires again, the engine shall run its before-stages and after-stages again.
  - Why: the second firing planned the before-stages a second time and failed on their `ref_id`.
- [REQ-31] When a stage is appended to a stage graph, the graph shall make the stage wait for the stage appended before it.
  - Why: the second `append` raised `ValueError`.
- [REQ-32] While no branch has reached an N-of-M join and an upstream is active, the engine shall keep the join NOT_STARTED.
  - Why: the first form of REQ-09 ended the join as TERMINAL although every branch could still leave it out (random workflow 9113).
- [REQ-33] When a canceled workflow has a multi-merge run outstanding, the engine shall end the workflow as CANCELED.
  - Why: it ended SUCCEEDED without that run (random workflow 30491).
- [REQ-34] When a stage is canceled, the engine shall cancel each child stage that has not completed.
  - Why: a before-stage behind the canceled one stayed NOT_STARTED (random workflow 31111).
- [REQ-35] If a stage waits behind a halted stage and no other stage can run, then the engine shall end the workflow.
  - Why: a join waited for a stage that could never start. The workflow stayed RUNNING without a message (random restart 32528).
- [REQ-36] While another branch can still run, the engine shall keep a workflow with such a join RUNNING.
- [REQ-37] While a branch is SUSPENDED, PAUSED or BUFFERED, the engine shall keep a workflow with a STOPPED stage RUNNING.
  - Why: only a RUNNING branch counted. The workflow ended as SUCCEEDED and its suspended stage stayed open.
- [REQ-38] When a workflow with a STOPPED stage ends and a cancellation cut one of its stages short, the engine shall end it as CANCELED.
  - Why: a canceled workflow with a STOPPED stage ended as SUCCEEDED.
- [REQ-39] If the parent of an added instance is SUSPENDED or PAUSED, then the engine shall start the instance.
  - Why: the start message found the parent not RUNNING and was dropped. A parent that waited for the instance then waited for good.
- [REQ-40] If every upstream of a join is pruned or blocked behind a halted stage, then the engine shall end the idle workflow.
  - Why: a pruned upstream still counted as one that could arrive, so the workflow stayed RUNNING without a message (random workflow 2665).
- [REQ-41] If the first stage in line for a slot cannot start, then the engine shall offer the slot to the next stage in line.
  - Why: a stage it requires has halted or runs again. The next stage waited for its own check, up to 300 s later.
- [REQ-42] If only stages blocked behind a halted stage wait for a slot, then the engine shall end the workflow.
  - Why: such a stage kept the workflow RUNNING for good. Found with an instance whose parent was canceled.
- [REQ-43] If a workflow is canceled or has ended, then the engine shall end a canceled member of an undecided choice as CANCELED.
  - Why: the cancellation counted as the last failure of the group, and the canceled workflow ended as TERMINAL.
- [REQ-44] If a member of a deferred choice failed and no other member can still win, then the engine shall end that member as TERMINAL.
  - Why: the failure was lost when the last member was skipped, canceled or could never start. The workflow ended SUCCEEDED (random workflow 3007).
- [REQ-45] When the last open member of such a choice is skipped, the engine shall record the failure in the transaction of the skip.
  - Why: a join of the choice and another branch ran in between, although nobody had won the choice.
- [REQ-46] When a stage runs again, the engine shall clear the mark of its earlier failure in a deferred choice.
  - Why: a member that won in the next pass of a loop still counted as failed.
- [REQ-47] When a canceled workflow ends, the engine shall end each stage and child stage that has not started as CANCELED.
  - Why: the before-stage of a merge that was armed for its next run stayed NOT_STARTED (random cancellation 441004).
- [REQ-48] Where events go to the database of the workflow store, the engine shall start a stage with a concurrency key when a slot is free.
  - Why: the status event was written before the lock of the slot. SQLite takes that lock only as the first statement of a transaction, so in 0.40.0 the stage never starts and its workflow stays RUNNING.
- [REQ-49] While a stage waits for a slot, the engine shall record no status change of that stage.
- [REQ-50] While a stage waits for a slot, the engine shall ignore each of its queued start messages that was already processed.
  - Why: a worker that stalled past the lock of such a message left it in the queue. The engine counted on it and sent no other, so the stage stayed NOT_STARTED (random redeliveries 652166 and 690690).
- [REQ-51] When 0.40.0 has started a workflow, the engine shall end that workflow as its definition states.
  - Why: production runs 0.40.0, and the upgrade checks started from 0.33.2 with workflows of one stage.
- [REQ-52] While workers of 0.40.0 and of this release share a queue, the engine shall cause no fault that 0.40.0 alone does not cause.
- [REQ-53] If planning a stage failed and its completion was lost, then recovery shall re-issue that completion and no `StartTask`.
  - Why: 0.40.0 leaves a stage RUNNING when it cannot plan it, and its recovery then runs the tasks of that stage (random handovers 511 and 686).

## SYNTHESIS

### Technical Problems

1. Lost update on a row two messages write (REQ-01, REQ-02).
2. A readiness rule that exists in more than one place (REQ-03, REQ-07, REQ-16, REQ-17).
3. A condition that is read once and then never again (REQ-04, REQ-05, REQ-08, REQ-39, REQ-41).
4. A terminal state that no message drives (REQ-09, REQ-11, REQ-12, REQ-13, REQ-14, REQ-15, REQ-35, REQ-40, REQ-42, REQ-47, REQ-53).
5. A result that depends on which statuses are looked at first (REQ-36, REQ-37, REQ-38, REQ-43, REQ-44, REQ-45, REQ-46).
6. A write that precedes the decision it reports (REQ-48, REQ-49).
7. A queued message that no longer has an effect (REQ-50).
8. Two releases that read and write the same rows and messages (REQ-51, REQ-52).

### Solution Domains

1. Optimistic concurrency control: a failed compare-and-swap is retried from a new read. The engine already has `retry_on_concurrency_error`.
2. One pure predicate (`dag/readiness.py`) used by every caller.
3. Observer registered on the observed row, under that row's version check, with the poll as the fallback.
4. Supervision: a child's end always reaches its parent, and a parent's failure always reaches its children.
5. Quiescence detection: the last message that finds nothing left to run asks for the end.
6. Lock, read, decide, write, in that order inside one transaction.
7. Idempotent consumer: the record of processed messages decides which queued message still acts.

### Alternatives

- REQ-01: retry from a new read [CHOSEN: the claim and its message id decide who owns the row]; a row lock on read [REJECTED: a longer hold on a row the upstreams write]; redelivery only [REJECTED: costs a full visibility timeout].
- REQ-04: observer list on the milestone row [CHOSEN: no extra statement for other stages]; polling only [REJECTED: a milestone shorter than the 15 s delay is missed]; search for waiting stages at each start [REJECTED: one more query for each stage].
- REQ-09: end at once at run time [CHOSEN]; refuse the threshold in `Workflow.create` [REJECTED: a multi-instance parent can add upstreams later].
- REQ-14: cancel active children and the before-stages that were asked to start [CHOSEN]; cancel every child [REJECTED: changes the stored status of children that never ran].
- REQ-35: the start message that finds its join blocked checks the workflow [CHOSEN: every branch that completes in front of a join sends one, so the last one sees all others]; `CompleteWorkflow` after each stage [REJECTED: one more message and read for each stage of each workflow]; leave it to the recovery sweep [REJECTED: a deployment may run none].
- REQ-41: a stage that is offered a slot and is not ready leaves the line, and its row change offers the slot again [CHOSEN: the same path as a holder that leaves]; test readiness in the statement that picks the next stage [REJECTED: a second copy of the join rules in SQL].
- REQ-43: decide it where the group is settled [CHOSEN: there the workflow is read under the lock of the group]; send no `CompleteStage` for a canceled task [REJECTED: other stages end through it].
- REQ-44, REQ-45: read the members' statuses under the lock of the group, in the settling and in the skipping transaction [CHOSEN: a jump releases the claims of a skipped member, so a count of claims comes out too low]; decide the choice when the workflow ends [REJECTED as the only place: a join of the choice has run by then. It stays for a member that can never start].
- REQ-48, REQ-49: change the status inside the transaction, after the lock and the claims [CHOSEN: a stage that has to wait writes no event]; let `lock_admission` accept an open transaction [REJECTED: a deferred transaction can fail to get the write lock later]; write held events at the end of the transaction [REJECTED: changes the order of the events of every handler].
- REQ-50: test the record of processed messages in the same statement [CHOSEN: one index lookup, and the answer holds under the lock of the slot]; send a new message at each check [REJECTED: each repeated delivery adds a message that comes back until the slot is free]; leave it to the recovery sweep [REJECTED: a deployment may run none].
- REQ-51, REQ-52: hand random workflows from the published release to the checkout, once or in turns, and compare them with the model [CHOSEN: covers joins, choices, loops, slots and added instances]; a fixed list of workflows [REJECTED: it covers the shapes one thinks of].
- REQ-53: leave the stage to a recovery pass [CHOSEN: recovery already owns stages without a message]; let `CompleteWorkflow` end such a stage [REJECTED: a second rule for damaged rows in the path of each workflow].
- REQ-52: a difference counts for 0.40.0 when that release alone makes the same one in some delivery order [CHOSEN]; read each trace by hand [REJECTED: not repeatable].
- REQ-40: use the dead-edge rule of `dag/readiness.py` [CHOSEN: one rule for both questions]; test `_pruned_from` alone [REJECTED: misses the loser of a choice, which is marked on its own row].
- REQ-39: a parent that has started counts as open in every status up to its end [CHOSEN: one rule, and recovery uses it too]; a new start message when the parent runs again [REJECTED: a suspended parent that waits for the instance never runs again].
- REQ-38: a STOPPED stage does not decide the result, the other stages do [CHOSEN]; STOPPED before CANCELED as in 0.40.0 [REJECTED: reports success for canceled work].

### Falsification of the plan

- A retried start can call `build_tasks` twice. It already could after a crash. The builder contract states it.
- A mixed fleet: a 0.40.0 worker ignores `_milestone_waiters` and starts a gated stage early, as it does today. No row becomes unreadable.
- REQ-04 can wait forever if the milestone depends on the gated stage. `Workflow.create` refuses that shape, and a stored workflow with it starts the stage with a warning as 0.40.0 does.
- REQ-16 must keep the rule that a fired discriminator or N-of-M join is not started again. The readiness function returns NOT_READY for it.
- REQ-35 must not cost a read for each waiting join. The statement that withholds a waiting AND join tests for a halted stage itself, and the handler reads the workflow only when no upstream has started.
- REQ-35: two branches that complete at the same moment each send a start message after their own commit. The later of the two sees both completed.

## VERIFICATION

CI pipeline 10589 at commit `fa78009`, tests on the fixes and on `stabilize==0.40.0` from PyPI.

The gate of pull request 20 at fc9f7bc, pipeline 10603, ran the same tests again: 4,645 passed on Python 3.14 (job 51977) and 4,634 on 3.11 (51979), 201 of 201 red on 0.40.0 (51981), 729 of 729 manual proofs (51992 to 51999).

- [x] REQ-01: `tests/test_stage_start_conflicts.py::test_a_start_stage_survives_a_concurrent_write` 6 passed (4 of 6 failed on 0.40.0); `tests/test_stage_start_conflicts.py::test_a_join_survives_two_upstreams_finishing_together` 12 passed (4 of 12 failed on 0.40.0)
- [x] REQ-02: `tests/test_stage_start_conflicts.py::test_a_second_start_message_leaves_a_live_claim_to_its_owner` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-03: `tests/test_joins_choices_milestones.py::test_multi_merge_fires_once_per_live_branch` 8 passed (6 of 8 failed on 0.40.0)
- [x] REQ-04: `tests/test_joins_choices_milestones.py::test_a_gated_stage_runs_only_while_the_milestone_is_in_its_status` 4 passed (4 of 4 failed on 0.40.0)
- [x] REQ-05: `tests/test_joins_choices_milestones.py::test_a_gated_stage_starts_as_soon_as_the_milestone_is_reached` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-06: `tests/test_joins_choices_milestones.py::test_a_milestone_status_name_is_checked_when_the_workflow_is_built` 3 passed (2 of 3 failed on 0.40.0)
- [x] REQ-07: `tests/test_joins_choices_milestones.py::test_a_disabled_member_does_not_decide_a_deferred_choice` 2 passed (also passes on 0.40.0); `tests/test_joins_choices_milestones.py::test_a_disabled_member_that_settled_earlier_does_not_decide_the_choice` 2 passed (2 of 2 failed on 0.40.0); `tests/test_joins_choices_milestones.py::test_a_member_that_started_still_decides_the_choice` 4 passed (also passes on 0.40.0)
- [x] REQ-08: `tests/test_jumps_through_joins.py::test_a_jump_target_that_waits_for_a_slot_still_bypasses_its_upstreams` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-09: `tests/test_joins_choices_milestones.py::test_an_unreachable_n_of_m_threshold_ends_promptly` 4 passed (2 of 4 failed on 0.40.0)
- [x] REQ-10: `tests/test_joins_choices_milestones.py::test_stage_enabled_reads_an_upstream_output` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-11: `tests/test_composite_stage_ends.py::test_a_planning_failure_ends_the_stage` 12 passed (4 of 12 failed on 0.40.0)
- [x] REQ-12: `tests/test_composite_stage_ends.py::test_a_child_whose_completion_raises_ends_its_parent` 8 passed (4 of 8 failed on 0.40.0)
- [x] REQ-13: `tests/test_composite_stage_ends.py::test_a_suspended_after_stage_keeps_its_parent_open` 4 passed (2 of 4 failed on 0.40.0)
- [x] REQ-14: `tests/test_composite_stage_ends.py::test_no_child_is_left_live_when_its_parent_halts` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-15: `tests/test_composite_stage_ends.py::test_recovery_does_not_run_tasks_after_a_failed_before_stage` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-16: `tests/test_joins_choices_milestones.py::test_recovery_uses_the_join_rule` 8 passed (6 of 8 failed on 0.40.0)
- [x] REQ-17: `tests/test_joins_choices_milestones.py::test_a_cancelled_branch_does_not_stop_a_sibling_between_stages` 4 passed (2 of 4 failed on 0.40.0)
- [x] REQ-18: `tests/test_monitor_command.py::test_a_waiting_workflow_is_cancelled_from_the_monitor` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-19: `tests/test_composite_stage_ends.py::test_a_soft_failed_child_does_not_strand_the_child_behind_it` 8 passed (4 of 8 failed on 0.40.0)
- [x] REQ-20: `tests/test_composite_stage_ends.py::test_recovery_leaves_an_after_stage_to_its_parent` 4 passed (2 of 4 failed on 0.40.0)
- [x] REQ-21: `tests/test_composite_stage_ends.py::test_a_repeated_completion_leaves_a_parent_with_a_suspended_child_open` 4 passed (2 of 4 failed on 0.40.0)
- [x] REQ-22: `tests/test_composite_stage_ends.py::test_a_before_stage_does_not_run_after_its_parent_ended` 4 passed (also passes on 0.40.0)
- [x] REQ-23: `tests/test_joins_choices_milestones.py::test_a_gated_stage_is_skipped_when_its_milestone_cannot_start_any_more` 4 passed (2 of 4 failed on 0.40.0); `tests/test_joins_choices_milestones.py::test_a_gated_stage_follows_a_milestone_that_joins_a_halted_branch` 10 passed (10 of 10 failed on 0.40.0)
- [x] REQ-24: `tests/test_joins_choices_milestones.py::test_a_split_condition_can_guard_a_missing_value` 8 passed (4 of 8 failed on 0.40.0)
- [x] REQ-25: `tests/test_joins_choices_milestones.py::test_a_milestone_that_waits_for_its_own_gate_is_refused` 2 passed (1 of 2 failed on 0.40.0)
- [x] REQ-26: `tests/test_late_upstreams.py::test_a_split_may_leave_out_its_own_edge_into_a_join` 4 passed (4 of 4 failed on 0.40.0)
- [x] REQ-27: `tests/test_late_upstreams.py::test_a_multi_merge_runs_for_an_upstream_that_completes_after_it` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-28: `tests/test_late_upstreams.py::test_a_workflow_does_not_complete_before_an_outstanding_firing` 4 passed (4 of 4 failed on 0.40.0)
- [x] REQ-29: `tests/test_late_upstreams.py::test_a_parent_goes_on_when_a_branch_ends_after_the_join_of_its_children` 12 passed (12 of 12 failed on 0.40.0); `tests/test_late_upstreams.py::test_a_parent_waits_for_the_outstanding_firing_of_a_child` 4 passed (4 of 4 failed on 0.40.0)
- [x] REQ-30: `tests/test_stage_reentry.py::test_each_firing_of_a_multi_merge_runs_its_before_and_after_stages` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-31: `tests/test_late_upstreams.py::test_stages_appended_to_a_graph_follow_one_another` 1 passed (1 of 1 failed on 0.40.0)
- [x] REQ-32: `tests/test_joins_choices_milestones.py::test_a_threshold_join_is_decided_when_a_branch_reaches_it` 4 passed (4 of 4 failed on 0.40.0)
- [x] REQ-33: `tests/test_late_upstreams.py::test_a_workflow_does_not_complete_before_an_outstanding_firing` 4 passed (4 of 4 failed on 0.40.0)
- [x] REQ-34: `tests/test_composite_stage_ends.py::test_a_canceled_parent_leaves_no_child_behind` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-35: `tests/test_stopped_branches.py::test_a_join_that_waits_behind_a_halted_branch_does_not_keep_the_workflow_open` 36 passed (36 of 36 failed on 0.40.0)
- [x] REQ-36: `tests/test_stopped_branches.py::test_a_join_behind_a_failed_branch_does_not_end_the_workflow_while_another_branch_runs` 2 passed (also passes on 0.40.0)
- [x] REQ-37: `tests/test_stopped_branches.py::test_a_workflow_with_a_stopped_stage_ends_once_no_other_stage_is_open` 16 passed (6 of 16 failed on 0.40.0); `tests/test_stopped_branches.py::test_a_stopped_branch_does_not_end_a_workflow_that_waits_for_a_signal` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-38: `tests/test_stopped_branches.py::test_the_other_branches_decide_how_a_workflow_with_a_stopped_stage_ends` 12 passed (4 of 12 failed on 0.40.0); `tests/test_stopped_branches.py::test_a_canceled_workflow_with_a_stopped_stage_and_an_outstanding_firing_ends_canceled` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-39: `tests/test_instances_of_waiting_parents.py::test_an_added_instance_runs_while_its_parent_waits_for_it` 6 passed (4 of 6 failed on 0.40.0)
- [x] REQ-40: `tests/test_stopped_branches.py::test_a_join_of_a_blocked_branch_and_the_loser_of_a_choice_does_not_keep_the_workflow_open` 8 passed (8 of 8 failed on 0.40.0)
- [x] REQ-41: `tests/test_slot_and_mutex_release.py::test_a_free_slot_goes_to_the_next_stage_when_the_first_in_line_cannot_start` 4 passed (4 of 4 failed on 0.40.0)
- [x] REQ-42: `tests/test_slot_and_mutex_release.py::test_recovery_ends_a_workflow_whose_waiting_instance_can_never_start` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-43: `tests/test_failed_choices.py::test_a_canceled_workflow_with_an_undecided_choice_ends_canceled` 2 passed (2 of 2 failed on 0.40.0); `tests/test_failed_choices.py::test_the_end_of_a_failed_workflow_is_no_failure_of_an_undecided_choice` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-44: `tests/test_lost_choices.py::test_a_skip_that_comes_after_the_failures_fails_the_choice` 4 passed (4 of 4 failed on 0.40.0); `tests/test_lost_choices.py::test_a_member_that_waits_behind_a_stopped_branch_does_not_save_the_choice` 2 passed (2 of 2 failed on 0.40.0); `tests/test_lost_choices.py::test_a_member_that_is_canceled_after_the_failures_fails_the_choice` 2 passed (2 of 2 failed on 0.40.0); `tests/test_lost_choices.py::test_a_member_that_fails_after_a_jump_passed_the_other_fails_the_choice` 2 passed (2 of 2 failed on 0.40.0); `tests/test_lost_choices.py::test_a_skipped_member_leaves_the_choice_to_a_member_that_can_still_win` 2 passed (also passes on 0.40.0)
- [x] REQ-45: `tests/test_lost_choices.py::test_a_skip_waits_for_a_member_that_is_settling` 2 passed (2 of 2 failed on 0.40.0); `tests/test_lost_choices.py::test_a_skip_that_comes_after_the_failures_fails_the_choice` 4 passed (4 of 4 failed on 0.40.0)
- [x] REQ-46: `tests/test_lost_choices.py::test_a_member_that_wins_in_the_next_pass_no_longer_counts_as_failed` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-47: `tests/test_lost_choices.py::test_a_canceled_workflow_leaves_no_child_of_an_armed_merge_unstarted` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-48: `tests/test_slot_and_mutex_release.py::test_a_stage_that_waited_for_a_slot_is_recorded_as_started_once` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-49: `tests/test_slot_and_mutex_release.py::test_a_stage_that_waited_for_a_slot_is_recorded_as_started_once` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-50: `tests/test_slot_and_mutex_release.py::test_a_start_message_delivered_twice_does_not_strand_a_stage_that_waits_for_a_slot` 2 passed (2 of 2 failed on 0.40.0); `tests/test_slot_and_mutex_release.py::test_a_processed_start_message_is_not_counted_as_one_that_is_still_to_come` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-51: pipeline 10592: `upgrade_random_flows.py` handed 2,204 random workflows from 0.40.0 to the checkout. 1 differed from the model, and 0.40.0 makes the same difference alone (job 51912). `upgrade_inflight.py` from 0.40.0 finished 6 of 6 (job 51911)
- [x] REQ-52: pipeline 10592: 1,070 random workflows went from one release to the other six times. 3 differed, and 0.40.0 makes each difference alone (job 51913). `probe_mixed_fleet.py` ran 200 of 200 one-stage workflows on SQLite and on PostgreSQL, 0 effects repeated, 0 missing (job 51911)
- [x] REQ-53: pipeline 10592: `tests/test_composite_stage_ends.py::test_recovery_ends_a_stage_whose_planning_failed` passed on SQLite and PostgreSQL (job 51916), failed on 0.40.0 with `recovery ran the tasks of a stage without a plan` (51914) and on its mutant (51915). `upgrade_inflight.py` step D passed for a stage that 0.33.2 and 0.40.0 had left (51911)
