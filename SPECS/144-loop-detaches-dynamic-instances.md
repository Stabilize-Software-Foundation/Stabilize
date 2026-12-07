# 144: a backward jump re-runs dynamic multi-instance stages of earlier passes

Ticket #144. Reported by FaultLine on 2026-12-06 against 0.38.0. Released in 0.39.0 with #142; closed 2026-12-07. FaultLine's own rerun was asked for in AgentBus thread 01M974ZY2FGMW6DFPNWCCMCX90 and had not been reported at closing.

## Report

A loop over a stage that adds instances at run time (`add_multi_instance`) resets the instances of the earlier passes, because each requires only its parent. When the parent completes again they start again beside the instances the new pass added. With N instances per pass, pass k runs N*k stages.

## EARS spec

- E1. When a jump resets a dynamic multi-instance stage P (as its target or among the stages it resets), the JumpToStageHandler shall not reset an instance that was added to P at run time (`_mi_dynamic` true, `_mi_parent_ref_id` = P). After k passes of a loop in which P adds N instances per pass, the N*k instances shall have executed N*k times in total (0.38.0: N*k*(k+1)/2).
- E2. In the transaction of that jump, the handler shall detach each such instance: empty its requisites, remove it from the requisites of `P_mi_join` and of every other stage the jump resets, and write `_mi_detached` = true to its context.
- E3. A detached instance that was complete shall keep its status, outputs, times and tasks.
- E4. A detached instance that was not complete (NOT_STARTED, RUNNING, PAUSED, SUSPENDED) shall be stored SKIPPED with its tasks SKIPPED, its queued messages purged, its claims released and its slot-waiting mark removed. A result its task returns afterwards shall not change it. Its synthetic stages that are not complete shall be stored SKIPPED.
- E5. The join shall then require P, the initial instances and the instances of the current pass. A stage after the join shall receive the outputs of the current pass's instances and none of an earlier pass.
- E6. `_mi_instance_count` shall keep counting across passes; a ref_id is not used twice in one workflow.
- E7. Where the source of the jump is an instance added at run time to a stage the jump resets, the handler shall store the source SUCCEEDED and detached, and shall count the jump on P under `_mi_instance_jumps`. With `_max_jumps` = M, the (M+1)th such jump shall end its source TERMINAL with `jump_error` and start nothing.
- E8. Instances built with the workflow (`create_fixed`, `create_dynamic(initial_count=n)`) shall be reset and run once per pass, as in 0.38.0.
- E9. Where `max_concurrency` is set, a detached instance shall hold no slot, and the instances of the next pass shall start up to the limit.
- E10. A jump in a workflow that holds no instance added at run time shall apply the mutations 0.38.0 applies.
- E11. An instance a consumer has already detached by hand (no requisites, absent from the join) shall be left as it is, without `_mi_detached`.

## Synthesis

TECHNICAL PROBLEMS
1. Reset scope in a graph that grew at run time: which stages belong to the built graph and which to one pass.
2. Ending work in flight that belongs to a superseded pass.
3. Bounding a loop whose jump source is a new stage on every pass.

SOLUTION DOMAINS
- Workflow patterns WCP-15 with WCP-10/21: each activation of a multi-instance task owns its instance set.
- This codebase: the fan-in-aware reset scope (handlers/jump_to_stage/traversal.py), SKIPPED for stages a forward jump bypasses (reset.py), whole-row store_stage (0.37.0), one transaction per jump (_apply_jump).

ALTERNATIVES
- Earlier-pass instances: keep the row and detach it [CHOSEN: the record of executed work stays; the join and ancestor outputs see the current pass only] vs reset and re-run (0.38.0) [REJECTED: the defect, N*k*(k+1)/2 executions] vs remove the rows as RestartStage does for on-failure children [REJECTED: deletes the record of work that ran; a task in flight has no row to settle against] vs reset the counter and refill instance_1..N [REJECTED: a pass that adds fewer leaves stale instances; ref_ids collide with instances a consumer detached by hand].
- Graph membership: remove the edges [CHOSEN: reset scope, downstream start, join readiness and ancestor-output merge exclude the instance with no special case] vs a mark every traversal honours [REJECTED: one missed call site is the same defect].
- Instance not complete at the jump: SKIPPED [CHOSEN: a continuable status, as for stages a forward jump bypasses; the workflow's final status is not changed by it] vs CANCELED [REJECTED: ends the workflow CANCELED] vs left running [REJECTED: the workflow waits for work nothing reads, and it holds a slot].
- Jump count for an instance source: on the parent [CHOSEN] vs on the instance [REJECTED: a new instance each pass never reaches the limit].
