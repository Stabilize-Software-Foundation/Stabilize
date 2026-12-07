# 145: a join that fired before its last upstream completed

Ticket #145. Found 2026-12-06 by block H of `probe_stage_concurrency.py` (pipeline 8718, job 43406) while testing #142. The fault is in 0.38.0 and does not need a concurrency limit. Released in 0.39.0; closed 2026-12-07.

## Observed

`_evaluate_n_of_m` and `_evaluate_discriminator` (dag/readiness.py) answer NOT_READY with no active upstream once `_join_fired` is set. `StartStageHandler.handle` re-queues such a message every `handler_retry_delay_seconds` up to `max_stage_wait_retries`, then stores the stage TERMINAL. It does this without looking at the stage's own status, so a join that is RUNNING or complete is treated like one waiting for stuck upstreams. The workflow is not evaluated when the late upstream completes.

## EARS spec

- E1. When a StartStage is delivered for a stage that is not NOT_STARTED, the StartStageHandler shall not evaluate its upstream readiness, shall not re-queue the message and shall not change the stage's status.
- E2. When the last upstream of an N-of-M or discriminator join completes after the join has completed, and no other stage is running, the workflow shall complete in the handling of that upstream's CompleteStage and the StartStage it pushes: 2 messages, with no wait for `STABILIZE_HANDLER_RETRY_DELAY_S` (0.38.0: the workflow stays RUNNING).
- E3. While a fired join is RUNNING, when one of its upstreams completes, the join shall keep running; its task shall execute once, and the join shall end with the status its task gives it (0.38.0: after `max_stage_wait_retries` re-queues, 240 at 15 s, the handler stores it TERMINAL).
- E4. One StartStage shall be delivered for the join per upstream completion; none shall be re-queued after the join has fired (0.38.0: up to 240 per late upstream).
- E5. An AND join whose upstreams all complete before it starts shall behave as in 0.38.0 (control).
- E6. A multi-merge join shall fire once per upstream completion as in 0.38.0 (tests/test_multi_merge.py stays green).

## Synthesis

TECHNICAL PROBLEMS
1. A message addressed to a stage must be judged first against the stage's own state, then against its upstreams.
2. Completion detection: the workflow is evaluated when its last stage completes, whichever stage that is.

SOLUTION DOMAINS
- Workflow patterns WCP-9 (discriminator) and WCP-30 (partial join): completions after the join has fired are consumed and have no effect on the join.
- This codebase: the "already processed" branch of `_start_if_ready` (handlers/start_stage/starting.py), which since 0.37.0 evaluates the workflow when a StartStage reaches a completed top-level stage.

ALTERNATIVES
- Where the fired join's late StartStage is consumed: before readiness, by the stage's own status [CHOSEN: one rule for every join type and for RUNNING and completed stages; reuses the 0.37.0 branch] vs a READY result from the readiness function for a fired join [REJECTED: READY means "start it"; the claim would have to refuse it again] vs CompleteStage of the late upstream pushing CompleteWorkflow itself [REJECTED: leaves the 240 re-queues and the TERMINAL write in place].
- The retry budget for a stage whose upstreams are neither complete nor active: unchanged [CHOSEN: it guards a NOT_STARTED stage with stuck upstreams, which is its purpose] vs removed [REJECTED: outside this fault].
