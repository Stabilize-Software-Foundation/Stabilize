# #153: Cost per stage grows with the size of the workflow

- Ticket: issuedb #153
- Status: closed 2026-12-24

## EARS SPEC

- [REQ-01] When a stage starts, the store shall read the outputs of its ancestors only.
  - Why: C61. 0.40.0 read the outputs of every stage of the workflow.
- [REQ-02] When a leaf stage completes while another top-level stage is active, the engine shall decide that from the stage statuses alone.
  - Why: pipeline 10492: `CompleteWorkflow` loaded all 241 stages 240 times, about 15 s of 21.6 s.
- [REQ-03] While an AND-join waits for upstreams, the engine shall decide that from the upstream statuses alone.
  - Why: pipeline 10492: a join over 240 stages decoded 63,859 stage rows.
- [REQ-04] When the engine evaluates a `StartStage`, it shall read the upstream stages once.
- [REQ-05] When the SQLite store loads a workflow, it shall read all tasks with one statement.
- [REQ-06] The changes shall add no PostgreSQL round trip to a message.
  - Why: #117 limits round trips per message.
- [REQ-07] When the engine checks a mutex or a deferred choice at a start, it shall read only the stages that share the key.
  - Why: a milestone check follows the graph from the milestone and still reads the workflow.
- [REQ-08] If a store does not implement the decision reads, then the engine shall load the rows and decide as 0.40.0 does.
- [REQ-09] When the engine joins two output lists of n items, it shall make at most 6n comparisons.
  - Why: measured with plain calls: two lists of 4,000 maps took 0.12 s at each stage start, and the time grew with the square of the length. The new merge takes 0.016 s.
- [REQ-10] When the engine checks whether two ancestors are ordered, it shall visit only stages between them in topological order.
  - Why: measured with plain calls: 480 ancestors in 20 layers took 0.43 s at each stage start, and take 0.008 s now.
- [REQ-11] When a `StartStage` finds its stage planned or complete, the store shall not read the upstream stages.
  - Why: pipeline 10514: when all upstreams of a join end before its messages are read, the first message starts it, and each of the other n-1 messages still read n rows.

## SYNTHESIS

### Technical Problems

1. Work that is quadratic in the number of stages.
2. A decision on a few columns that loads whole rows.

### Solution Domains

1. Recursive query over the requisite graph (PostgreSQL and SQLite `WITH RECURSIVE`).
2. Predicate push-down: the statements that load the rows return none while the statuses decide against it.
3. An optional store method with a default, so a third-party store keeps working.

### Alternatives

- REQ-01: a recursive statement [CHOSEN: one round trip]; read the graph first and the outputs second [REJECTED: one more round trip].
- REQ-02 and REQ-03: the predicate inside the loading statements [CHOSEN: one round trip, no state in the handler]; a status read after a first full look, remembered per handler [REJECTED: a cache to keep correct, and small workflows still pay the full load]; counters on the join row [REJECTED: every upstream would write one row].

### Falsification of the plan

- A status read can show an upstream as active that completes a moment later. That upstream pushes its own `StartStage` in the transaction that completes it, so the later message decides. This is the argument 0.40.0 already rests on.
- A dead edge, a jump marker or a dynamic instance changes the answer. A stage whose context holds one of these markers is always loaded and evaluated in full.
- Each statement of a pipeline sees what is committed when it starts. If a stage turns active between two of them, the later ones return no rows. The store then loads the workflow again, and `StartStage` reads the upstreams again.

## VERIFICATION

CI pipeline 10589 at commit `fa78009`, tests on the fixes and on `stabilize==0.40.0` from PyPI.

The gate of pull request 20 at fc9f7bc, pipeline 10603, ran the same tests again: 4,645 passed on Python 3.14 (job 51977) and 4,634 on 3.11 (51979), 201 of 201 red on 0.40.0 (51981), 729 of 729 manual proofs (51992 to 51999).

- [x] REQ-01: `tests/test_decision_reads.py::test_outputs_come_from_every_ancestor_and_no_other_stage` 12 passed; `tests/test_cost_by_workflow_size.py::test_reading_ancestor_outputs_does_not_grow_with_siblings` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-02: `tests/test_decision_reads.py::test_a_workflow_is_withheld_only_while_completion_has_nothing_to_do` 12 passed; `tests/test_cost_by_workflow_size.py::test_stage_rows_read_per_stage_do_not_grow_with_the_workflow` 4 passed (4 of 4 failed on 0.40.0)
- [x] REQ-03: `tests/test_decision_reads.py::test_a_stage_is_withheld_only_while_its_join_waits` 30 passed
- [x] REQ-04: `tests/test_cost_by_workflow_size.py::test_a_join_reads_its_upstream_stages_once` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-05: `tests/test_cost_by_workflow_size.py::test_a_workflow_is_loaded_from_sqlite_with_three_statements` 2 passed (1 of 2 failed on 0.40.0)
- [x] REQ-06: `tests/test_query_budget.py::test_one_stage_stays_within_budget` 1 passed; `tests/test_query_budget.py::test_each_extra_stage_stays_within_budget` 1 passed
- [x] REQ-07: `tests/test_decision_reads.py::test_stages_sharing_a_key_are_read_by_status` 4 passed; `tests/test_decision_reads.py::test_stages_do_not_share_an_arbitrary_column` 2 passed
- [x] REQ-08: `tests/test_decision_reads.py::test_a_store_without_the_decision_reads_runs_a_workflow_the_same_way` 2 passed
- [x] REQ-09: `tests/test_cost_by_workflow_size.py::test_joining_two_long_lists_compares_each_item_a_few_times` 1 passed (1 of 1 failed on 0.40.0)
- [x] REQ-10: `tests/test_cost_by_workflow_size.py::test_checking_whether_two_ancestors_are_ordered_does_not_visit_the_stages_behind_them` 1 passed (1 of 1 failed on 0.40.0)
- [x] REQ-11: `tests/test_decision_reads.py::test_a_stage_that_is_planned_comes_without_its_upstreams` 12 passed
