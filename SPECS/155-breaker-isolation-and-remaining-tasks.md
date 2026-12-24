# #155: Circuit breakers per workflow, model calls, script processes and UTC times

- Ticket: issuedb #155
- Status: closed 2026-12-24

## EARS SPEC

- [REQ-01] If the tasks of one workflow open a circuit breaker, then the engine shall keep the breakers of every other workflow closed.
  - Why: C75. `resilient_circuit` ignores `namespace` when it receives a storage object. Ten failed `shell` tasks of one workflow stopped `shell` in all workflows of the process, and with `MG_DATABASE_URL` in all workers and tenants.
- [REQ-02] When a breaker is created again for the same workflow and task type, the engine shall restore its stored state.
- [REQ-03] When a workflow completes, the engine shall delete the stored breaker state of that workflow.
  - Why: C41. The key now holds the workflow id, so the rows would grow with every failed workflow.
- [REQ-04] While a breaker has seen no failure, the engine shall write no breaker state to the shared storage.
  - Why: the library opens a new connection for each write.
- [REQ-05] When a task starts on a new breaker, the engine shall read the shared breaker state once.
  - Why: 0.40.0 read it twice in a row, each time on a new connection.
- [REQ-06] If the storage refuses the deletion, then the engine shall log a warning and leave the workflow completed.
- [REQ-07] If a model endpoint answers 408, 429 or 5xx, or the connection fails, then `LLMTask` shall raise a `TransientError`.
  - Why: C37. One 429 ended the workflow.
- [REQ-08] If such an answer arrives before the first tool call, then `AgentLoopTask` shall raise a `TransientError`.
- [REQ-09] If such an answer arrives after a tool call, then `AgentLoopTask` shall end as TERMINAL.
  - Why: another run would call the tools a second time.
- [REQ-10] When the answer carries a `Retry-After` header in seconds, the engine shall wait that long before the next run.
- [REQ-11] When a tool parameter has a generic or optional type, `ToolSpec` shall give the model the JSON type of that annotation.
  - Why: `list[str]` and `int | None` were announced as strings.
- [REQ-12] If a `PythonTask` exceeds its timeout, then the task shall kill the process group of the script.
  - Why: the processes that the script had started kept running.
- [REQ-13] When a script begins with a `from __future__` import, `PythonTask` shall run the script.
  - Why: the wrapper puts its own lines first, and Python refused the import.
- [REQ-14] The SQLite statements shall take the time from `datetime('now')`.
  - Why: C71. `datetime('now', 'utc')` treats the time as local, and SQLite documents the result as undefined.
- [REQ-15] The subscription API shall describe `webhook_url` as a value that the engine stores and does not call.
  - Why: C49.
- [REQ-16] The flow control guide shall show how a loop works through a list variable.
  - Why: C31b. The merge of outputs joins lists, so `pending = pending[1:]` never ends a loop.
- [REQ-17] If a model endpoint refuses a request with another 4xx status, then `LLMClient` shall raise a permanent error.

## SYNTHESIS

### Technical Problems

1. Isolation by key in a storage that several owners share (REQ-01, REQ-02).
2. Lifetime and cost of per-owner rows in a remote store (REQ-03 to REQ-06).
3. Classification of a remote failure as transient or permanent, given side effects already done (REQ-07 to REQ-10).
4. Mapping of Python annotations to JSON Schema types (REQ-11).
5. Ownership of a process tree (REQ-12), order of statements in generated code (REQ-13), time base in SQL (REQ-14).

### Solution Domains

1. Adapter around `CircuitBreakerStorage` that puts the workflow id into the key. Concept: namespacing decorator.
2. Write on the first failure, delete at the end of the owner. Concept: lazy persistence with an owner-bound lifetime.
3. The `TransientError` contract of the engine with `retry_after`, as `HTTPTask` and `HighwayTask` use it.
4. `typing.get_origin` and `typing.get_args`.
5. POSIX sessions and `os.killpg`, as `ShellTask` uses them. Hoisting of `__future__` imports with `ast`.

### Alternatives

- Breaker key:
  - [CHOSEN: one adapter per workflow over the shared storage] one storage check per process, no private attribute of the library (REQ-01).
  - [REJECTED: one `PostgresStorage` per workflow with its `namespace`] each construction opens a connection to verify the table (REQ-05).
  - [REJECTED: breakers shared by task type] the guide promises one breaker for each workflow and task type.
- Row lifetime:
  - [CHOSEN: delete by the handler that completes the workflow] the keys are the task types of its stages (REQ-03).
  - [REJECTED: a sweep by age] needs SQL on a table that belongs to the library.
- Agent loop after a tool call:
  - [CHOSEN: TERMINAL as before] (REQ-09).
  - [REJECTED: store the conversation and continue it] a new feature with its own size and secrecy questions.

## VERIFICATION

CI pipeline 10589 at commit `fa78009`, tests on the fixes and on `stabilize==0.40.0` from PyPI.

The gate of pull request 20 at fc9f7bc, pipeline 10603, ran the same tests again: 4,645 passed on Python 3.14 (job 51977) and 4,634 on 3.11 (51979), 201 of 201 red on 0.40.0 (51981), 729 of 729 manual proofs (51992 to 51999).

- [x] REQ-01: `tests/test_breaker_isolation.py::test_the_failures_of_one_workflow_leave_the_next_one_running` 2 passed (2 of 2 failed on 0.40.0); `tests/test_breaker_isolation.py::test_a_breaker_still_refuses_the_workflow_that_opened_it` 2 passed (also passes on 0.40.0); `tests/test_breaker_isolation.py::test_breakers_in_postgres_are_kept_per_workflow` 1 passed (1 of 1 failed on 0.40.0)
- [x] REQ-02: `tests/test_breaker_isolation.py::test_a_breaker_created_again_restores_what_was_stored` 1 passed (also passes on 0.40.0)
- [x] REQ-03: `tests/test_breaker_isolation.py::test_a_completed_workflow_leaves_no_breaker_behind` 4 passed (4 of 4 failed on 0.40.0); `tests/test_breaker_isolation.py::test_a_call_that_ends_after_its_workflow_stores_nothing` 1 passed (1 of 1 failed on 0.40.0)
- [x] REQ-04: `tests/test_breaker_isolation.py::test_a_breaker_without_a_failure_costs_one_read` 1 passed (1 of 1 failed on 0.40.0)
- [x] REQ-05: `tests/test_breaker_isolation.py::test_a_breaker_without_a_failure_costs_one_read` 1 passed (1 of 1 failed on 0.40.0)
- [x] REQ-06: `tests/test_breaker_isolation.py::test_a_storage_that_refuses_the_deletion_does_not_hold_up_the_workflow` 2 passed (also passes on 0.40.0)
- [x] REQ-07: `tests/test_model_calls.py::test_an_endpoint_that_is_unavailable_is_asked_again` 10 passed (10 of 10 failed on 0.40.0)
- [x] REQ-08: `tests/test_model_calls.py::test_an_endpoint_that_is_unavailable_is_asked_again` 10 passed (10 of 10 failed on 0.40.0)
- [x] REQ-09: `tests/test_model_calls.py::test_an_agent_that_has_called_a_tool_is_not_run_again` 1 passed (also passes on 0.40.0)
- [x] REQ-10: `tests/test_model_calls.py::test_a_rate_limited_call_is_made_again_after_the_named_time` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-11: `tests/test_model_calls.py::test_a_tool_announces_the_json_type_of_its_parameter` 10 passed (7 of 10 failed on 0.40.0)
- [x] REQ-12: `tests/test_script_processes.py::test_a_timeout_also_kills_what_the_script_started` 1 passed (1 of 1 failed on 0.40.0)
- [x] REQ-13: `tests/test_script_processes.py::test_a_script_may_begin_with_a_future_import` 3 passed (3 of 3 failed on 0.40.0); `tests/test_script_processes.py::test_a_future_import_in_the_wrong_place_is_reported_by_python` 1 passed (also passes on 0.40.0)
- [x] REQ-14: `tests/test_script_processes.py::test_no_sqlite_statement_treats_the_current_time_as_local` 1 passed (1 of 1 failed on 0.40.0)
- [x] REQ-15: read in the docstring of SubscriptionManager.create_subscription
- [x] REQ-16: `tests/test_script_processes.py::test_a_loop_works_through_a_list_by_position` 2 passed (also passes on 0.40.0)
- [x] REQ-17: `tests/test_model_calls.py::test_a_client_used_by_another_task_reports_a_refused_request_as_permanent` 1 passed (1 of 1 failed on 0.40.0); `tests/test_model_calls.py::test_a_refused_request_ends_the_task` 8 passed (also passes on 0.40.0)
