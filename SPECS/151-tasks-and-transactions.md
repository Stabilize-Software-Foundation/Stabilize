# #151: Built-in tasks, task errors and transaction retries

- Ticket: issuedb #151
- Status: closed 2026-12-24

## EARS SPEC

- [REQ-01] When the next task of a stage starts, the engine shall remove the consumed signal name and data from the stage context.
  - Why: C18. One approval passed two approval tasks of one stage.
- [REQ-02] When a sub-workflow succeeds, `SubWorkflowTask` shall return the outputs of the child's stages as `sub_workflow_outputs`.
  - Why: C26. 0.40.0 returned an empty map.
- [REQ-03] If the child context holds an explicit `outputs` map, then `SubWorkflowTask` shall add its keys to `sub_workflow_outputs`.
- [REQ-04] When a sub-workflow starts, `SubWorkflowTask` shall count the nesting depth of workflows and not the runs of the stage.
  - Why: C27. A loop failed after ten passes and nesting had no limit.
- [REQ-05] If every branch value of a `max` or `min` reducer is null, then the reducer shall return null.
  - Why: C30.
- [REQ-06] When `ShellTask` replaces a placeholder, it shall insert the value as literal text at any quoting level of the command.
  - Why: C33. A value inside single quotes ran as a command.
- [REQ-07] When `ShellTask` has replaced a placeholder, it shall not search the inserted text for placeholders.
- [REQ-08] If a child process prints bytes that are not UTF-8, then the built-in tasks shall replace them and keep the result.
  - Why: C34.
- [REQ-09] When `PythonTask` truncates stdout, it shall still return the script's `RESULT`.
  - Why: C35.
- [REQ-10] When a jump or a loop runs a `HighwayTask` again, the task shall submit a new Highway run.
  - Why: C36.
- [REQ-11] If a delivery repeats a `HighwayTask` in the same generation, then the task shall send the same idempotency key.
- [REQ-12] If an isolated worker process ends without a result, then `ProcessIsolatedTaskExecutor` shall report it within 2 seconds.
  - Why: C38. It waited for the whole task timeout. Assumption: 2 seconds covers the join of a dead process.
- [REQ-13] If an exception message holds a NUL or a lone surrogate, then the engine shall store it in an escaped form.
  - Why: C56. The failure could not be stored, so the task ran again.
- [REQ-14] If an exception carries an `error_code` that is not an `ErrorCode`, then the engine shall classify the exception by its type.
  - Why: C58.
- [REQ-15] If a stage row changed since it was read, then `TransactionHelper` shall raise `ConcurrencyError` without a retry in place.
  - Why: C60. The same stale object was written again for 3 to 31 seconds.
- [REQ-16] If a task result cannot be stored because the row keeps changing, then the engine shall keep the result for redelivery.
- [REQ-17] The critical policy of `TransactionHelper` shall use the `STABILIZE_ERROR_*` settings.
  - Why: C64. Nothing read them.
- [REQ-18] When a caller registers a task under a built-in alias, `TaskRegistry` shall return the caller's task.
  - Why: C67.
- [REQ-19] If a child process prints NUL bytes, then the built-in tasks shall store the output in an escaped form.
- [REQ-20] If an HTTP response names an unknown charset, then `HTTPTask` shall decode the body as UTF-8.
- [REQ-21] When `HTTPTask` reads the charset, it shall accept any letter case of the header name and the parameter.
- [REQ-22] When a stage inherits a Highway run id from an ancestor, `HighwayTask` shall submit a run of its own.
  - Why: the second of two Highway stages in a row returned the result of the first.
- [REQ-23] If Highway answers 408, 429 or 5xx, or the connection drops, then `HighwayTask` shall ask again at the next poll.
- [REQ-24] When `HighwayTask` runs in an isolated process, it shall submit and poll its run.
  - Why: it always failed there, because the stage has no workflow in the worker process.
- [REQ-25] If a placeholder stands where no quoting protects the command, then `ShellTask` shall refuse a value that holds shell syntax.
  - Why: a here-document terminator, a `case` pattern inside `$(...)` and `${X:-{key}}` have no literal form.
- [REQ-26] When a command holds `${key}` or `\{key}`, `ShellTask` shall leave the first to the shell and insert the text `{key}` for the second.
- [REQ-27] When the engine reads `_recursion_depth`, it shall take it from the workflow context only.
- [REQ-28] If `str()` of an exception raises an error, then the engine shall still store the failure and end the task.
- [REQ-29] If `retry_after` is infinite, not a number or negative, then the engine shall use its own backoff.
- [REQ-30] The engine shall limit `retry_after` to one year.
  - Why: assumption: no caller asks for a longer wait. A larger number overflowed the delivery time.
- [REQ-31] If a `context_update` of an exception cannot be stored, then the engine shall end the task as TERMINAL and name the update.
- [REQ-32] If the result or the exception of an isolated task cannot be sent between processes, then the executor shall report its type and text.
- [REQ-33] If an isolated task raises a transient exception that cannot be sent, then the executor shall raise a `TransientError`.
- [REQ-34] When the engine merges list outputs, it shall not change the lists of the stages it read.
- [REQ-35] If bash would evaluate a value as arithmetic and the value is not a number, then `ShellTask` shall refuse to run the command.
  - Why: bash runs a substitution in the subscript of `a[$(cmd)]` whatever the quoting is, and it evaluates the variable that a name stands for.
  - Places: `$((...))`, `((...))`, `$[...]`, `-eq` and its kin in `[[ ]]`, `let`, `declare -i`, `${name:offset}`, array subscripts.
- [REQ-36] If the key of an associative array or the name after `-v` holds `$` or a backquote, then `ShellTask` shall refuse to run the command.
- [REQ-37] The task guide shall name the commands that evaluate their arguments themselves, for which quoting gives no protection.
- [REQ-38] If an isolated worker process ends while it sends its result, then the executor shall report the exit code.
  - Why: 0.40.0 waited for the rest of the message without a limit, past the task timeout.
- [REQ-39] When `ShellTask` logs a command, it shall mask the values named by `secrets` in the quoted form too.

## SYNTHESIS

### Technical Problems

1. State that outlives the attempt that owns it (REQ-01, REQ-04, REQ-10, REQ-11).
2. Untrusted text in a shell command and in a database column (REQ-06, REQ-07, REQ-08, REQ-13).
3. A retry that cannot succeed (REQ-12, REQ-15, REQ-16).
4. A setting or registration that has no effect (REQ-17, REQ-18).
5. Results lost on the way to the caller (REQ-02, REQ-03, REQ-05, REQ-09, REQ-14).

### Solution Domains

1. Generation numbers. The engine already fences tasks by `generation`.
2. Quoting by context: the inserted text depends on the shell quoting state at the placeholder (POSIX.1-2017, Shell Command Language 2.2).
3. Compare-and-swap: a conflict needs a new read, never the same write.
4. Process sentinels: `multiprocessing.connection.wait` on the pipe and the process together.

### Alternatives

- REQ-06: one pass that tracks the quoting state [CHOSEN: existing commands with quoted placeholders keep their output]; refuse a placeholder inside quotes [REJECTED: breaks commands that work]; pass values as environment variables [REJECTED: changes what a placeholder means in a command].
- REQ-15: raise at once and let the handler read again [CHOSEN]; read again inside the helper [REJECTED: the caller's decision was made on the old row].
- REQ-16: raise to the processor so the held result is delivered again [CHOSEN]; mark the task TERMINAL [REJECTED: loses a result that exists].

### Falsification of the plan

- REQ-15 removes 3 seconds of delay that hid short bursts of conflicts. Every caller that passes a stage runs inside `retry_on_concurrency_error`, except the manual-skip branch of `RunTask`, which the processor redelivers.
- REQ-01 must not remove a signal the task has not read. The engine clears it only when the next task starts, so `PythonTask` still finds it in `INPUT`. A persistent signal row stays in its own table.
- REQ-22 must recognise the runs that 0.40.0 submitted. The stored idempotency key names the stage, so a stage in flight during an upgrade keeps its run.
- REQ-10 changes the idempotency key only for generation 1 and later, so a run that 0.40.0 started keeps its key.
- REQ-06: a placeholder in an unquoted position keeps the quoting that 0.40.0 used.

## VERIFICATION

CI pipeline 10589 at commit `fa78009`, tests on the fixes and on `stabilize==0.40.0` from PyPI.

The gate of pull request 20 at fc9f7bc, pipeline 10603, ran the same tests again: 4,645 passed on Python 3.14 (job 51977) and 4,634 on 3.11 (51979), 201 of 201 red on 0.40.0 (51981), 729 of 729 manual proofs (51992 to 51999).

- [x] REQ-01: `tests/test_builtin_task_contracts.py::test_one_approval_does_not_pass_two_gates` 2 passed (2 of 2 failed on 0.40.0); `tests/test_builtin_task_contracts.py::test_a_task_behind_a_gate_still_reads_the_approval` 2 passed (also passes on 0.40.0)
- [x] REQ-02: `tests/test_builtin_task_contracts.py::test_the_child_outputs_reach_the_parent` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-03: `tests/test_builtin_task_contracts.py::test_an_explicit_outputs_map_of_the_child_is_kept` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-04: `tests/test_builtin_task_contracts.py::test_a_sub_workflow_in_a_loop_runs_more_than_ten_times` 2 passed (2 of 2 failed on 0.40.0); `tests/test_builtin_task_contracts.py::test_the_recursion_limit_counts_nesting` 4 passed (2 of 4 failed on 0.40.0)
- [x] REQ-05: `tests/test_builtin_task_contracts.py::test_a_numeric_reducer_accepts_branches_without_a_value` 6 passed (4 of 6 failed on 0.40.0)
- [x] REQ-06: `tests/test_builtin_task_contracts.py::test_a_placeholder_value_is_data` 8 passed (5 of 8 failed on 0.40.0); `tests/test_shell_placeholders.py::test_a_value_arrives_as_text_or_the_command_is_not_run` 39 passed (28 of 39 failed on 0.40.0)
- [x] REQ-07: `tests/test_builtin_task_contracts.py::test_a_placeholder_value_is_data` 8 passed (5 of 8 failed on 0.40.0)
- [x] REQ-08: `tests/test_builtin_task_contracts.py::test_python_task_keeps_undecodable_output` 1 passed (1 of 1 failed on 0.40.0)
- [x] REQ-09: `tests/test_builtin_task_contracts.py::test_python_task_keeps_its_result_when_stdout_is_truncated` 1 passed (1 of 1 failed on 0.40.0)
- [x] REQ-10: `tests/test_highway_task_runs.py::test_a_second_pass_submits_a_second_highway_run` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-11: `tests/test_highway_task_runs.py::test_the_idempotency_key_follows_the_pass` 2 passed (1 of 2 failed on 0.40.0)
- [x] REQ-12: `tests/test_builtin_task_contracts.py::test_a_crashed_worker_process_is_noticed_at_once` 1 passed (1 of 1 failed on 0.40.0); `tests/test_builtin_task_contracts.py::test_an_isolated_task_that_exits_is_reported_with_its_exit_code` 1 passed (also passes on 0.40.0)
- [x] REQ-13: `tests/test_task_error_storage.py::test_an_odd_exception_message_still_ends_the_task` 6 passed (1 of 4 failed on 0.40.0)
- [x] REQ-14: `tests/test_task_error_storage.py::test_a_vendor_error_code_still_ends_the_task` 6 passed (6 of 6 failed on 0.40.0)
- [x] REQ-15: `tests/test_task_error_storage.py::test_a_stale_stage_is_reported_without_waiting` 4 passed (4 of 4 failed on 0.40.0)
- [x] REQ-16: `tests/test_task_error_storage.py::test_a_result_survives_a_row_that_keeps_changing` 2 passed (also passes on 0.40.0)
- [x] REQ-17: `tests/test_task_error_storage.py::test_the_error_handling_settings_take_effect` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-18: `tests/test_builtin_task_contracts.py::test_a_registered_name_wins_over_a_builtin_alias` 4 passed (3 of 4 failed on 0.40.0)
- [x] REQ-19: `tests/test_builtin_task_contracts.py::test_a_nul_byte_in_the_output_does_not_fail_the_task` 4 passed (4 of 4 failed on 0.40.0)
- [x] REQ-20: `tests/test_http_response_text.py::test_a_response_body_becomes_text_a_store_keeps` 12 passed (8 of 12 failed on 0.40.0)
- [x] REQ-21: `tests/test_http_response_text.py::test_a_response_body_becomes_text_a_store_keeps` 12 passed (8 of 12 failed on 0.40.0)
- [x] REQ-22: `tests/test_highway_task_runs.py::test_two_highway_stages_in_a_row_submit_two_runs` 2 passed (2 of 2 failed on 0.40.0); `tests/test_highway_task_runs.py::test_a_stage_planned_by_0_40_0_polls_the_run_it_submits` 1 passed (1 of 1 failed on 0.40.0); `tests/test_highway_task_runs.py::test_a_run_named_by_the_stage_is_polled_without_a_submission` 1 passed (also passes on 0.40.0)
- [x] REQ-23: `tests/test_highway_task_runs.py::test_a_passing_fault_of_highway_does_not_end_the_task` 10 passed (8 of 10 failed on 0.40.0); `tests/test_highway_task_runs.py::test_a_refusal_of_highway_ends_the_task` 2 passed (also passes on 0.40.0)
- [x] REQ-24: `tests/test_highway_task_runs.py::test_highway_runs_in_an_isolated_process` 1 passed (1 of 1 failed on 0.40.0)
- [x] REQ-25: `tests/test_shell_placeholders.py::test_a_value_arrives_as_text_or_the_command_is_not_run` 39 passed (28 of 39 failed on 0.40.0)
- [x] REQ-26: `tests/test_shell_placeholders.py::test_text_that_is_not_a_placeholder_is_left_alone` 3 passed (2 of 3 failed on 0.40.0)
- [x] REQ-27: `tests/test_builtin_task_contracts.py::test_the_nesting_depth_is_read_from_the_workflow` 4 passed (4 of 4 failed on 0.40.0)
- [x] REQ-28: `tests/test_task_error_storage.py::test_an_exception_that_cannot_describe_itself_still_ends_the_task` 2 passed (also passes on 0.40.0); `tests/test_task_error_storage.py::test_an_exception_that_cannot_describe_itself_is_named_by_its_type` 1 passed (1 of 1 failed on 0.40.0)
- [x] REQ-29: `tests/test_task_error_storage.py::test_an_odd_retry_after_does_not_run_the_task_in_a_circle` 8 passed (6 of 8 failed on 0.40.0)
- [x] REQ-30: `tests/test_task_error_storage.py::test_an_odd_retry_after_does_not_run_the_task_in_a_circle` 8 passed (6 of 8 failed on 0.40.0)
- [x] REQ-31: `tests/test_task_error_storage.py::test_a_retry_context_that_cannot_be_stored_ends_the_task` 4 passed (4 of 4 failed on 0.40.0)
- [x] REQ-32: `tests/test_builtin_task_contracts.py::test_an_isolated_result_that_cannot_be_sent_fails_at_once` 1 passed (1 of 1 failed on 0.40.0)
- [x] REQ-33: `tests/test_builtin_task_contracts.py::test_an_isolated_transient_error_stays_transient` 1 passed (1 of 1 failed on 0.40.0)
- [x] REQ-34: `tests/test_cost_by_workflow_size.py::test_joined_lists_keep_order_and_equal_items_once` 2 passed (3 of 3 failed on 0.40.0)
- [x] REQ-35: `tests/test_shell_placeholders.py::test_a_word_that_bash_evaluates_takes_a_number_only` 24 passed (24 of 24 failed on 0.40.0); `tests/test_shell_placeholders.py::test_shell_arithmetic_takes_a_number_only` 6 passed (3 of 6 failed on 0.40.0); `tests/test_shell_placeholders.py::test_text_beside_shell_arithmetic_is_kept` 12 passed (3 of 12 failed on 0.40.0)
- [x] REQ-36: `tests/test_shell_placeholders.py::test_a_key_with_a_substitution_is_refused` 3 passed (3 of 3 failed on 0.40.0)
- [x] REQ-37: read in docs/guide/tasks.rst, section ShellTask, and in the page built from it
- [x] REQ-38: `tests/test_builtin_task_contracts.py::test_a_worker_that_dies_while_it_sends_is_reported_with_its_exit_code` 1 passed (1 of 1 failed on 0.40.0)
- [x] REQ-39: `tests/test_shell_placeholders.py::test_a_masked_value_is_not_logged_in_its_quoted_form` 1 passed (1 of 1 failed on 0.40.0)
