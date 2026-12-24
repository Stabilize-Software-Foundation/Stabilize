# #152: Event subscriptions, replay, monitor, shutdown, launcher, validation and CLI

- Ticket: issuedb #152
- Status: closed 2026-12-24

## EARS SPEC

- [REQ-01] If a subscriber raises an error on one event, then the subscription shall not deliver the events before it again.
  - Why: C65.
- [REQ-02] If a subscriber keeps failing, then the subscription shall retry with a growing delay up to 60 seconds.
  - Why: C48. Ten quick failures disabled it for good. Assumption: 60 seconds is the longest delay.
- [REQ-03] When a subscriber accepts an event after failures, the subscription shall return to the normal poll interval.
- [REQ-04] While a subscription reads full batches, it shall read the next batch without waiting for the poll interval.
  - Why: C50.
- [REQ-05] When a workflow state is rebuilt from a snapshot, the replayer shall keep the start time and the end time.
  - Why: C51.
- [REQ-06] When a time-travel query names a time with any UTC offset, the SQLite event store shall compare the instant.
  - Why: C54.
- [REQ-07] When a tenant's task emits progress, the engine shall deliver it to the streams of that tenant.
  - Why: C46.
- [REQ-08] When a subscriber was removed and its queue is empty, the event bus shall release the queue.
  - Why: dropping it at once would lose the events published before the removal.
  - Why: C47.
- [REQ-09] When a schema lists several types, the validator shall accept a value of any of them.
  - Why: C57.
- [REQ-10] If a schema asks for a number, then the validator shall refuse a boolean.
- [REQ-11] When a schema gives a `pattern`, the validator shall search it in the value.
- [REQ-12] When a task failed, the monitor shall show the error stored on the task.
  - Why: C59.
- [REQ-13] When `request_shutdown` is called, `LifecycleManager` shall run the shutdown.
  - Why: C42, C43.
- [REQ-14] While the shutdown callbacks run, `wait_for_shutdown` shall wait.
- [REQ-15] When `Workflow.create_orchestration` builds a workflow, it shall apply the checks of `Workflow.create`.
  - Why: C44.
- [REQ-16] When the launcher reads a stage definition, it shall set the flow control fields of the stage.
  - Why: C45. Join, split, mutex, choice, milestone, concurrency, cancel region and reducers were stored in the context and had no effect.
- [REQ-17] Where a database URL names a schema, the maintenance commands shall work on that schema.
  - Why: C72. Four commands refused the URL.
- [REQ-18] Where `MG_SCHEMA` names a schema, the maintenance commands shall work on that schema.
- [REQ-19] When a database URL holds an `@` after the path, the CLI shall keep the host of the URL.
  - Why: C73.
- [REQ-20] If an identifier ends with a line break, then the engine shall refuse it.
  - Why: C74, from reading the code: `$` in a pattern matches before a final line break.
- [REQ-21] When `max_errors` is not given, the subscription shall retry without a limit on the number of errors.
- [REQ-22] When a schema gives `multipleOf`, the validator shall compare in decimal arithmetic.
  - Why: 0.3 was refused as a multiple of 0.1.
- [REQ-23] When a schema asks for `uniqueItems`, the validator shall compare items that are maps or lists.
- [REQ-24] If a task fails, then the engine shall store its error on the task row and in the `task.failed` and `stage.failed` events.
  - Why: the event always said "Task failed", and the stage event said "Unknown error".
- [REQ-25] When the engine retries a task, the `task.retried` event shall carry the error of the last run.
- [REQ-26] If a task writes text under the context key `exception`, then the engine shall still complete the stage.
- [REQ-27] The stored stage definition shall keep `concurrency_key`, `concurrency_limit` and `mi_config`.
- [REQ-28] If a launcher definition names an unknown join or split type, then the launcher shall raise `ValueError`.
- [REQ-29] The CLI shall read the query part of a database URL as libpq does.
  - Why: a plus sign in a password became a space.
- [REQ-30] If an SSH host or user starts with `-`, then `SSHTask` shall refuse it.
  - Why: `ssh` reads it as an option.
- [REQ-31] If the interpreter exits while a shutdown runs, then the exit shall wait for that shutdown.
- [REQ-32] When a time-travel query covers more events than one read returns, the replayer shall read all pages.
- [REQ-33] When the replayer applies events to a snapshot, it shall leave the stored snapshot unchanged.
- [REQ-34] When a subscriber is replaced, the event bus shall deliver each event to the subscriber it was published to.
- [REQ-35] When a user presses `c` in the monitor, the monitor shall wait for the reason until the user ends the line.
  - Why: 0.40.0 read the reason with the 100 ms poll of the screen and got an empty text each time.
- [REQ-36] When a user cancels a workflow in the monitor, the monitor shall push a `CancelWorkflow` message.
  - Why: 0.40.0 set the cancel flag in the store only, so a workflow that waits for a signal stayed open.
- [REQ-37] Where the database is in tenancy mode, the monitor shall open it for the tenant that `--tenant` names.
  - Why: 0.40.0 built its store without a tenant, which the store refuses in tenancy mode.
- [REQ-38] While the monitor shows every tenant in tenancy mode, it shall refuse to open or change a workflow.
- [REQ-39] Where `--all-tenants` is given, the maintenance commands shall cover every tenant of a SQLite file.
  - Why: a process may use a SQLite file for one tenant, and 0.40.0 ended with `TenantError` at the second one.
- [REQ-40] If a SQLite file lacks a column, then the store shall name `create_tables=True` as the upgrade.
  - Why: 0.40.0 named `stabilize mg-up`, which applies PostgreSQL migrations only.
- [REQ-41] The monitor shall open on a terminal of 64 color pairs and on a terminal without colors.
  - Why: 0.40.0 used color pair 100 and ended at the start with `TERM` set to `xterm`, `screen`, `tmux` or `linux`.
- [REQ-42] Where `--all-tenants` is given, `purge-events` shall also cover a tenant whose workflows are deleted.
  - Why: the tenants were read from the workflows and the dedup records, so the events of such a tenant stayed.
- [REQ-43] When the validator compares values for `enum`, `const` and `uniqueItems`, it shall treat a boolean and a number as different.
- [REQ-44] If a schema has an `enum` or a `const` without null, then the validator shall refuse null.
- [REQ-45] When a handler changes the status of a stage, the engine shall record `status.changed` in the transaction of the change.
  - Why: a jump, a restart and the next firing of a merge reset stages without an event. A replay went on showing the end of the last run.
- [REQ-46] When a handler ends a stage, the engine shall record the stage event of the final status.
  - Why: a join that no upstream can meet, a refused jump and a canceled stage that never ran ended without `stage.failed` or `stage.canceled`.
- [REQ-47] When the replayer reads a `status.changed` event of a stage, it shall give the stage the new status.
- [REQ-48] When a stage returns to NOT_STARTED, the replayer shall drop the times, the outputs and the error of the last run.
- [REQ-49] While the processor handles a message, the engine shall record each event under the workflow of that message.
  - Why: the correlation id and the actor stayed on the thread. The next message on that thread recorded events under both.
- [REQ-50] When a message has a user, the engine shall name that user as the actor of the events of that message only.
- [REQ-51] When a workflow is paused or resumed through the store, the engine shall record the event under that workflow.
- [REQ-52] When a transaction runs again after a lock error, the engine shall record the events of the failed attempt again.

## SYNTHESIS

### Technical Problems

1. A consumer position that is stored later than the delivery (REQ-01 to REQ-04).
2. State that a second path rebuilds differently (REQ-05, REQ-06, REQ-12).
3. A field or setting that is accepted and ignored (REQ-15 to REQ-19).
4. Waiting for an event that nothing signals (REQ-13, REQ-14).
5. State changes that the log does not name (REQ-45 to REQ-48, REQ-52).
6. Ambient state that outlives the message it was set for (REQ-49 to REQ-51).

### Solution Domains

1. At-least-once consumption with an in-memory set of delivered ids above the stored position, and exponential backoff.
2. One parser for database URLs (`monitor_target`), used by every command.
3. A completion event that is separate from the request event.
4. Event sourcing: the log holds each state change, written in the transaction of the change.
5. Dynamic scope: a context variable is set for one block and restored after it.

### Alternatives

- REQ-01: remember delivered ids until the position is stored [CHOSEN: one write per batch stays]; store the position after each event [REJECTED: one write per event].
- REQ-02: backoff without a limit on attempts [CHOSEN]; a larger error limit [REJECTED: a long outage still disables the consumer].
- REQ-16: map the camelCase flow fields and leave the context copy in place [CHOSEN: a task that reads the context value still finds it]; remove them from the context [REJECTED: changes what a task sees].

- REQ-45: compare the status before and after each mutation, in the handlers [CHOSEN: a jump changes stages in one place]; write the event in `store_stage` [REJECTED: the store does not know the old status without one more read].
- REQ-47: apply `status.changed` to stages, as the replayer does to workflows [CHOSEN]; a new event type for a reset [REJECTED: an older reader would skip it].
- REQ-49: set and restore the context around the handler, in the processor [CHOSEN: one place for each message type]; set it in each handler [REJECTED: the handlers that forgot it are the fault].

### Falsification of the plan

- REQ-45: a log of 0.40.0 can hold a `status.changed` to RUNNING of a stage that only waited for a slot. A replay shows that stage as RUNNING until its next event. The guide says that the store decides.
- REQ-46: a subscriber to `stage.failed` receives more events than before. Each names a stage that did fail.
- REQ-02: `max_errors` is public. It keeps its meaning when the caller sets it, and the default becomes no limit.
- REQ-15 can refuse an orchestration that 0.40.0 accepted. Such a graph has a cycle or a missing requisite and could never finish.
- REQ-16 can give a stored definition a join it did not have before. The launcher then does what the definition says. The changelog names it.

## VERIFICATION

CI pipeline 10589 at commit `fa78009`, tests on the fixes and on `stabilize==0.40.0` from PyPI.

The gate of pull request 20 at fc9f7bc, pipeline 10603, ran the same tests again: 4,645 passed on Python 3.14 (job 51977) and 4,634 on 3.11 (51979), 201 of 201 red on 0.40.0 (51981), 729 of 729 manual proofs (51992 to 51999).

- [x] REQ-01: `tests/test_event_delivery_and_replay.py::test_a_failing_event_does_not_redeliver_the_events_before_it` 1 passed (1 of 1 failed on 0.40.0)
- [x] REQ-02: `tests/test_event_delivery_and_replay.py::test_a_failing_subscription_is_not_called_at_the_poll_rate` 1 passed (1 of 1 failed on 0.40.0)
- [x] REQ-03: `tests/test_event_delivery_and_replay.py::test_a_subscription_returns_to_its_poll_interval_after_an_outage` 1 passed (also passes on 0.40.0)
- [x] REQ-04: `tests/test_event_delivery_and_replay.py::test_a_backlog_drains_faster_than_one_batch_per_poll` 1 passed (1 of 1 failed on 0.40.0)
- [x] REQ-05: `tests/test_event_delivery_and_replay.py::test_replay_from_a_snapshot_keeps_the_times` 1 passed (1 of 1 failed on 0.40.0)
- [x] REQ-06: `tests/test_event_delivery_and_replay.py::test_time_travel_accepts_any_utc_offset` 1 passed (1 of 1 failed on 0.40.0)
- [x] REQ-07: `tests/test_event_delivery_and_replay.py::test_progress_reaches_a_tenants_stream` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-08: `tests/test_event_delivery_and_replay.py::test_the_queue_of_an_async_subscriber_is_released_once_empty` 1 passed (1 of 1 failed on 0.40.0)
- [x] REQ-09: `tests/test_definition_and_lifecycle_contracts.py::test_schema_rules_follow_json_schema` 19 passed (9 of 19 failed on 0.40.0)
- [x] REQ-10: `tests/test_definition_and_lifecycle_contracts.py::test_schema_rules_follow_json_schema` 19 passed (9 of 19 failed on 0.40.0)
- [x] REQ-11: `tests/test_definition_and_lifecycle_contracts.py::test_schema_rules_follow_json_schema` 19 passed (9 of 19 failed on 0.40.0)
- [x] REQ-12: `tests/test_failure_text.py::test_a_failed_task_keeps_its_error` 4 passed (4 of 4 failed on 0.40.0)
- [x] REQ-13: `tests/test_definition_and_lifecycle_contracts.py::test_wait_for_shutdown_waits_for_a_shutdown_that_runs` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-14: `tests/test_definition_and_lifecycle_contracts.py::test_wait_for_shutdown_waits_for_a_shutdown_that_runs` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-15: `tests/test_definition_and_lifecycle_contracts.py::test_an_orchestration_is_validated_like_a_pipeline` 1 passed (1 of 1 failed on 0.40.0)
- [x] REQ-16: `tests/test_definition_and_lifecycle_contracts.py::test_the_launcher_reads_the_join_and_split_of_a_stage` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-17: `tests/test_cli_schema_selection.py::test_a_maintenance_command_reaches_the_engine_schema` 12 passed (5 of 12 failed on 0.40.0); `tests/test_cli_schema_selection.py::test_the_schema_of_a_url_becomes_the_search_path` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-18: `tests/test_cli_schema_selection.py::test_a_maintenance_command_reaches_the_engine_schema` 12 passed (5 of 12 failed on 0.40.0)
- [x] REQ-19: `tests/test_cli_schema_selection.py::test_the_host_of_a_url_is_the_one_before_its_path` 5 passed (2 of 5 failed on 0.40.0)
- [x] REQ-20: `tests/test_identifier_line_breaks.py::test_a_name_that_ends_in_a_line_break_is_refused` 3 passed (3 of 3 failed on 0.40.0); `tests/test_identifier_line_breaks.py::test_a_pattern_does_not_accept_a_final_line_break` 8 passed (8 of 8 failed on 0.40.0)
- [x] REQ-21: `tests/test_event_delivery_and_replay.py::test_a_short_consumer_outage_does_not_disable_a_subscription` 1 passed (1 of 1 failed on 0.40.0); `tests/test_event_delivery_and_replay.py::test_a_subscription_with_an_error_limit_is_disabled_at_it` 1 passed (1 of 1 failed on 0.40.0)
- [x] REQ-22: `tests/test_definition_and_lifecycle_contracts.py::test_schema_rules_follow_json_schema` 19 passed (9 of 19 failed on 0.40.0)
- [x] REQ-23: `tests/test_definition_and_lifecycle_contracts.py::test_schema_rules_follow_json_schema` 19 passed (9 of 19 failed on 0.40.0)
- [x] REQ-24: `tests/test_failure_text.py::test_a_failed_task_keeps_its_error` 4 passed (4 of 4 failed on 0.40.0)
- [x] REQ-25: `tests/test_failure_text.py::test_a_retried_task_names_its_last_error` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-26: `tests/test_failure_text.py::test_a_text_under_the_exception_key_does_not_stop_the_stage` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-27: `tests/test_definition_and_lifecycle_contracts.py::test_a_stage_definition_keeps_every_declared_field` 1 passed (1 of 1 failed on 0.40.0)
- [x] REQ-28: `tests/test_definition_and_lifecycle_contracts.py::test_the_launcher_refuses_a_join_type_that_does_not_exist` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-29: `tests/test_cli_schema_selection.py::test_the_cli_reads_a_query_as_libpq_does` 4 passed (3 of 4 failed on 0.40.0)
- [x] REQ-30: `tests/test_identifier_line_breaks.py::test_an_ssh_name_does_not_start_like_an_option` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-31: `tests/test_definition_and_lifecycle_contracts.py::test_the_exit_waits_for_a_shutdown` 2 passed (also passes on 0.40.0)
- [x] REQ-32: `tests/test_event_delivery_and_replay.py::test_time_travel_reads_every_event` 1 passed (1 of 1 failed on 0.40.0)
- [x] REQ-33: `tests/test_event_delivery_and_replay.py::test_replay_leaves_the_snapshot_as_it_was` 1 passed (1 of 1 failed on 0.40.0)
- [x] REQ-34: `tests/test_event_delivery_and_replay.py::test_an_event_goes_to_the_subscriber_it_was_published_to` 1 passed (1 of 1 failed on 0.40.0)
- [x] REQ-35: `tests/test_monitor_command.py::test_a_waiting_workflow_is_cancelled_from_the_monitor` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-36: `tests/test_monitor_command.py::test_a_waiting_workflow_is_cancelled_from_the_monitor` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-37: `tests/test_monitor_command.py::test_the_monitor_opens_a_database_in_tenancy_mode` 2 passed (2 of 2 failed on 0.40.0); `tests/test_monitor_command.py::test_the_monitor_refuses_a_tenant_in_single_tenant_mode` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-38: `tests/test_monitor_command.py::test_actions_need_the_tenant_of_the_workflow` 4 passed (4 of 4 failed on 0.40.0)
- [x] REQ-39: `tests/test_sqlite_maintenance.py::test_maintenance_covers_every_tenant_of_a_sqlite_file` 4 passed (4 of 4 failed on 0.40.0)
- [x] REQ-40: `tests/test_sqlite_maintenance.py::test_a_file_of_an_older_release_is_told_how_to_upgrade` 1 passed (1 of 1 failed on 0.40.0)
- [x] REQ-41: `tests/test_monitor_command.py::test_the_monitor_opens_on_a_terminal_of_any_type` 6 passed (5 of 6 failed on 0.40.0)
- [x] REQ-42: `tests/test_sqlite_maintenance.py::test_events_are_purged_after_the_workflows_of_their_tenant_are_gone` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-43: `tests/test_definition_and_lifecycle_contracts.py::test_schema_rules_follow_json_schema` 19 passed (9 of 19 failed on 0.40.0)
- [x] REQ-44: `tests/test_definition_and_lifecycle_contracts.py::test_schema_rules_follow_json_schema` 19 passed (9 of 19 failed on 0.40.0)
- [x] REQ-45: `tests/test_events_match_state.py::test_the_end_of_a_stage_is_an_event_with_its_reason` 16 passed (16 of 16 failed on 0.40.0); `tests/test_events_match_state.py::test_a_replay_shows_a_stage_that_waits_for_its_next_run_as_not_started` 4 passed (4 of 4 failed on 0.40.0)
- [x] REQ-46: `tests/test_events_match_state.py::test_the_end_of_a_stage_is_an_event_with_its_reason` 16 passed (16 of 16 failed on 0.40.0)
- [x] REQ-47: `tests/test_events_match_state.py::test_a_replay_shows_the_status_a_stage_ended_with` 12 passed (6 of 12 failed on 0.40.0)
- [x] REQ-48: `tests/test_events_match_state.py::test_a_replay_shows_a_stage_that_waits_for_its_next_run_as_not_started` 4 passed (4 of 4 failed on 0.40.0)
- [x] REQ-49: `tests/test_events_match_state.py::test_an_event_names_the_workflow_and_the_person_of_its_own_message` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-50: `tests/test_events_match_state.py::test_an_event_names_the_workflow_and_the_person_of_its_own_message` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-51: `tests/test_events_match_state.py::test_a_pause_names_its_own_workflow` 2 passed (2 of 2 failed on 0.40.0)
- [x] REQ-52: `tests/test_events_match_state.py::test_a_save_that_waited_for_a_lock_keeps_its_events` 2 passed (2 of 2 failed on 0.40.0)
