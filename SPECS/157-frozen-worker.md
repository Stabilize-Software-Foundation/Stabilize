# #157: A frozen worker process hangs its task

- Ticket: issuedb #157
- Status: closed 2026-12-24

## EARS SPEC

- [REQ-01] If an isolated worker process stops while it sends its result, then `ProcessIsolatedTaskExecutor` shall end the task at the task timeout.
  - Why: the read of a started result had no limit, so the task and its processor slot waited for good. I had listed this as a known limit of 0.41.0. The director refused a release with a known bug on 2026-12-24.
- [REQ-02] If a worker process is alive 5 seconds after SIGTERM, then `ProcessIsolatedTaskExecutor` shall send it SIGKILL.
  - Why: a stopped process does not act on SIGTERM, and a process can ignore it.
- [REQ-03] If a worker process is alive 10 seconds after it sent its result, then `ProcessIsolatedTaskExecutor` shall end the process and return the result.
- [REQ-04] If a worker process ends before it sent the whole result, then `ProcessIsolatedTaskExecutor` shall report its exit code.
- [REQ-05] The CI definition shall not contain the four `redproof` jobs.
  - Why: the director called the 12 mutation jobs excessive on 2026-12-24 (ci-conductor, AgentBus thread 01MAKRZG9YMB8JWF6598WEACCY). The four had never passed (#115).
- [REQ-06] When CI builds a tag `rc-*`, CI shall run the eight `manualproofs` jobs.
- [REQ-07] When CI builds a pull request or a push to `main`, CI shall skip the eight `manualproofs` jobs.

## SYNTHESIS

Solution domain: inter-process communication with a deadline. Concept: a length-prefixed message read in parts, each part awaited until one monotonic deadline or the end of the worker process.

- Read what the pipe holds until the deadline [CHOSEN: no read can block, REQ-01 and REQ-04].
- Kill the worker from a timer thread while `recv()` blocks [REJECTED: a process that inherited the pipe keeps the read open, REQ-01].
- `recv()` in a helper thread [REJECTED: the thread and its file descriptor stay behind when the read never ends].

Callers of the changed code: `handlers/run_task/execution.py` is the only caller of `execute()` in `src`. It passes a timeout and receives a `TaskResult` or the task's exception as before.

Same class elsewhere: the other waits in `src` were read. `subprocess` calls in the shell, Python, Docker and SSH tasks pass a timeout. `bulkheads.py` waits without a limit only for a call that has started or was cancelled. `streaming.py` waits without a limit when the caller passes no timeout. `cli/migretti_runner.py` waits for the migration it started.

## VERIFICATION

The numbers are CI jobs. The tests ran in the gate of 0.41.0 on Python 3.14 (job 52663) and 3.11 (job 52665). The stored faults ran on the same tree in pipeline 10711.

- [x] REQ-01: `test_a_worker_that_freezes_while_it_sends_is_ended_at_the_timeout` passed; on published 0.40.0 it ran into the 60 s limit of the test (job 52667), and it fails on its stored fault. The published 0.41.0 ended a frozen worker with a timeout of 6 s after 11.0 s as TERMINAL with "Task timed out after 6s" (`check_release.py` on the package from PyPI)
- [x] REQ-02: the worker of the same test is stopped with SIGSTOP and does not act on SIGTERM; the test checks that no worker process is left. In the check of the published package the 5 s between SIGTERM and SIGKILL are the difference between 6 s and 11.0 s
- [x] REQ-03: `test_a_worker_that_does_not_exit_after_its_answer_is_ended` passed; published 0.40.0 "left a worker process behind" (job 52667), and it fails on its stored fault
- [x] REQ-04: `test_a_worker_that_dies_while_it_sends_is_reported_with_its_exit_code` and `test_an_isolated_task_that_exits_is_reported_with_its_exit_code` passed; the first ran into the 60 s limit on published 0.40.0 (job 52667), and both fail on their stored faults
- [x] REQ-05: `.rodmena/ci.yml` at f1f6769 has no `redproof` job; pipelines 10709 and 10714 list 20 jobs, none of them named so
- [x] REQ-06: pipeline 10717 on tag `rc-0.41.0-ci`, an empty commit on top of f1f6769: the eight `manualproofs` jobs (52750 to 52757) were queued, where pull request and `main` pipelines skip them. The pipeline was then to be cancelled by ci-conductor, so the eight jobs did not run there. The same proofs ran in pipeline 10711
- [x] REQ-07: the eight jobs are `skipped` in pipeline 10709 (pull request 22) and in 10714 (push to `main`)
