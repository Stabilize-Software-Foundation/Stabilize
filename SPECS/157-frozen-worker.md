# #157: A frozen worker process hangs its task

- Ticket: issuedb #157
- Status: in-progress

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

- [ ] REQ-01: not verified yet
- [ ] REQ-02: not verified yet
- [ ] REQ-03: not verified yet
- [ ] REQ-04: not verified yet
- [ ] REQ-05: not verified yet
- [ ] REQ-06: not verified yet
- [ ] REQ-07: not verified yet
