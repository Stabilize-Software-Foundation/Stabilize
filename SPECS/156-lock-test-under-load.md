# #156: The lock test measures from the claim, and the proof runner names the failure

- Ticket: issuedb #156
- Status: closed 2026-12-24

## EARS SPEC

- [REQ-01] The test of a lock that is never renewed shall measure the lock from the first claim of the message to the second.
  - Why: it measured from the start of the handler, which a busy machine delays. Job 51937 of pipeline 10593 failed on unchanged code.
- [REQ-02] If a test fails on the unmutated tree, then the manual proof runner shall print its `FAILED` line with the assertion.
  - Why: the runner printed the last line of the output, which was a plugin warning.

## SYNTHESIS

Solution domain: a lower bound that holds for any delay; concept: time taken before the first claim and after the second. CI and test code only, the wheel does not change.

## VERIFICATION

- [x] REQ-01: pipeline 10602, job 51973, 12 test processes at a time on 16 cores: the earlier test failed 32 of 204 runs with `the message was delivered again while its lock was in force`, the new one passed 204 of 204. Job 51974: it fails when the lock lasts half as long (`claimed again 0.51 s after its first claim`) and when a lock never ends
- [x] REQ-02: job 51974: with a clean tree made red on purpose the runner printed the `FAILED` line with `the message was claimed again 1.02 s after its first claim`
