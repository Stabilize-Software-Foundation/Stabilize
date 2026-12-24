# #159: The CI gate runs the PostgreSQL audit probes

- Ticket: issuedb #159
- Status: closed 2026-12-24

## EARS SPEC

- [REQ-01] When CI builds a pull request or a push to `main`, CI shall run each PostgreSQL probe of `audit/evaluations` in at least one job.
  - Why: the job "Audit probes" runs `PROBE_SET=sqlite`. The jobs "Kill, mixed-fleet and outage probes" and "Published 0.40.0" name 16 of the 55 PostgreSQL probes. On 2026-12-24 no job ran the other 39.
- [REQ-02] If a PostgreSQL probe exits with the skip code 77 in that job, then CI shall fail the job.
  - Why: the job has a PostgreSQL service, and a skip there means that nothing was checked.
- [REQ-03] When a new PostgreSQL probe is added to `audit/evaluations`, CI shall run it without a change to `.rodmena/ci.yml`.
  - Why: a list kept by hand is how the 39 were missed.

## SYNTHESIS

Solution domain: test selection by exclusion; concept: `run_all.sh` with `PROBE_SET=postgres`, and an exclusion file that the job derives from the `for probe in` lines of `.rodmena/ci.yml`.

## VERIFICATION

- [x] REQ-01: pipeline 10718 (pull request 24), job 52761: 39 PostgreSQL probes ran and passed in 11 minutes with 1 CPU and 2048 MB. The other 16 are named by the upgrade and fleet jobs. The names that ran in job 52761 and the names in `.rodmena/ci.yml` together cover all 55 that the job "Audit probes" lists as skipped
- [x] REQ-02: control in pipeline 10716, job 52737: the harness of the job ran `probe_pool_options.py` without `STABILIZE_PROBE_DSN`, printed "SKIP counted as FAIL (PROBE_REQUIRE_PG=1)" and the job failed
- [x] REQ-03: control in pipeline 10716, job 52736: a new file `probe_zz_new_fault.py` that reads `STABILIZE_PROBE_DSN` and exits 1 was picked up without a change to the job, ran, and the job failed; `probe_pool_options.py` passed beside it
