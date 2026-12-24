# A run's start, committed on receipt

A pull worker appends `run.started` for each assignment, waits for the runtime to
commit it, and only then runs user code. It does this only under a session that
negotiated `run_started_on_receipt_v1`. Under any other session it behaves as if
the capability didn't exist. `AGNT5_RUN_STARTED_ON_RECEIPT=disabled` stops the
worker from advertising it.

A runtime that offers the capability takes one start for each lease, including
the lease a paused run is resumed under, and ignores a repeat.

- Every attempt commits its own start: first, resumed and retried. CompleteJob's
  lifecycle records carry none.
- The start's correlation id is the first 8 characters of the run id, and
  component records name it as their parent. Its metadata carries the lease id,
  lease attempt, worker, session and assignment offset of the assignment.
- The start goes first under the session the lease was granted to. A refused
  session gives way to the worker's newest one, and is replaced if it is the
  newest. A lease refused under the newest session is gone.
- `UNAVAILABLE`, `INTERNAL`, no answer within 5 seconds, and any other error that
  may pass are tried again with the same record.
- The wait ends with the lease. The lease is renewed for the first minute, then
  runs out, so a dropped job doesn't leave a held lease behind.
- An answer with `written_count` 0 means the run already has its outcome.
- The job is dropped, with no user code, no CompleteJob and one warning, when the
  lease is refused or ends, the run is cancelled or has its outcome, the worker
  isn't permitted to write, or the worker is stopping.
- A runtime that negotiated the capability and still refuses the record itself
  (`UNIMPLEMENTED`, `INVALID_ARGUMENT`, `OUT_OF_RANGE`) gets the job dropped too.
  User code never runs without a committed start under such a session.

Nothing runs these cases across the SDKs from a shared file.
Regression coverage: `worker::run_start_tests` here, which Python and TypeScript
workers get through the native binding; `run_start_test.go` in the Go SDK;
`test_run_start_order.py` and `run-start-order.test.ts` for what the Python and
TypeScript SDKs must send.
