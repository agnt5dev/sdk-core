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
- `FAILED_PRECONDITION` therefore says that the lease is no longer this worker's,
  and the worker drops the job at once. A runtime that is only behind on a lease,
  such as a new leader that hasn't read the assignment yet, must answer
  `UNAVAILABLE`, which the worker tries again.
- The exception is a `FAILED_PRECONDITION` about the partition, such as "not
  partition owner" or "segment sealed", which the runtime answers while the
  partition changes leader. It is tried again.
- `UNAVAILABLE`, `INTERNAL`, no answer within 5 seconds, and any other error that
  may pass are tried again with the same record.
- The wait ends with the lease. The lease is renewed for the first minute, then
  runs out, so a dropped job doesn't leave a held lease behind.
- An answer with `written_count` 0 means the run already has its outcome, and
  nothing else. A runtime that offers the capability must write a repeat to the
  run's history again and count it, not answer it as a duplicate with 0: a worker
  whose first answer was lost would take that for an ended run and drop the job.
- The job is dropped, with no user code, no CompleteJob and one warning, when the
  lease is refused or ends, the run is cancelled or has its outcome, the worker
  isn't permitted to write, or the runtime answers `UNIMPLEMENTED`.
- A start that the runtime will never take (`INVALID_ARGUMENT`, `OUT_OF_RANGE`),
  such as one over the record limit, fails the run. So does a
  `RESOURCE_EXHAUSTED` whose text says "larger than max", which is how gRPC
  reports a message over its size limit. No user code runs, and
  CompleteJob reports a final failure with the code `RUN_START_REFUSED` and the
  runtime's reason. The runtime must take that CompleteJob for a lease with no
  start.
- User code never runs without a committed start under such a session.

## When the worker stops

A start that is on the journal counts as a try of the run. So a stopping worker
must not drop a job whose start is there, or may be.

- A try may be on the journal while it has no answer, and after any error that
  doesn't say the runtime turned it down. That includes `UNAVAILABLE`, which a
  broken connection reports too. `FAILED_PRECONDITION`, `PERMISSION_DENIED`,
  `UNAUTHENTICATED` and `RESOURCE_EXHAUSTED` say that nothing was written, except
  when they are about the partition.
- If a try may be on the journal, the worker goes on as if it weren't stopping:
  it waits for the answer, sends the same record again if it must, and runs the
  job once the start is committed.
- If every try was turned down, or none was sent, it drops the job and sends
  nothing more.
- A cancel, a lost lease or the lease's end still ends the wait at once.
- The wait and the run after it share the worker's 25 seconds to drain. What is
  left after that is cancelled.

The SDKs differ in what happens to a job that was running before the stop, as
they did without this capability. Python and TypeScript workers let it finish
within the same 25 seconds. A Go worker cancels it at once, and drains only the
jobs whose start was under way.

## Tests

Nothing runs these cases across the SDKs from a shared file.
Regression coverage: `worker::run_start_tests` here, which Python and TypeScript
workers get through the native binding; `run_start_test.go` in the Go SDK;
`test_run_start_order.py` and `run-start-order.test.ts` for what the Python and
TypeScript SDKs must send.
