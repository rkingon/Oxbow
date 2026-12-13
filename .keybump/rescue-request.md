---
bump: minor
---

## Upgrading
- A leader on 1.1 or earlier ignores rescue requests. A request stands until a 1.2 node leads, as long as its attempt is
  still running and unheard from. The database schema is unchanged.

## Added
- `IOxbowClient.RequestRescueAsync(id, attemptedAt, quietFor)` asks the leader's rescuer to rescue a running job now
  rather than after `RescueStuckJobsAfter`, for a job whose worker you know is gone. It's recorded only if the job is
  still running the attempt that started at `attemptedAt` and nothing has been heard from it for at least `quietFor`,
  so a request made from a stale view does nothing; a heartbeat or a new attempt voids it. The rescuer applies it on
  its next pass, deciding as for any stuck job (leave it running within its timeout, retry, discard or cancel). With
  no leader, the request waits for the next one. `JobRow.RescueRequestedAt` reads whether a request stands. Your own
  `IOxbowClient` implementations keep compiling: the method's default implementation throws `NotSupportedException`.
  See [managing jobs](docs/managing-jobs.md#rescuing-a-stuck-job).

## Fixed
- The rescuer applies a decision only to the attempt it was made for, and a cancel requested between its decision and
  its write now cancels the job instead of being overwritten by a retry or a discard.
