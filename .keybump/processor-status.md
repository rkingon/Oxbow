---
bump: minor
---

## Added
- `IOxbowProcessor.GetStatusAsync()`, registered by `AddOxbow`, for readiness checks: each of this process's producers
  as `Starting`, `Running`, `Stopped` (from the moment the host starts stopping) or `Faulted` (with the exception), and
  whether the fleet's leader is `Present`, `Absent` or `Unknown`. Unlike `IsLeader`, a healthy follower reads `Present`.
  The healthy path does no I/O, and the lease and handoff timings stay Oxbow's. See
  [observability](docs/observability.md#status).

## Fixed
- A producer whose fetch loop ends on an unexpected exception is logged as critical and no longer makes the host's stop
  throw before running jobs have drained. Its queue row's refresh stops with it, while the jobs it's still running keep
  receiving cancels until they finish.
