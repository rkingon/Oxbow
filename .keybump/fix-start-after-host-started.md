---
bump: patch
---

## Upgrading
- A hosted service that waits, as the host starts, for a job to run on the same node now waits on its own host. Wait
  after `host.StartAsync()` returns, or from a background task an `ApplicationStarted` callback starts without
  waiting on it.

## Fixed
- A host whose start another hosted service refuses (by throwing from its `StartAsync` or `StartedAsync`) no longer
  fetches jobs, elects a leader or runs maintenance before it's disposed. Nodes still check the schema version as the
  host starts, and start processing once it has started.
