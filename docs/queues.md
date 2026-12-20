# Queues

```csharp
services.AddOxbow(o =>
{
    o.Queues["default"] = new QueueOptions { MaxWorkers = 100 };
    o.Queues["email"] = new QueueOptions { MaxWorkers = 10 };
});

await oxbow.InsertAsync(new SendEmail(...), new InsertOptions { Queue = "email" });
```

- Each node works only the queues it configures, up to `MaxWorkers` jobs at a time per queue. Queues are how you route
  work: a node that shouldn't run some jobs doesn't run their queue.
- `ConcurrencyLimit` caps running jobs per key within a queue, per node or across nodes. See
  [concurrency limits](concurrency-limits.md).
- `RateLimit` and `PartitionRateLimit` cap job starts per period, for the queue or per key, across nodes. See
  [rate limiting](rate-limiting.md).
- A node with no queues is insert-only: it registers the client and runs nothing else.
- Within a queue, jobs run by priority (1 first), then `ScheduledAt`, then ID. Fetching uses
  `FOR UPDATE SKIP LOCKED`, so nodes never block each other or double-process a job.
- Inserts wake idle queues immediately through LISTEN/NOTIFY; every queue also polls every `FetchPollInterval`
  (1 second). Behind PgBouncer in transaction mode, set `PollOnly = true`.

## Pause and resume

```csharp
await oxbow.PauseQueueAsync("email");   // "*" pauses every queue
await oxbow.ResumeQueueAsync("email");
```

Pausing applies to every node: running jobs finish, no new ones start. It's stored in `{prefix}queue`, so a paused
queue stays paused across restarts and on nodes that start later. Nodes learn of a pause by notification; one whose
listener connection is down catches up when it reconnects, or within about 30 seconds by polling (2 with `PollOnly`).
A notification only prompts each node to read the queue's row before its next fetch, so whether a queue is paused is
whatever `paused_at` says, and the roles that may pause or resume it are the roles that may update its row. A
notification from any other role that can connect pauses or resumes nothing.
