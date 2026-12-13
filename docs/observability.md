# Observability

## Tracing

`ActivitySource` named `Oxbow`:

| Span | Kind | Tags |
|---|---|---|
| `oxbow.insert` | Producer | `oxbow.jobs.count` |
| `oxbow.work` | Consumer | `oxbow.job.id`, `oxbow.job.kind`, `oxbow.job.queue`, `oxbow.job.attempt`, `oxbow.job.outcome`, `oxbow.job.retry_delay` |

A failed attempt that will be retried has outcome `errored` and `oxbow.job.retry_delay`: the seconds until its next
attempt, whether the retry policy, `GetNextRetry` or a `JobRetryException` chose it.

When an insert is traced, its `traceparent` is stored in the job's metadata, and the work span **links** to it. It's
a link rather than a parent because the work can happen hours later, on another node.

## Metrics

`Meter` named `Oxbow`:

| Instrument | Type | Tags |
|---|---|---|
| `oxbow.jobs.inserted` | counter | |
| `oxbow.jobs.attempts` | counter | `queue`, `kind`, `outcome` (`completed`, `errored`, `discarded`, `cancelled`, `snoozed`, `interrupted`) |
| `oxbow.job.duration` | histogram (s) | `queue`, `kind`, `outcome` |
| `oxbow.job.queue_wait` | histogram (s) | `queue`, `kind` |
| `oxbow.queue.depth` | gauge | `queue`, `state`; published by the leader only |

```csharp
builder.Services.AddOpenTelemetry()
    .WithTracing(t => t.AddSource("Oxbow"))
    .WithMetrics(m => m.AddMeter("Oxbow"));
```

## Status

`IOxbowProcessor`, registered by `AddOxbow`, says whether this process's processor is working, for a readiness check:

```csharp
public sealed class OxbowReadiness(IOxbowProcessor oxbow) : IHealthCheck
{
    public async Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        var status = await oxbow.GetStatusAsync(cancellationToken);
        if (status.Producers.FirstOrDefault(p => p.State != ProducerState.Running) is { } producer)
        {
            return HealthCheckResult.Unhealthy($"Queue '{producer.Queue}' is {producer.State}.", producer.Fault);
        }

        return status.Leader == LeaderPresence.Absent
            ? HealthCheckResult.Degraded("No leader: scheduled jobs, retries and periodic jobs wait.")
            : HealthCheckResult.Healthy();
    }
}
```

**Producers** are this process's own, one per configured queue, judged from memory:

| `ProducerState` | When |
|---|---|
| `Starting` | The host hasn't started (Oxbow launches once it has), or the producer hasn't yet recorded its queue's row, which it retries while the database refuses it. It fetches nothing until then. |
| `Running` | Fetching, or waiting for jobs. A paused queue's producer is still running. |
| `Stopped` | The host has been asked to stop (from `ApplicationStopping`, or Oxbow's own stop or disposal). Fetching ends once Oxbow's own stop begins; running jobs finish. |
| `Faulted` | Its fetch loop ended on an unexpected exception, in `Fault` and logged as critical. It doesn't restart; the jobs it was running still finish and still receive cancels. |

A queue's `{prefix}queue` row can't stand in for this: any producer of the queue refreshes it, so it stays fresh while
another replica works the queue.

**`Leader`** is shared: whether *some* node holds the [leader's lease](maintenance.md), so a healthy follower reads
`Present`, unlike `IsLeader`, which is this node's alone. `Absent` means no node holds it and none took it over within a
handoff, so scheduled jobs, retries, periodic jobs and maintenance wait. A lease that lapses is noticed once it expires
and a handoff has passed; one released cleanly, once a handoff has passed since the release. `Unknown` means this process can't judge yet: it
works no queue and has no periodic job, so it takes no part in the election, its processor hasn't launched, or it
launched less than a lease ago and no lease exists yet. The healthy path does no I/O: the elector knows the lease is
held, its own or (in database time) another's. Otherwise the lease is read from the database, so a replica whose
elector is failing or stopped still sees another's; if it can't be read, `GetStatusAsync` throws. The lease and
handoff timings stay Oxbow's.

## Logging

Logs go through `ILogger` under the `Oxbow` category: warnings for failed attempts, information for leadership changes
and rescues, errors for database failures.
