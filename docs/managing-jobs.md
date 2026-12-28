# Managing jobs

`IOxbowClient` acts on one job by ID or on every job matching a `JobFilter`.

| One job | Many jobs |
|---|---|
| `GetAsync(id)` | `ListAsync(JobListQuery)` |
| `CancelAsync(id)` | `CancelManyAsync(JobFilter)` |
| `RetryAsync(id)` | `RetryManyAsync(JobFilter)` |
| `DeleteAsync(id)` | `DeleteManyAsync(JobFilter)` |
| `RequestRescueAsync(id, attemptedAt, quietFor)` | |

## Filters

```csharp
var acme = new JobFilter
{
    Metadata = new JsonObject { ["tenant"] = "acme" },
    States = [JobState.Available, JobState.Scheduled, JobState.Retryable, JobState.Running],
};
```

| Filter | Matches |
|---|---|
| `States`, `Queues`, `Kinds` | Any of the values. |
| `BatchId` | Members of a [batch](batches.md). |
| `PartitionKey` | Jobs with that [partition key](concurrency-limits.md). |
| `Metadata` | Jobs whose metadata contains the object (`@>`): `{"tenant": "acme"}` matches any job with that key and value, and nested objects match the same way. Not indexed: combine it with `States`, `Queues` or `Kinds` to narrow the scan, or see [Indexing metadata filters](#indexing-metadata-filters). |
| `Tags` | Jobs carrying all of the tags. |

Filters combine with AND, and unset ones match everything. `JobListQuery` is a `JobFilter` with paging (`Limit`,
`Cursor`, `Descending`). Bulk operations reject a `JobListQuery`: they act on every match, not a page, so "delete what I
see" must not quietly delete everything. Pass a `JobFilter`.

### Indexing metadata filters

Oxbow doesn't index `metadata`. A GIN index keeps an entry for every distinct value it has ever indexed, and the
output and heartbeat times Oxbow writes there differ per job, so such an index grows with every job inserted rather
than with the jobs kept. If metadata-only filters on a large table are too slow for you, add one and rebuild it on a
schedule:

```sql
CREATE INDEX CONCURRENTLY app_job_metadata_idx ON public.oxbow_job USING gin (metadata jsonb_path_ops);
-- Periodically, as the table owner:
REINDEX INDEX CONCURRENTLY app_job_metadata_idx;
```

`jsonb_path_ops` serves `@>`, the only operator the filter uses, at about half the size of the default operator class.
Don't name it `oxbow_job_metadata_idx`: rolling schema version 3 back recreates an index with that name, and applying it
again drops it.

## Bulk operations

```csharp
var cancel = await oxbow.CancelManyAsync(acme);   // (Cancelled, CancelRequested)
var retry = await oxbow.RetryManyAsync(new JobFilter { States = [JobState.Discarded], Kinds = ["send_invoice"] });
var deleted = await oxbow.DeleteManyAsync(new JobFilter { Tags = ["import-2026-11"] });
```

Each job is treated as the single-job method would treat it: see [cancellation](cancellation.md); retry never touches a
running job, wakes the queues it makes jobs available in, and gives a job out of attempts one more; delete never touches
a running job. One difference: a retry that
would take a unique key another live job holds skips that job, where `RetryAsync` throws, and counts it in
`RetryManyResult.SkippedUniqueConflicts`.

- **Guard.** A filter that matches every job is rejected with `ArgumentException`. Set `All = true` to mean it.
- **Batches.** Jobs are processed 1,000 at a time in ID order, one statement per batch, each committed on its own. No
  transaction holds locks on the whole set, and producers' fetches skip a batch's locked rows rather than wait. If the
  operation fails or is cancelled part-way, earlier batches stay done; running it again is safe.
- **Concurrent inserts.** An operation only considers jobs up to the highest ID when it started, so a stream of
  matching inserts can't keep it running. Jobs inserted while it runs may or may not be included.
- **Results.** Counts, not rows, since a set can be millions of jobs: `CancelManyResult`, `RetryManyResult` and a
  `long` for deletes. List with the same filters to see the jobs.

## Rescuing a stuck job

`RetryAsync` leaves a running job alone, and the [rescuer](maintenance.md#the-rescuer) only takes a job that has gone
unheard from for `RescueStuckJobsAfter` (1 h). When you know sooner that a job's worker is gone, ask for a rescue:

```csharp
var job = await oxbow.GetAsync(id);
if (job is { State: JobState.Running, AttemptedAt: { } attemptedAt })
{
    job = await oxbow.RequestRescueAsync(id, attemptedAt, quietFor: TimeSpan.FromMinutes(5));
    var requested = job is { State: JobState.Running, RescueRequestedAt: not null } && job.AttemptedAt == attemptedAt;
}
```

- **Tied to what you saw.** The request is recorded only if the job is still running the attempt that started at
  `attemptedAt`, and nothing has been heard from it (its start or a heartbeat) for at least `quietFor`. Otherwise the
  job comes back unchanged, so a request made from a stale view does nothing. `attemptedAt` is compared at Postgres's
  microsecond precision; pass `JobRow.AttemptedAt` as read. A missing job returns `null`.
- **Applied by the leader.** On its next pass (`RescuerInterval`, nominally 30 s), the leader's rescuer rescues the job
  if both still hold, deciding as it does for any stuck job: it may leave it running (its worker's timeout hasn't
  elapsed, or it has none and never heartbeated), retry it, discard it when out of attempts, or cancel it if a cancel
  was requested. The attempt's error reads "Stuck job rescued by Oxbow's rescuer on request."
- **Voided by a sign of life.** A heartbeat or a new attempt voids the request for good. Asking again replaces it.
- **Reading it back.** `JobRow.RescueRequestedAt` is set while a request stands: the job is running the attempt it was
  made for and hasn't been heard from since. Compare `AttemptedAt` with yours too: a job already on a later attempt may
  carry a request made for that one.
- **With no leader** the request is recorded and the job returned still running; whichever node next leads applies it,
  if it still stands. `IOxbowProcessor.GetStatusAsync()` on a node that runs queues reports whether there's a leader; a
  process with no queues reads `Unknown`. A leader on a release before 1.2 ignores requests.
- **Quiet time is all it goes by.** Oxbow doesn't record which process holds an attempt, so "stuck" means "unheard from".
  Heartbeats are [throttled](workers.md#heartbeat-and-progress) and skipped while the row is locked, so a healthy job
  that heartbeats less often than `quietFor` can be rescued while it runs; its outcome is then refused as superseded.
  Choose a `quietFor` well above the job's heartbeat cadence.
- **Locks.** The request waits for a lock on the job's row, such as an attempt's
  [`LockAttemptAsync`](long-running-jobs.md#superseded-attempts) transaction. Don't await it from inside that
  transaction.

## From SQL

Schema version 4 installs the single-job cancel and retry as SQL functions, for SQL that manages a job in its own
transaction, typically a `SECURITY DEFINER` function that decides whether its caller may and then acts. Each locks the
job's row (`FOR NO KEY UPDATE`; a row the caller already holds is fine), changes it as the client's method does, sends
the client's notifications in the caller's transaction, delivered when it commits, and says what it found:

| `{prefix}job_cancel(job_id bigint)` | |
|---|---|
| `'waiting'` | It wasn't running: it's cancelled now. |
| `'running'` | Its cancel is requested, and the producer working it cancels the attempt, as from `CancelAsync`. |
| `'finished'` | Already cancelled, completed or discarded: left as it was, nothing sent. |
| `NULL` | No such job, or a `BEFORE UPDATE` trigger skipped the change. |

| `{prefix}job_retry(job_id bigint)` | |
|---|---|
| `'retried'` | Available now, with one more attempt if it was out of them, and its queue woken. A sequence job that had ended rejoins its sequence. |
| `'running'` | Running: left alone. |
| `'waiting'` | Already available and due: left alone, but its queue woken, since it's locked until the caller commits. |
| `'duplicate'` | Another live job holds its unique key: left as it was, where `RetryAsync` throws. |
| `'spent'` | At 32767 attempts, the most the column holds: left as it was. |
| `NULL` | No such job, or a `BEFORE UPDATE` trigger skipped the change. |

```sql
CREATE FUNCTION app.cancel_order_charge(p_order bigint) RETURNS text
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE job bigint;
BEGIN
    SELECT charge_job_id INTO job FROM app.orders WHERE id = p_order AND customer_id = app.current_customer() FOR UPDATE;
    IF job IS NULL THEN
        RETURN NULL;
    END IF;
    RETURN public.oxbow_job_cancel(job);
END $$;
```

A trigger's changes hold: the queue woken is the one stored. They run with the caller's privileges and row-level
security, as `job_insert` does
([least privilege](least-privilege.md#sql-functions)). A job cancelled or retried in a sequence asks the leader to
promote its sequence once the transaction commits, where `CancelAsync` and `RetryAsync` promote it themselves.
