---
bump: minor
---

## Upgrading
- Schema version 4 adds three SQL functions and touches no table, so it's safe to apply to a live queue. This release
  runs on version 3 (it starts and logs a warning naming `OxbowSchema.GetMigrations(3, 4)`), and 1.2 runs on version 4,
  so apply it before or after deploying. Switch SQL over to the functions once it's applied, and roll it back only after
  switching back. Its grants are empty: the runtime doesn't call the functions. Grant `EXECUTE` to the roles whose SQL
  does ([least privilege](docs/least-privilege.md#sql-functions)).
- `OxbowSchema.LatestVersion` is now 4. It's a constant, as is `GetMigrations`' default `toVersion`, so code compiled
  against 1.2 keeps 3 until rebuilt. EF Core migrations name their versions and are unaffected.
- A unique insert in your transaction that meets an available job now sends its queue's NOTIFY, as a new insert does.
  Concurrent duplicate inserts commit more slowly than before: in a durable Docker Desktop measurement, 8 writers went
  from about 5,800 to 3,800 duplicates/s and 32 from about 8,200 to 3,300; one writer is unchanged
  ([benchmarks](docs/benchmarks.md#reading-them)).
- The client's single-job cancel and retry lock the job's row `FOR NO KEY UPDATE` rather than `FOR UPDATE`, so they no
  longer wait for a step being recorded on it.

## Added
- `{prefix}job_insert`, `{prefix}job_cancel` and `{prefix}job_retry`: the client's `InsertAsync`, `CancelAsync` and
  `RetryAsync` for one job, as SQL functions in your schema and prefix, for SQL that enqueues or manages a job in its own
  transaction, such as a `SECURITY DEFINER` function. Each sends the client's notifications in the caller's transaction
  and runs with the caller's privileges, row-level security and triggers, with `search_path` pinned and `EXECUTE`
  revoked from `PUBLIC`. `job_insert` takes kind, args, max attempts, and optionally queue, priority, scheduled time,
  tags, metadata and partition key, and returns the id; it has no unique keys, sequences, batches or encryption. Cancel
  and retry say what they found (`waiting`, `running`, `finished`; `retried`, `running`, `waiting`, `duplicate`,
  `spent`) or NULL for no such job. See [transactional enqueue](docs/transactional-enqueue.md#from-sql) and
  [managing jobs](docs/managing-jobs.md#from-sql).

## Fixed
- A job a unique insert met as a duplicate no longer waits for the queue's poll (`FetchPollInterval`, 1 s) when a fetch
  ran while the insert was open. The insert locks that job's row until it commits, so the fetch skipped it, and its
  wake-up was spent. Inserts, periodic runs and batch callbacks that meet an available job now wake its queue.
- A job retried with `RetryAsync` or `RetryManyAsync` starts at once rather than at the queue's poll.
- `CancelAsync` and `RetryAsync` act on the job as it is once they hold its row. A retry that waited for a run to
  complete retries it, rather than returning the completed job untouched, and a cancel that waited reports the job
  completed rather than running.
- Retrying a job at 32767 attempts leaves it as it is instead of failing with a smallint overflow, and `RetryManyAsync`
  skips it without counting it.
