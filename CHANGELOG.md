# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses [Semantic Versioning](https://semver.org/).

## 1.3.0 (2026-12-28)

SQL can now insert, cancel and retry a job through functions Oxbow installs, wake-ups included, so a database function
that enqueues with its own rows no longer writes to the job table by hand. Two waits for the queue's poll are gone with
it: a job met as a duplicate by a unique insert, and a job retried.

**Upgrading:**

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

### Added
- `{prefix}job_insert`, `{prefix}job_cancel` and `{prefix}job_retry`: the client's `InsertAsync`, `CancelAsync` and
  `RetryAsync` for one job, as SQL functions in your schema and prefix, for SQL that enqueues or manages a job in its own
  transaction, such as a `SECURITY DEFINER` function. Each sends the client's notifications in the caller's transaction
  and runs with the caller's privileges, row-level security and triggers, with `search_path` pinned and `EXECUTE`
  revoked from `PUBLIC`. `job_insert` takes kind, args, max attempts, and optionally queue, priority, scheduled time,
  tags, metadata and partition key, and returns the id; it has no unique keys, sequences, batches or encryption. Cancel
  and retry say what they found (`waiting`, `running`, `finished`; `retried`, `running`, `waiting`, `duplicate`,
  `spent`) or NULL for no such job. See [transactional enqueue](docs/transactional-enqueue.md#from-sql) and
  [managing jobs](docs/managing-jobs.md#from-sql).

### Fixed
- A job a unique insert met as a duplicate no longer waits for the queue's poll (`FetchPollInterval`, 1 s) when a fetch
  ran while the insert was open. The insert locks that job's row until it commits, so the fetch skipped it, and its
  wake-up was spent. Inserts, periodic runs and batch callbacks that meet an available job now wake its queue.
- A job retried with `RetryAsync` or `RetryManyAsync` starts at once rather than at the queue's poll.
- `CancelAsync` and `RetryAsync` act on the job as it is once they hold its row. A retry that waited for a run to
  complete retries it, rather than returning the completed job untouched, and a cancel that waited reports the job
  completed rather than running.
- Retrying a job at 32767 attempts leaves it as it is instead of failing with a smallint overflow, and `RetryManyAsync`
  skips it without counting it.

## 1.2.2 (2026-12-28)

A committed insert wakes its queue, so a queued job no longer sometimes waits a second for the poll. Inserts in your
transaction always notify, and Oxbow's own transactions still coalesce, sending a trailing NOTIFY for any insert they
held back. The database schema is unchanged.

**Upgrading:**

- The database schema and the notifications Oxbow sends are unchanged, so 1.2 nodes run alongside this release.
- Every insert in your transaction now sends its wake-up NOTIFY. Postgres commits transactions that NOTIFY one at
  a time, so many concurrent inserting transactions commit more slowly than before; putting jobs in one transaction
  with `InsertManyAsync` avoids that ([benchmarks](docs/benchmarks.md#reading-them)). Inserts without a connection,
  in Oxbow's own transactions, still coalesce their NOTIFYs.

### Fixed
- A queued job starts at once rather than sometimes waiting for the queue's poll (`FetchPollInterval`, 1 s). A
  process sent at most one wake-up per queue per fetch cooldown, decided as each job was inserted rather than as it
  committed, so a job that committed after the queue's fetch, or right after a rolled-back insert, had no wake-up of
  its own. Inserts in your transaction (passed, ambient or EF Core) now always notify, and inserts in Oxbow's own
  transactions that are held back send a trailing NOTIFY once they commit. A job still waits for the poll if its
  wake-up can't be sent: on your connection without a transaction, the insert and its NOTIFY are two commands, so a
  crash or cancellation between them ([transactional enqueue](docs/transactional-enqueue.md)); in Oxbow's own
  transaction, a trailing NOTIFY that fails, or a process that exits before sending it.

## 1.2.1 (2026-12-20)

Control notifications are prompts, not commands: a cancel, pause or resume heard over LISTEN/NOTIFY makes a node read
the job's or queue's row and act on what it says, so only a role that can update those rows can cancel, pause or
resume. The database schema is unchanged.

**Upgrading:**

- The database schema and the notifications Oxbow sends are unchanged, so 1.2 nodes run alongside this release. A 1.2
  node still acts on a control notification's payload, so the protection below holds once every node that listens
  runs this release.

### Fixed
- A cancel, pause or resume notification no longer acts by itself. Postgres checks no permission on NOTIFY, so any role
  that could connect could cancel a running job or pause or resume a queue with one. A node now treats the
  notification only as a prompt: it reads the job's or queue's row and acts on what the row says
  (`cancel_attempted_at` for the attempt it's running; `paused_at`), so the roles that can cancel, pause or resume are
  the roles that can update those rows. A legitimate cancel, pause or resume behaves as before, normally after one indexed read.
  See [least privilege](docs/least-privilege.md).
- A cancel heard for a job mid-fetch applies only to the attempt it was requested for, so a node that later runs a
  retried attempt of that job no longer cancels it.
- A node that's shutting down keeps checking for cancels of the jobs it's draining, on notification, when its listener
  reconnects, and at the cancel poll's interval, rather than stopping its cancel poll as fetching stops.

## 1.2.0 (2026-12-13)

On-demand rescue of a stuck job: `IOxbowClient.RequestRescueAsync` asks the leader's rescuer to take a running job
whose worker is gone now, rather than after `RescueStuckJobsAfter`, tied to the attempt the caller saw and how long it
has been quiet. The database schema is unchanged.

**Upgrading:**

- A leader on 1.1 or earlier ignores rescue requests. A request stands until a 1.2 node leads, as long as its attempt is
  still running and unheard from. The database schema is unchanged.

### Added
- `IOxbowClient.RequestRescueAsync(id, attemptedAt, quietFor)` asks the leader's rescuer to rescue a running job now
  rather than after `RescueStuckJobsAfter`, for a job whose worker you know is gone. It's recorded only if the job is
  still running the attempt that started at `attemptedAt` and nothing has been heard from it for at least `quietFor`,
  so a request made from a stale view does nothing; a heartbeat or a new attempt voids it. The rescuer applies it on
  its next pass, deciding as for any stuck job (leave it running within its timeout, retry, discard or cancel). With
  no leader, the request waits for the next one. `JobRow.RescueRequestedAt` reads whether a request stands. Your own
  `IOxbowClient` implementations keep compiling: the method's default implementation throws `NotSupportedException`.
  See [managing jobs](docs/managing-jobs.md#rescuing-a-stuck-job).

### Fixed
- The rescuer applies a decision only to the attempt it was made for, and a cancel requested between its decision and
  its write now cancels the job instead of being overwritten by a retry or a discard.

## 1.1.0 (2026-12-13)

A status for readiness checks: whether this node's producers are running, and whether the fleet has a leader,
without the check reading Oxbow's tables or knowing its timings. The database schema is unchanged.

### Added
- `IOxbowProcessor.GetStatusAsync()`, registered by `AddOxbow`, for readiness checks: each of this process's producers
  as `Starting`, `Running`, `Stopped` (from the moment the host starts stopping) or `Faulted` (with the exception), and
  whether the fleet's leader is `Present`, `Absent` or `Unknown`. Unlike `IsLeader`, a healthy follower reads `Present`.
  The healthy path does no I/O, and the lease and handoff timings stay Oxbow's. See
  [observability](docs/observability.md#status).

### Fixed
- A producer whose fetch loop ends on an unexpected exception is logged as critical and no longer makes the host's stop
  throw before running jobs have drained. Its queue row's refresh stops with it, while the jobs it's still running keep
  receiving cancels until they finish.

## 1.0.1 (2026-12-12)

A fix to how a node starts: it processes nothing until the host has started, so a host refused as it starts has
fetched no job. The public API and database schema are unchanged.

**Upgrading:**

- A hosted service that waits, as the host starts, for a job to run on the same node now waits on its own host. Wait
  after `host.StartAsync()` returns, or from a background task an `ApplicationStarted` callback starts without
  waiting on it.

### Fixed
- A host whose start another hosted service refuses (by throwing from its `StartAsync` or `StartedAsync`) no longer
  fetches jobs, elects a leader or runs maintenance before it's disposed. Nodes still check the schema version as the
  host starts, and start processing once it has started.

## 1.0.0 (2026-12-06)

Oxbow 1.0. The code is the same as `1.0.0-rc.1`. From here, the public API and database schema follow Semantic
Versioning: a breaking change waits for 2.0. For changes since `0.2.0-alpha.5` and load-test limits, see
[1.0.0-rc.1](CHANGELOG.md#100-rc1).

**Upgrading:**

- Applications on `1.0.0-rc.1` can upgrade directly. The public API and database schema are unchanged.

## [1.0.0-rc.1]

First release candidate for Oxbow 1.0. Applications on `0.2.0-alpha.5` can upgrade directly.
The public API and database schema are unchanged. For earlier versions, apply the
[migrations and runtime grants](docs/migrations.md) through schema version 3 before deploying.

### Fixed

- A queue paused while a node's listener wasn't connected (as the node started, or while it reconnected) no longer
  keeps starting jobs on that node for up to 30 seconds. Nodes now read the pause only once they're listening, re-read
  it on every reconnect, and a pause notification is no longer overwritten by a database read that started before it.

### Load qualification

The latest eight-hour soak tested revision `3364be0`, which predates steps, attempt locks and the queue-pause fix.
At 1,200 offers/s with 12 producer connections, all 34,444,619 acknowledged jobs completed on their first attempt
and all 480 cohorts drained within 30 seconds. The producer skipped 115,381 offers before dispatch, and one
cohort reached 1.233 seconds p99 queue wait. Qualification at this rate remains open.
See the [per-minute results and run conditions](benchmarks/Oxbow.LoadTests/README.md#overnight-mac-soak-with-12-producer-connections).

## [0.2.0-alpha.5] - 2026-11-27

Steps and attempt locks for long-running jobs, and schema version 3. **Upgrade the schema before deploying:** apply
`OxbowSchema.GetMigrations(2, 3)` (or `AddOxbowSchema(version: 3)`, or `oxbow migrate`) and grant
`GetGrants(role, version: 3)`. Nodes on 0.2.0-alpha.4 keep working against version 3, so they can be rolled after it.

### Added

- Steps: `job.StepAsync(name, run)` records a step's result, and later executions of the job (after a failed attempt,
  a snooze, a rescue, a shutdown or `RetryAsync`) return it instead of running the step again, so a long job resumes
  where it was. At least once; the first result recorded wins; a known-superseded attempt can't run or replay a step;
  results of jobs with encrypted args are encrypted; kept with their job and deleted with it. Schema version 3 adds
  `oxbow_job_step`. See [docs/long-running-jobs.md](docs/long-running-jobs.md).
- `job.LockAttemptAsync(transaction)` locks the job's row in your transaction while this attempt is the one running,
  so your writes commit only as the current attempt's. Once the rescuer has taken the job, it fails the transaction and
  throws `JobAttemptSupersededException`. A worker that returns with the lock still held holds only its own outcome,
  or at shutdown leaves the job to the rescuer.
- `IJobArgsProtector.ProtectStepResult` and `UnprotectStepResult`, implemented by `Oxbow.DataProtection` under a purpose
  apart from args. A custom protector that doesn't implement them fails steps of encrypted kinds.
- `RecordingJobRuntime` in `Oxbow.Testing` records steps (`Steps`, seeded with `RecordStep`) and counts
  `AttemptLocks`. `IJobRuntime` gains `StepAsync` and `LockAttemptAsync`; runtimes that don't implement them throw
  `NotSupportedException` rather than skipping them.

### Changed

- Heartbeats and progress are skipped while the job's row is locked, rather than waiting for the lock, so a worker
  inside its own `LockAttemptAsync` transaction can't deadlock on them. A skipped heartbeat doesn't count toward the
  throttle.
- The rescuer skips a running job whose row is locked and takes it on a later pass, rather than waiting with its whole
  batch.

### Fixed

- Schema version 3 drops the GIN indexes on `oxbow_job.args` and `oxbow_job.metadata`. A GIN index keeps an entry for
  every distinct value it has ever indexed, so with per-job values (IDs in args; the output and heartbeat times Oxbow
  writes to metadata) each grew with every job inserted, not with the jobs kept, and only a `REINDEX` reclaimed them.
  At 1,200 jobs/s with five-minute retention they reached 204 MB and 166 MB in 38 minutes over about 370,000 live
  rows. `JobFilter.Metadata` is no longer index-assisted: narrow it with `States`, `Queues` or `Kinds`, or add your own
  index and own its `REINDEX`.
- A partition key with a deep backlog and some room left under its `ConcurrencyLimit` or `PartitionRateLimit` could
  fill a limited fetch's scan, so other keys' jobs behind it never started while workers sat free. Under a
  `PartitionRateLimit` the key's allowance refills between fetches, so this could last as long as its backlog. The
  fetch now scans on past keys that have had their room until it's full or the queue ends.
- Limited fetches turn off JIT for their transaction.

## [0.2.0-alpha.4] - 2026-11-26

Attempt-fenced completions. No schema change.

### Fixed

- A worker that finishes after rescue can no longer complete a replacement attempt or overwrite its output. Batched
  completions acknowledge only the attempt whose update was applied.
- Oxbow calls `GetNextRetry` while the worker and its scoped dependencies are alive. If the callback throws, execution
  and rescue use the configured retry policy, and a failed worker attempt retains its original error.
- A soft stop during worker scope disposal returns a cancelled attempt to the queue and refunds the attempt, including
  on the final attempt.

## [0.2.0-alpha.3] - 2026-11-26

Worker-chosen retry delays. No schema change.

### Added

- `JobRetryException(delay, message[, innerException])`: a worker fails the attempt and chooses when it's retried, such
  as from a `Retry-After`. The attempt counts and the error is recorded, as `{InnerType}: {message} ({inner message})`
  with the inner exception's stack trace when there is one; the next attempt is at exactly `now + delay`, ahead of
  `GetNextRetry` and `IRetryPolicy`.
  `WorkResult.RetryDelay` in `Oxbow.Testing` reports the delay. See [docs/retries.md](docs/retries.md).
- The `oxbow.work` span has `oxbow.job.retry_delay` when a failed attempt will be retried.

### Fixed

- A snooze too long to add to the current time (such as `TimeSpan.MaxValue`) left the job `running` until the rescuer
  retried it. It now waits until 9999-01-01.

## [0.2.0-alpha.2] - 2026-11-23

`Oxbow.Abstractions` and ambient transaction enlistment. No schema change.

### Added

- `Oxbow.Abstractions`: job args, workers, `IOxbowClient` and the read models in a package with no dependencies beyond
  the BCL, so domain and application projects can own their jobs without Npgsql. The types keep the `Oxbow`
  namespace, and `Oxbow` depends on the package and forwards them. See [docs/abstractions.md](docs/abstractions.md).
- Ambient transaction enlistment: register an `IOxbowTransactionAccessor` with `AddTransactionAccessor<T>()`, or
  `AddDbContextTransaction<TContext>()` from `Oxbow.EntityFrameworkCore`. `IOxbowClient` then becomes scoped, and its
  `InsertAsync`, `InsertManyAsync`, `InsertManyFastAsync` and `InsertBatchAsync` insert in the accessor's current
  transaction. `OxbowOptions.RequireAmbientTransaction` makes those inserts throw when there's no current transaction.
- `AddInsertMiddleware<T>(ServiceLifetime)`: scoped insert middleware, resolved from the inserting scope through the
  scoped client, or from a scope of its own otherwise.
- `IJobRuntime`, behind `Job<TArgs>.HeartbeatAsync` and `ReportProgressAsync`, with a `Job<TArgs>` constructor that
  takes one. `Oxbow.Testing` adds `RecordingJobRuntime`.
- `RecordingOxbowClient` in `Oxbow.Testing`: an in-memory `IOxbowClient` for unit testing code that enqueues. It runs
  insert middleware and records each job's kind, args, options and metadata.
- `JobInsertContext` and `JobInsertParams` have public constructors, for unit testing insert middleware.

### Changed

- **Breaking:** `IOxbowNpgsqlClient : IOxbowClient` in `Oxbow` now holds the members that need Npgsql or the runtime:
  the overloads taking an `NpgsqlConnection` and `NpgsqlTransaction`, and periodic-job management. Extension methods
  on `IOxbowClient` keep existing calls compiling. Code that implements or mocks `IOxbowClient` and set up those
  members must target `IOxbowNpgsqlClient` instead, and assemblies compiled against them need recompiling.
  `AddOxbow` registers both interfaces.

## [0.2.0-alpha.1] - 2026-11-23

Schema version 2 and the core roadmap. **Upgrade the schema before deploying**: see the first item under Changed.

### Added

- Args encryption at rest: mark a kind `[EncryptArgs]` or set `OxbowOptions.EncryptAllArgs`, and register a protector.
  The new `Oxbow.DataProtection` package's `AddArgsEncryption()` implements `IJobArgsProtector` on ASP.NET Core Data
  Protection. Encrypted args are stored as the JSON string `"oxbow:enc:v1:…"`; unique-by-args keys of encrypted kinds
  are an HMAC. `IJobArgsProtector.UnprotectArgs(row)` reads stored args, and `OxbowAssert.ArgsProtector` decrypts in
  assertions.
  See [docs/encryption.md](docs/encryption.md).
- Heartbeat and progress: `Job<TArgs>.HeartbeatAsync` and `ReportProgressAsync`, stored as `oxbow:heartbeat_at` and
  `oxbow:progress` in metadata and read through `JobRow.HeartbeatAt` and `JobRow.Progress`. The rescuer uses the later
  of `attempted_at` and the heartbeat, so a healthy long job isn't rescued, and an attempt that heartbeats is rescued
  once its heartbeats stop, even with no timeout. `WorkResult.Progress` in `Oxbow.Testing`.
- Batches: `IOxbowClient.InsertBatchAsync` inserts a group of jobs and its batch row in one statement (on your
  transaction, its own, or a `DbContext`'s), with `OnComplete` and `OnSuccess` callback jobs that the leader enqueues
  exactly once when the group finishes. `GetBatchAsync` reports progress, `JobRow.BatchId` and
  `JobFilter.BatchId` link jobs to their batch, and `OxbowOptions.BatchRetention` (24 hours) sets how long a finished
  batch is kept. The job cleaner keeps a batch's members while the batch exists.
- `CancelManyAsync`, `RetryManyAsync` and `DeleteManyAsync` on `IOxbowClient`: the single-job semantics applied to every
  job matching a `JobFilter`, in batches. Bulk retry skips jobs whose unique key another live job holds and reports
  them in `RetryManyResult`. Bulk cancel stops running jobs on every node with batched control NOTIFYs; nodes on
  0.1.0-alpha.3 pick those up at their cancel poll instead.
- `JobFilter`, now the base of `JobListQuery`, with `BatchId`, `Metadata` (JSON containment) and `Tags` (all of)
  filters for `ListAsync` and the bulk operations.
- Job output: `job.SetOutput(value)` records a result in `metadata.output` with the completion, read back with
  `JobRow.Output` and `JobRow.GetOutput<T>()`; capped at `JobRow.MaxOutputSize` (1 MiB). `WorkResult.Output` in
  `Oxbow.Testing`.
- Discard handlers: `AddDiscardHandler<T>()` registers an `IJobDiscardHandler`, called best-effort after a job is
  discarded or cancelled by its worker, a cancel request, the rescuer or the scheduler's unique-key check.
- Durable periodic jobs. Run times of every periodic job are persisted in `{prefix}periodic_job` (schema version 2), so
  a leader failover or restart neither skips nor repeats a run, and missed runs catch up once. Periodic jobs can be
  stored and managed at runtime: `IOxbowClient.CreatePeriodicJobAsync`, `UpsertPeriodicJobAsync`,
  `PausePeriodicJobAsync`, `ResumePeriodicJobAsync`, `DeletePeriodicJobAsync`, `GetPeriodicJobAsync` and
  `ListPeriodicJobsAsync` (paged).
  `AddPeriodicJob(name, …)` names a code-registered job; unnamed ones get a name derived from kind and schedule.
- Sequences: `InsertOptions.SequenceKey` or `[SequenceKey]` on args runs jobs with the same key one at a time, in
  insert order. A job that ran and ended discarded or cancelled halts its sequence until it's retried or deleted, unless
  `InsertOptions.SequenceContinueOn` says to move past it. `JobRow.SequenceKey` and `JobFilter.SequenceKey` read and
  target a sequence. Needs schema version 2 and this release on the leader.
- Concurrency limits: `QueueOptions.ConcurrencyLimit = new() { Global = 5, Local = 2 }` caps running jobs per
  partition key, across nodes and per node. The key comes from `InsertOptions.PartitionKey`, the args' defaults,
  `[PartitionKey]` properties, or insert middleware (`JobInsertParams.PartitionKey`). Over-limit jobs stay
  `available` without spending an attempt. The key is on `JobRow.PartitionKey`, and `JobFilter.PartitionKey` lists and
  bulk-manages one partition. Schema version 2 adds `{prefix}job.partition_key`.
- Rate limiting: `QueueOptions.RateLimit = new(1, TimeSpan.FromSeconds(1))` caps job starts per period across every
  node working the queue, with an optional `Burst`; `QueueOptions.PartitionRateLimit` does the same per partition key.
  Enforced at fetch with GCRA under the queue lock, on database time: jobs over the limit stay `available` without
  spending an attempt, and the producer wakes when the next start is due. Schema version 2 adds
  `{prefix}queue.rate_limit_tat` and `{prefix}rate_limit`. See [docs/rate-limiting.md](docs/rate-limiting.md).

### Changed

- Schema version 2. Apply `OxbowSchema.GetMigrations(1, 2)` (or `AddOxbowSchema(version: 2)`, or `oxbow migrate`) and
  grant `GetGrants(role, version: 2)` before deploying. The previous release keeps working against version 2.
- **Breaking (EF):** `AddOxbowSchema`, `RemoveOxbowSchema` and `GrantOxbowAccess` take a required `version`. A default
  of the latest version made existing migrations replay different SQL after a package upgrade. Pass `version: 1` in
  your existing Oxbow migration.
- Grants are versioned: `OxbowSchema.GetGrants(role, version)` returns the grants for the objects one version adds.
  `GetGrants(role)` still returns the full set.
- `runOnStart` on periodic jobs enqueues the first run only, when the job has no persisted state yet. It no longer runs
  on every start or change of leader. Periodic runs carry `oxbow:periodic_job` in their metadata.
- `JobListQuery` derives from `JobFilter`, which now declares `States`, `Queues` and `Kinds`. Source compatible;
  recompile code built against an earlier release.

## [0.1.0-alpha.3] - 2026-11-23

### Fixed

- `StopAsync` on Oxbow's hosted service no longer throws `ObjectDisposedException` when called after the host is
  disposed; it's idempotent, and disposing a never-stopped host cancels Oxbow's loops.

## [0.1.0-alpha.2] - 2026-11-22

### Added

- `Oxbow.EntityFrameworkCore`: `InsertAsync(DbContext, …)` and `InsertManyAsync(DbContext, …)` in the context's
  current transaction (throws without one), and `AddOxbowSchema`, `RemoveOxbowSchema` and `GrantOxbowAccess` for EF
  migrations.
- `Oxbow.Testing`: `OxbowAssert` (inserted / not inserted, inside the test's transaction) and `WorkerHarness`, which runs
  a worker inline with its middleware and timeout, without a database.
- `Oxbow.Cli`: the `oxbow` dotnet tool, with `sql`, `grants` and `migrate`.
- `IOxbowClient.InsertManyFastAsync`: bulk insert with binary COPY, returning a count (no unique jobs).
- `Job<TArgs>` and `JobContext` have public constructors, for unit testing workers and middleware.

### Changed

- Attempt outcomes are written in batches (River's batch completer) instead of one round trip per job.
- Inserts send at most one wake-up NOTIFY per queue per fetch cooldown.

## [0.1.0-alpha.1] - 2026-11-22

First preview of the core `Oxbow` package.

### Added

- Schema version 1 as embedded SQL (`OxbowSchema.GetMigrations`, `OxbowSchema.GetGrants`), with configurable schema
  and object prefix.
- Transactional insert on the caller's `NpgsqlConnection` and `NpgsqlTransaction`; `InsertManyAsync` in one statement.
- Typed jobs (`IJobArgs`, `[JobKind]`), DI-scoped workers (`IWorker<TArgs>`), System.Text.Json args.
- Retries with River's backoff and an errors history; `JobSnoozeException`, `JobCancelException`; per-job timeouts.
- Cancellation of queued jobs and of running jobs across nodes (LISTEN/NOTIFY, with polling fallback).
- Unique jobs by args, period, queue and state, enforced by a unique index.
- Scheduled jobs, periodic jobs (interval or cron), named queues with per-queue concurrency, pause and resume.
- Leader election with scheduler, rescuer, job cleaner and queue cleaner.
- Insert and work middleware; `ActivitySource` and `Meter` named `Oxbow`.
- Graceful shutdown that returns interrupted jobs to `available` without spending an attempt.
