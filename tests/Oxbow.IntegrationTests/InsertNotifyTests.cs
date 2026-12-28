using Microsoft.Extensions.DependencyInjection;

namespace Oxbow.IntegrationTests;

/// <summary>
/// An insert must wake its queue whenever it commits. Each test's poll interval is far longer than it waits for a job,
/// and its fetch cooldown long enough that the inserts it compares fall inside one.
/// </summary>
public sealed class InsertNotifyTests(PostgresFixture database)
{
    [Fact]
    public async Task A_job_committed_in_a_callers_transaction_after_the_queue_fetched_starts_without_the_poll()
    {
        var prefix = await database.CreateSchemaAsync();
        await using var app = await CreateAsync(prefix);

        // Inserted before the host listens, so the startup fetch takes A and no wake-up is left pending.
        var a = await app.Client.InsertAsync(new BlockArgs());
        await using var connection = await app.DataSource.OpenConnectionAsync();
        await using var transaction = await connection.BeginTransactionAsync();
        var b = await app.Client.InsertAsync(connection, transaction, new RecordArgs("b"));

        await app.Host.StartAsync();
        await app.Recorder.WaitStartedAsync(a.Job.Id);
        await transaction.CommitAsync();

        await app.Recorder.WaitStartedAsync(b.Job.Id);
    }

    [Fact]
    public async Task A_job_whose_own_transaction_commits_after_the_queue_fetched_starts_without_the_poll()
    {
        var prefix = await database.CreateSchemaAsync();
        var gate = new InsertGate();
        await using var app = await CreateAsync(prefix, gate);

        var a = await app.Client.InsertAsync(new BlockArgs());
        var b = app.Client.InsertAsync(new RecordArgs("b"), new InsertOptions { Tags = [InsertGate.Hold] });
        await gate.Inserted.Task.WaitAsync(TimeSpan.FromSeconds(15));

        await app.Host.StartAsync();
        await app.Recorder.WaitStartedAsync(a.Job.Id);
        gate.Release.SetResult();

        await app.Recorder.WaitStartedAsync((await b).Job.Id);
    }

    [Fact]
    public async Task A_job_committed_right_after_a_rolled_back_insert_starts_without_the_poll()
    {
        var prefix = await database.CreateSchemaAsync();
        await using var app = await CreateAsync(prefix, new InsertGate());

        // Inserted by another client, so this one's wake-ups start fresh, and before the host listens. Once the
        // startup fetch has taken it, no wake-up is pending.
        long held;
        await using (var other = await CreateAsync(prefix))
        {
            held = (await other.Client.InsertAsync(new BlockArgs())).Job.Id;
        }

        await app.Host.StartAsync();
        await app.Recorder.WaitStartedAsync(held);

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            app.Client.InsertAsync(new RecordArgs("rolled back"), new InsertOptions { Tags = [InsertGate.RollBack] }));
        var committed = await app.Client.InsertAsync(new RecordArgs("committed"));

        await app.Recorder.WaitStartedAsync(committed.Job.Id);
    }

    // A unique insert that meets an available job locks that job's row until it commits, and a fetch meanwhile (SKIP
    // LOCKED) passes it over. The job's own wake-up is spent, so the duplicate's commit must wake its queue.
    [Fact]
    public async Task A_duplicate_committed_after_a_fetch_skipped_its_job_wakes_that_jobs_queue()
    {
        var prefix = await database.CreateSchemaAsync();
        await using var app = await CreateDuplicateAppAsync(prefix);
        await using var listener = await Listener.StartAsync(database, prefix);
        var (existing, sentinel) = await SeedDuplicateAsync(app);
        await listener.CollectAsync();

        await using var connection = await app.DataSource.OpenConnectionAsync();
        await using var transaction = await connection.BeginTransactionAsync();
        // Not unique by queue, so it meets the job in "a" whatever queue it asks for.
        var duplicate = await app.Client.InsertAsync(connection, transaction, new RecordArgs("unique"), UniqueIn("b"));
        Assert.True(duplicate.UniqueSkippedAsDuplicate);

        await app.Host.StartAsync();
        await app.Recorder.WaitStartedAsync(sentinel);
        await transaction.CommitAsync();

        await app.Recorder.WaitStartedAsync(existing);
        Assert.Equal(new[] { "a" }, listener.Wakes(await listener.CollectAsync()));
    }

    [Fact]
    public async Task A_periodic_run_that_met_a_job_a_fetch_skipped_wakes_that_jobs_queue()
    {
        var prefix = await database.CreateSchemaAsync();
        await using var app = await CreateDuplicateAppAsync(prefix, o =>
            o.AddPeriodicJob(PeriodicSchedule.Every(TimeSpan.FromHours(1)), () => new RecordArgs("unique"), UniqueIn("a"), runOnStart: true));
        var (existing, sentinel) = await SeedDuplicateAsync(app);

        // Holds the job's row as the periodic run's insert would, so the startup fetch passes it over; the run then waits
        // on it and meets the job once it's released, which wakes nothing.
        await using var holder = new Npgsql.NpgsqlConnection(database.OwnerConnectionString);
        await holder.OpenAsync();
        await using (var transaction = await holder.BeginTransactionAsync())
        {
            await using (var hold = new Npgsql.NpgsqlCommand($"SELECT 1 FROM public.{prefix}job WHERE id = {existing} FOR UPDATE", holder, transaction))
            {
                await hold.ExecuteNonQueryAsync();
            }

            await app.Host.StartAsync();
            await app.Recorder.WaitStartedAsync(sentinel);
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15));
            while (await database.ScalarAsOwnerAsync<long>(
                $"SELECT count(*) FROM pg_stat_activity WHERE {holder.ProcessID} = ANY(pg_blocking_pids(pid))") == 0)
            {
                await Task.Delay(20, timeout.Token);
            }

            await transaction.RollbackAsync();
        }

        await app.Recorder.WaitStartedAsync(existing);
    }

    [Fact]
    public async Task A_batch_callback_that_met_an_available_job_wakes_its_queue()
    {
        var prefix = await database.CreateSchemaAsync();
        await using var app = await TestApp.StartAsync(database, prefix, o => o.Queues["other"] = new QueueOptions(), start: false);
        await using var listener = await Listener.StartAsync(database, prefix);
        long existing;
        long batch;
        await using (var connection = await app.DataSource.OpenConnectionAsync())
        await using (var transaction = await connection.BeginTransactionAsync())
        {
            existing = (await app.Client.InsertAsync(connection, transaction, new RecordArgs("unique"), UniqueIn("a"))).Job.Id;
            batch = (await app.Client.InsertBatchAsync(connection, transaction, [], new BatchOptions
            {
                OnComplete = new BatchCallback(new RecordArgs("unique"), UniqueIn("a")),
            })).BatchId;
            await transaction.CommitAsync();
        }

        await listener.CollectAsync();
        await app.Host.StartAsync();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        while ((await app.Client.GetBatchAsync(batch))!.FinalizedAt is null)
        {
            await Task.Delay(50, timeout.Token);
        }

        Assert.Equal(existing, (await app.Client.GetBatchAsync(batch))!.OnCompleteJobId);

        // Sent after the finish commits, so it may not have been yet.
        await listener.WaitForWakeAsync("a");
    }

    private static InsertOptions UniqueIn(string queue) => new() { Queue = queue, Unique = new UniqueOptions { ByArgs = true } };

    private Task<TestApp> CreateDuplicateAppAsync(string prefix, Action<OxbowOptions>? configure = null) =>
        TestApp.StartAsync(
            database,
            prefix,
            o =>
            {
                o.Queues["a"] = new QueueOptions { MaxWorkers = 3 };
                o.FetchPollInterval = TimeSpan.FromMinutes(10);
                configure?.Invoke(o);
            },
            b => b.AddWorker<BlockArgs, BlockWorker>().AddWorker<RecordArgs, RecordWorker>(),
            start: false);

    /// <summary>
    /// An available unique job and a sentinel that blocks, in one transaction committed before the host listens, so
    /// neither leaves a wake-up pending: the sentinel starting shows the queue fetched, and nothing else wakes it.
    /// </summary>
    private static async Task<(long Existing, long Sentinel)> SeedDuplicateAsync(TestApp app)
    {
        await using var connection = await app.DataSource.OpenConnectionAsync();
        await using var transaction = await connection.BeginTransactionAsync();
        var seeded = await app.Client.InsertManyAsync(connection, transaction,
        [
            new InsertManyItem(new RecordArgs("unique"), UniqueIn("a")),
            new InsertManyItem(new BlockArgs(), new InsertOptions { Queue = "a" }),
        ]);
        await transaction.CommitAsync();
        return (seeded[0].Job.Id, seeded[1].Job.Id);
    }

    private Task<TestApp> CreateAsync(string prefix, InsertGate? gate = null) =>
        TestApp.StartAsync(
            database,
            prefix,
            o =>
            {
                o.Queues["default"] = new QueueOptions { MaxWorkers = 3 };
                o.FetchPollInterval = TimeSpan.FromMinutes(10);
                o.FetchCooldown = TimeSpan.FromSeconds(5);
            },
            b =>
            {
                b.AddWorker<BlockArgs, BlockWorker>().AddWorker<RecordArgs, RecordWorker>();
                if (gate is not null)
                {
                    b.Services.AddSingleton(gate);
                    b.AddInsertMiddleware<InsertGateMiddleware>();
                }
            },
            start: false);

    private sealed class InsertGate
    {
        public const string Hold = "hold";
        public const string RollBack = "roll-back";

        public TaskCompletionSource Inserted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    /// <summary>Runs after the insert and its NOTIFY, before Oxbow commits its own transaction.</summary>
    private sealed class InsertGateMiddleware(InsertGate gate) : IJobInsertMiddleware
    {
        public async Task<IReadOnlyList<InsertResult>> InvokeAsync(JobInsertContext context, JobInsertDelegate next)
        {
            var results = await next(context);
            if (context.Jobs.Any(j => j.Tags.Contains(InsertGate.Hold)))
            {
                gate.Inserted.SetResult();
                await gate.Release.Task;
            }

            if (context.Jobs.Any(j => j.Tags.Contains(InsertGate.RollBack)))
            {
                throw new InvalidOperationException("Rolled back.");
            }

            return results;
        }
    }
}
