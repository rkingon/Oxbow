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

    private Task<TestApp> CreateAsync(string prefix, InsertGate? gate = null) =>
        TestApp.StartAsync(
            database,
            prefix,
            o =>
            {
                o.Queues["default"] = new QueueOptions { MaxWorkers = 3 };
                o.FetchPollInterval = TimeSpan.FromMinutes(10);
                o.FetchCooldown = TimeSpan.FromSeconds(2);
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
