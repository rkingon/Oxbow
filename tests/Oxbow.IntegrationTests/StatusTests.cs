using System.Diagnostics;
using Microsoft.Extensions.Hosting;
using Npgsql;
using Oxbow.Processing;

namespace Oxbow.IntegrationTests;

public sealed class StatusTests(PostgresFixture database)
{
    [Fact]
    public async Task A_healthy_follower_reads_its_producers_running_and_the_leader_present()
    {
        var prefix = await database.CreateSchemaAsync();
        await using var a = await TestApp.StartAsync(database, prefix, Queue);
        await using var b = await TestApp.StartAsync(database, prefix, Queue);
        await WaitUntilAsync(() => OxbowOf(a).Elector!.IsLeader || OxbowOf(b).Elector!.IsLeader);
        var follower = OxbowOf(a).Elector!.IsLeader ? b : a;

        await WaitUntilAsync(async () => await StatusAsync(follower) is { Leader: LeaderPresence.Present } status
            && status.Producers.Single() == new ProducerStatus("default", ProducerState.Running));
        Assert.False(OxbowOf(follower).Elector!.IsLeader);
    }

    [Fact]
    public async Task A_stopped_producer_reads_stopped_while_another_replica_keeps_the_queue_fresh()
    {
        var prefix = await database.CreateSchemaAsync();
        var a = await TestApp.StartAsync(database, prefix, Queue, r => r.AddWorker<BlockArgs, BlockWorker>(), shutdownTimeout: TimeSpan.FromSeconds(5));
        using var host = a.Host;
        await WaitUntilAsync(async () => (await StatusAsync(a)).Producers.Single().State == ProducerState.Running);
        var held = await a.Client.InsertAsync(new BlockArgs());
        await a.Recorder.WaitStartedAsync(held.Job.Id);

        var stopping = a.Host.StopAsync();
        await WaitUntilAsync(async () => (await StatusAsync(a)).Producers.Single().State == ProducerState.Stopped);
        Assert.False(stopping.IsCompleted, "the held job drains until the shutdown deadline");
        await stopping;

        await database.ExecuteAsOwnerAsync($"UPDATE public.{prefix}queue SET updated_at = now() - interval '1 hour'");
        await using var b = await TestApp.StartAsync(database, prefix, Queue);
        await WaitUntilAsync(async () => await database.ScalarAsOwnerAsync<bool>(
            $"SELECT updated_at > now() - interval '1 minute' FROM public.{prefix}queue WHERE name = 'default'"));

        await WaitUntilAsync(async () => (await StatusAsync(b)).Producers.Single().State == ProducerState.Running);
        Assert.Equal(ProducerState.Stopped, (await StatusAsync(a)).Producers.Single().State);
    }

    [Fact]
    public async Task A_producer_that_faults_reads_faulted_and_stops_polling()
    {
        var prefix = await database.CreateSchemaAsync();
        var clock = new FailingClock();
        await using var app = await TestApp.StartAsync(database, prefix, Queue, r => r.Services.AddSingleton<TimeProvider>(clock));
        await WaitUntilAsync(async () => (await StatusAsync(app)).Producers.Single().State == ProducerState.Running);

        clock.Failing = true;
        await WaitUntilAsync(async () => (await StatusAsync(app)).Producers.Single().State == ProducerState.Faulted);
        clock.Failing = false;

        var status = (await StatusAsync(app)).Producers.Single();
        Assert.Same(FailingClock.Failure, status.Fault);
        await WaitUntilAsync(() => OxbowOf(app).Producers["default"].Polls.IsCompleted);
        await app.Host.StopAsync();
        Assert.Equal(ProducerState.Faulted, (await StatusAsync(app)).Producers.Single().State);
    }

    [Fact]
    public async Task A_faulted_producer_still_delivers_cancels_to_the_jobs_it_runs()
    {
        var prefix = await database.CreateSchemaAsync();
        var clock = new FailingClock();
        await using var app = await TestApp.StartAsync(database, prefix, o =>
        {
            Queue(o);
            o.PollOnly = true;
        }, r =>
        {
            r.AddWorker<BlockArgs, BlockWorker>();
            r.Services.AddSingleton<TimeProvider>(clock);
        });
        var held = await app.Client.InsertAsync(new BlockArgs());
        await app.Recorder.WaitStartedAsync(held.Job.Id);

        clock.Failing = true;
        await WaitUntilAsync(async () => (await StatusAsync(app)).Producers.Single().State == ProducerState.Faulted);
        clock.Failing = false;
        Assert.False(OxbowOf(app).Producers["default"].Polls.IsCompleted);

        await app.Client.CancelAsync(held.Job.Id);
        await app.WaitForStateAsync(held.Job.Id, JobState.Cancelled);
        await WaitUntilAsync(() => OxbowOf(app).Producers["default"].Polls.IsCompleted);
    }

    [Fact]
    public async Task A_producer_whose_queue_is_refused_stays_starting_until_it_is_recorded()
    {
        var prefix = await database.CreateSchemaAsync();
        await database.ExecuteSerializedAsOwnerAsync($"REVOKE INSERT ON public.{prefix}queue FROM {PostgresFixture.AppRole}");
        await using var app = await TestApp.StartAsync(database, prefix, Queue);

        await Task.Delay(TimeSpan.FromSeconds(1.5));
        Assert.Equal(ProducerState.Starting, (await StatusAsync(app)).Producers.Single().State);

        await database.ExecuteSerializedAsOwnerAsync($"GRANT INSERT ON public.{prefix}queue TO {PostgresFixture.AppRole}");
        await WaitUntilAsync(async () => (await StatusAsync(app)).Producers.Single().State == ProducerState.Running, TimeSpan.FromSeconds(30));
    }

    [Fact]
    public async Task Losing_the_shared_leader_reads_absent_on_every_replica_until_one_is_elected()
    {
        var prefix = await database.CreateSchemaAsync();
        await using var a = await TestApp.StartAsync(database, prefix, Queue);
        await using var b = await TestApp.StartAsync(database, prefix, Queue);
        await WaitUntilAsync(async () => (await StatusAsync(a)).Leader == LeaderPresence.Present
            && (await StatusAsync(b)).Leader == LeaderPresence.Present);

        // A SHARE lock blocks every election and renewal, while the lease stays readable.
        await using (var owner = new NpgsqlConnection(database.OwnerConnectionString))
        {
            await owner.OpenAsync();
            await using var transaction = await owner.BeginTransactionAsync();
            await using (var lockTable = new NpgsqlCommand($"LOCK TABLE public.{prefix}leader IN SHARE MODE", owner, transaction))
            {
                await lockTable.ExecuteNonQueryAsync();
            }

            await WaitUntilAsync(() => database.ScalarAsOwnerAsync<bool>(
                $"SELECT coalesce(bool_and(expires_at <= clock_timestamp()), true) FROM public.{prefix}leader"), TimeSpan.FromSeconds(25));
            await WaitUntilAsync(async () => (await StatusAsync(a)).Leader == LeaderPresence.Absent
                && (await StatusAsync(b)).Leader == LeaderPresence.Absent);
            Assert.All([.. (await StatusAsync(a)).Producers, .. (await StatusAsync(b)).Producers],
                p => Assert.Equal(ProducerState.Running, p.State));

            await transaction.RollbackAsync();
        }

        await WaitUntilAsync(async () => (await StatusAsync(a)).Leader == LeaderPresence.Present
            && (await StatusAsync(b)).Leader == LeaderPresence.Present, TimeSpan.FromSeconds(40));
    }

    [Fact]
    public async Task A_replica_whose_processor_stopped_still_reads_another_s_lease()
    {
        var prefix = await database.CreateSchemaAsync();
        await using var leader = await TestApp.StartAsync(database, prefix, Queue);
        await WaitUntilAsync(() => OxbowOf(leader).Elector!.IsLeader);
        await using var periodic = await TestApp.StartAsync(database, prefix, o =>
            o.AddPeriodicJob("hourly", PeriodicSchedule.Every(TimeSpan.FromHours(1)), () => new RecordArgs("hourly")),
            r => r.AddWorker<RecordArgs, RecordWorker>());
        await WaitUntilAsync(async () => (await StatusAsync(periodic)).Leader == LeaderPresence.Present);

        var service = OxbowOf(periodic);
        await service.StopAsync(CancellationToken.None);
        // Past what it knew and a handoff's grace, so only a read of the lease can answer Present.
        var knownUntil = service.Elector!.HeldUntil + Elector.ToTimestamp(TimeSpan.FromSeconds(3));
        await WaitUntilAsync(() => Stopwatch.GetTimestamp() > knownUntil);

        var status = await StatusAsync(periodic);
        Assert.Empty(status.Producers);
        Assert.Equal(LeaderPresence.Present, status.Leader);
        Assert.True(OxbowOf(leader).Elector!.IsLeader);
    }

    [Fact]
    public async Task A_client_only_host_reads_no_producer_and_an_unknown_leader_without_the_database()
    {
        var prefix = await database.CreateSchemaAsync();
        await using var app = await TestApp.StartAsync(database, prefix);
        await app.DataSource.DisposeAsync();

        var status = await StatusAsync(app);
        Assert.Empty(status.Producers);
        Assert.Equal(LeaderPresence.Unknown, status.Leader);
    }

    [Fact]
    public async Task A_host_not_yet_started_reads_its_producers_starting()
    {
        var prefix = await database.CreateSchemaAsync();
        await using var app = await TestApp.StartAsync(database, prefix, o =>
        {
            o.Queues["b"] = new QueueOptions();
            o.Queues["a"] = new QueueOptions();
        }, start: false);

        var status = await StatusAsync(app);
        Assert.Equal(["a", "b"], status.Producers.Select(p => p.Queue));
        Assert.All(status.Producers, p => Assert.Equal(ProducerState.Starting, p.State));
        Assert.Equal(LeaderPresence.Unknown, status.Leader);
    }

    private static void Queue(OxbowOptions o) => o.Queues["default"] = new QueueOptions();

    private static ValueTask<OxbowProcessorStatus> StatusAsync(TestApp app) =>
        app.Host.Services.GetRequiredService<IOxbowProcessor>().GetStatusAsync();

    private static OxbowHostedService OxbowOf(TestApp app) =>
        app.Host.Services.GetServices<IHostedService>().OfType<OxbowHostedService>().Single();

    private static Task WaitUntilAsync(Func<bool> condition, TimeSpan? timeout = null) =>
        WaitUntilAsync(() => Task.FromResult(condition()), timeout);

    private static async Task WaitUntilAsync(Func<Task<bool>> condition, TimeSpan? timeout = null)
    {
        using var cts = new CancellationTokenSource(timeout ?? TimeSpan.FromSeconds(20));
        while (!await condition())
        {
            await Task.Delay(50, cts.Token);
        }
    }

    private sealed class FailingClock : TimeProvider
    {
        public static readonly InvalidOperationException Failure = new("The clock failed.");

        public volatile bool Failing;

        public override DateTimeOffset GetUtcNow() => Failing ? throw Failure : base.GetUtcNow();
    }
}
