using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Npgsql;
using Oxbow.Internal;
using Oxbow.Processing;

namespace Oxbow.IntegrationTests;

/// <summary>
/// Control notifications only prompt a read of the rows they name, so one from a role that can't change those rows
/// changes nothing, and a change whose notification is early or missed is still applied.
/// </summary>
public sealed class ControlNotificationTests(PostgresFixture database)
{
    [Fact]
    public async Task A_notified_cancel_leaves_a_running_job_running_until_its_row_says_cancel()
    {
        var prefix = await database.CreateSchemaAsync();
        await using var app = await TestApp.StartAsync(database, prefix, o => o.Queues["default"] = new QueueOptions(),
            b => b.AddWorker<BlockArgs, BlockWorker>());
        var result = await app.Client.InsertAsync(new BlockArgs());
        await app.Recorder.WaitStartedAsync(result.Job.Id);

        var service = Service(app);
        var checks = service.CancelChecks;
        await NotifyAsTenantAsync(app,
            $$"""{"action":"cancel","queue":"default","job_id":{{result.Job.Id}}}""",
            $$"""{"action":"cancel","queue":"default","job_ids":[{{result.Job.Id}}]}""");
        await WaitUntilAsync(() => service.CancelChecks > checks);
        await Task.Delay(300);
        Assert.Equal(JobState.Running, (await app.Client.GetAsync(result.Job.Id))!.State);

        await app.Client.CancelAsync(result.Job.Id);
        await app.WaitForStateAsync(result.Job.Id, JobState.Cancelled, TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task A_notified_cancel_acts_only_on_jobs_whose_rows_request_it_whatever_queue_it_names()
    {
        var prefix = await database.CreateSchemaAsync();
        await using var app = await TestApp.StartAsync(database, prefix, o =>
        {
            o.Queues["a"] = new QueueOptions();
            o.Queues["b"] = new QueueOptions();
        }, b => b.AddWorker<BlockArgs, BlockWorker>());
        var inA = await app.Client.InsertAsync(new BlockArgs(), new InsertOptions { Queue = "a" });
        var inB = await app.Client.InsertAsync(new BlockArgs(), new InsertOptions { Queue = "b" });
        await app.Recorder.WaitStartedAsync(inA.Job.Id);
        await app.Recorder.WaitStartedAsync(inB.Job.Id);

        // A cancel requested on B's row whose own notification never arrived.
        await database.ExecuteAsOwnerAsync(
            $"UPDATE {prefix}job SET metadata = jsonb_set(metadata, '{{cancel_attempted_at}}', to_jsonb(now())) WHERE id = {inB.Job.Id}");

        var service = Service(app);
        var checks = service.CancelChecks;
        await NotifyAsTenantAsync(app, $$"""{"action":"cancel","queue":"a","job_ids":[{{inA.Job.Id}},{{inB.Job.Id}}]}""");
        await WaitUntilAsync(() => service.CancelChecks > checks);

        await app.WaitForStateAsync(inB.Job.Id, JobState.Cancelled, TimeSpan.FromSeconds(5));
        Assert.Equal(JobState.Running, (await app.Client.GetAsync(inA.Job.Id))!.State);

        await app.Client.CancelAsync(inA.Job.Id);
        await app.WaitForStateAsync(inA.Job.Id, JobState.Cancelled, TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task Notified_pauses_and_resumes_follow_the_queue_rows()
    {
        var prefix = await database.CreateSchemaAsync();
        await using var app = await TestApp.StartAsync(database, prefix, o =>
        {
            o.Queues["a"] = new QueueOptions();
            o.Queues["b"] = new QueueOptions();
        }, b => b.AddWorker<RecordArgs, RecordWorker>());
        var producers = Service(app).Producers;
        await WaitUntilAsync(() => producers.Values.All(p => p.Fetching));

        await NotifyAndWaitForResyncAsync(app, producers.Values,
            """{"action":"pause","queue":"a"}""", """{"action":"pause","queue":"*"}""");
        await AssertRunsAsync(app, "a");
        await AssertRunsAsync(app, "b");

        await app.Client.PauseQueueAsync("*");
        await Task.Delay(300);
        await NotifyAndWaitForResyncAsync(app, producers.Values,
            """{"action":"resume","queue":"a"}""", """{"action":"resume","queue":"*"}""");
        var heldA = await app.Client.InsertAsync(new RecordArgs("a"), new InsertOptions { Queue = "a" });
        var heldB = await app.Client.InsertAsync(new RecordArgs("b"), new InsertOptions { Queue = "b" });
        await Task.Delay(1000);
        Assert.Equal(JobState.Available, (await app.Client.GetAsync(heldA.Job.Id))!.State);
        Assert.Equal(JobState.Available, (await app.Client.GetAsync(heldB.Job.Id))!.State);

        await app.Client.ResumeQueueAsync("*");
        await app.WaitForStateAsync(heldA.Job.Id, JobState.Completed);
        await app.WaitForStateAsync(heldB.Job.Id, JobState.Completed);
    }

    [Fact]
    public async Task A_queue_keeps_fetching_through_a_stream_of_notified_pauses()
    {
        var prefix = await database.CreateSchemaAsync();
        await using var app = await TestApp.StartAsync(database, prefix, o => o.Queues["default"] = new QueueOptions(),
            b => b.AddWorker<RecordArgs, RecordWorker>());

        using var stop = new CancellationTokenSource();
        var spam = Task.Run(async () =>
        {
            await using var tenant = new NpgsqlConnection(database.TenantConnectionString);
            await tenant.OpenAsync();
            await using var notify = new NpgsqlCommand("SELECT pg_notify(@channel, @payload)", tenant);
            notify.Parameters.AddWithValue("channel", Sql(app).ControlChannel);
            notify.Parameters.AddWithValue("payload", """{"action":"pause","queue":"default"}""");
            while (!stop.IsCancellationRequested)
            {
                await notify.ExecuteNonQueryAsync();
            }
        });

        try
        {
            for (var i = 0; i < 5; i++)
            {
                await AssertRunsAsync(app, "default");
            }
        }
        finally
        {
            await stop.CancelAsync();
            await spam;
        }
    }

    [Fact]
    public async Task A_cancel_notified_before_its_row_commits_is_applied_by_the_poll()
    {
        var prefix = await database.CreateSchemaAsync();
        await using var app = await TestApp.StartAsync(database, prefix, o =>
        {
            o.Queues["default"] = new QueueOptions();
            o.CancelPollInterval = TimeSpan.FromSeconds(1);
        }, b => b.AddWorker<BlockArgs, BlockWorker>());
        var result = await app.Client.InsertAsync(new BlockArgs());
        await app.Recorder.WaitStartedAsync(result.Job.Id);

        await using var owner = new NpgsqlConnection(database.OwnerConnectionString);
        await owner.OpenAsync();
        await using var transaction = await owner.BeginTransactionAsync();
        await using (var request = new NpgsqlCommand(
            $"UPDATE {prefix}job SET metadata = jsonb_set(metadata, '{{cancel_attempted_at}}', to_jsonb(now())) WHERE id = {result.Job.Id}",
            owner, transaction))
        {
            await request.ExecuteNonQueryAsync();
        }

        var service = Service(app);
        var checks = service.CancelChecks;
        await NotifyAsTenantAsync(app, $$"""{"action":"cancel","queue":"default","job_id":{{result.Job.Id}}}""");
        await WaitUntilAsync(() => service.CancelChecks > checks);
        Assert.Equal(JobState.Running, (await app.Client.GetAsync(result.Job.Id))!.State);

        await transaction.CommitAsync();
        await app.WaitForStateAsync(result.Job.Id, JobState.Cancelled, TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task A_pause_notified_before_its_row_commits_is_applied_by_the_poll()
    {
        var prefix = await database.CreateSchemaAsync();
        await using var app = await TestApp.StartAsync(database, prefix, o =>
        {
            o.Queues["default"] = new QueueOptions();
            o.SettingsPollInterval = TimeSpan.FromSeconds(1);
        }, b => b.AddWorker<RecordArgs, RecordWorker>());
        var producer = Service(app).Producers["default"];
        await WaitUntilAsync(() => producer.Fetching);

        await using var owner = new NpgsqlConnection(database.OwnerConnectionString);
        await owner.OpenAsync();
        await using var transaction = await owner.BeginTransactionAsync();
        await using (var pause = new NpgsqlCommand(
            $"UPDATE {prefix}queue SET paused_at = now() WHERE name = 'default'", owner, transaction))
        {
            await pause.ExecuteNonQueryAsync();
        }

        await NotifyAndWaitForResyncAsync(app, [producer], """{"action":"pause","queue":"default"}""");
        await AssertRunsAsync(app, "default");

        await transaction.CommitAsync();
        await Task.Delay(2500);
        var held = await app.Client.InsertAsync(new RecordArgs("held"));
        await Task.Delay(1000);
        Assert.Equal(JobState.Available, (await app.Client.GetAsync(held.Job.Id))!.State);

        await app.Client.ResumeQueueAsync("default");
        await app.WaitForStateAsync(held.Job.Id, JobState.Completed);
    }

    [Fact]
    public async Task A_cancel_requested_for_one_attempt_doesnt_cancel_the_next_on_another_node()
    {
        var prefix = await database.CreateSchemaAsync();
        var recorder = new JobRecorder();
        var first = await TestApp.StartAsync(database, prefix, o => o.Queues["default"] = new QueueOptions(),
            b => b.AddWorker<GatedFirstArgs, GatedFirstWorker>(), recorder);
        var result = await first.Client.InsertAsync(new GatedFirstArgs());
        await recorder.WaitStartedAsync(result.Job.Id);

        await using var second = await TestApp.StartAsync(database, prefix, o => o.Queues["default"] = new QueueOptions(),
            b => b.AddWorker<GatedFirstArgs, GatedFirstWorker>(), recorder);
        var secondService = Service(second);
        await WaitUntilAsync(() => secondService.Producers["default"].Fetching);

        // The second node hears the cancel for an attempt it isn't running, and holds it in case it's mid-fetch.
        var checks = secondService.CancelChecks;
        await first.Client.CancelAsync(result.Job.Id);
        await WaitUntilAsync(() => secondService.CancelChecks > checks);

        GatedFirstWorker.Release(result.Job.Id);
        await first.WaitForStateAsync(result.Job.Id, JobState.Completed, TimeSpan.FromSeconds(5));
        await first.DisposeAsync();

        await second.Client.RetryAsync(result.Job.Id);
        await WaitUntilAsync(() => recorder.RunCounts.GetValueOrDefault(result.Job.Id) == 2);
        await Task.Delay(1000);
        Assert.Equal(JobState.Running, (await second.Client.GetAsync(result.Job.Id))!.State);

        await second.Client.CancelAsync(result.Job.Id);
        await second.WaitForStateAsync(result.Job.Id, JobState.Cancelled, TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task A_cancel_sent_while_the_listener_is_down_reaches_a_draining_job()
    {
        var prefix = await database.CreateSchemaAsync();
        var app = await TestApp.StartAsync(database, prefix, o => o.Queues["default"] = new QueueOptions(),
            b => b.AddWorker<BlockArgs, BlockWorker>(), shutdownTimeout: TimeSpan.FromSeconds(10));
        try
        {
            var result = await app.Client.InsertAsync(new BlockArgs());
            await app.Recorder.WaitStartedAsync(result.Job.Id);
            var listener = await WaitForListenerAsync(app);

            var started = DateTime.UtcNow;
            var stopping = app.Host.StopAsync();
            await WaitUntilAsync(() => Service(app).Producers["default"].Polls.IsCompleted);
            await using (var kill = app.DataSource.CreateCommand("SELECT pg_terminate_backend(@pid)"))
            {
                kill.Parameters.AddWithValue("pid", listener);
                await kill.ExecuteNonQueryAsync();
            }

            await WaitUntilAsync(async () => await FindListenerAsync(app) is null);
            await using (var cancel = app.DataSource.CreateCommand(
                $"UPDATE {prefix}job SET metadata = jsonb_set(metadata, '{{cancel_attempted_at}}', to_jsonb(now())) WHERE id = {result.Job.Id}"))
            {
                await cancel.ExecuteNonQueryAsync();
            }

            // Still no listener, so only the sweep on reconnecting can find the request.
            Assert.Null(await FindListenerAsync(app));
            await stopping;
            Assert.True(DateTime.UtcNow - started < TimeSpan.FromSeconds(8), "The job was soft-stopped at the deadline rather than cancelled.");

            await using var reader = await TestApp.StartAsync(database, prefix);
            Assert.Equal(JobState.Cancelled, (await reader.Client.GetAsync(result.Job.Id))!.State);
        }
        finally
        {
            app.Host.Dispose();
        }
    }

    [Fact]
    public async Task A_cancel_notified_before_its_row_commits_during_drain_is_applied_before_the_deadline()
    {
        var prefix = await database.CreateSchemaAsync();
        var app = await TestApp.StartAsync(database, prefix, o =>
        {
            o.Queues["default"] = new QueueOptions();
            o.CancelPollInterval = TimeSpan.FromSeconds(1);
        }, b => b.AddWorker<BlockArgs, BlockWorker>(), shutdownTimeout: TimeSpan.FromSeconds(10));
        try
        {
            var result = await app.Client.InsertAsync(new BlockArgs());
            await app.Recorder.WaitStartedAsync(result.Job.Id);

            var service = Service(app);
            var beforeStop = service.CancelChecks;
            var started = DateTime.UtcNow;
            var stopping = app.Host.StopAsync();

            // The sweep as fetching ends, so the check awaited below is the notification's.
            await WaitUntilAsync(() => service.CancelChecks > beforeStop);

            await using var owner = new NpgsqlConnection(database.OwnerConnectionString);
            await owner.OpenAsync();
            await using var transaction = await owner.BeginTransactionAsync();
            await using (var request = new NpgsqlCommand(
                $"UPDATE {prefix}job SET metadata = jsonb_set(metadata, '{{cancel_attempted_at}}', to_jsonb(now())) WHERE id = {result.Job.Id}",
                owner, transaction))
            {
                await request.ExecuteNonQueryAsync();
            }

            var checks = service.CancelChecks;
            await NotifyAsTenantAsync(app, $$"""{"action":"cancel","queue":"default","job_id":{{result.Job.Id}}}""");
            await WaitUntilAsync(() => service.CancelChecks > checks);
            await transaction.CommitAsync();

            await stopping;
            Assert.True(DateTime.UtcNow - started < TimeSpan.FromSeconds(8), "The job was soft-stopped at the deadline rather than cancelled.");

            await using var reader = await TestApp.StartAsync(database, prefix);
            Assert.Equal(JobState.Cancelled, (await reader.Client.GetAsync(result.Job.Id))!.State);
        }
        finally
        {
            app.Host.Dispose();
        }
    }

    private static OxbowHostedService Service(TestApp app) =>
        app.Host.Services.GetServices<IHostedService>().OfType<OxbowHostedService>().Single();

    private static OxbowSql Sql(TestApp app) => app.Host.Services.GetRequiredService<OxbowRuntime>().Sql;

    private async Task NotifyAsTenantAsync(TestApp app, params string[] payloads)
    {
        await using var tenant = new NpgsqlConnection(database.TenantConnectionString);
        await tenant.OpenAsync();
        foreach (var payload in payloads)
        {
            await using var notify = new NpgsqlCommand("SELECT pg_notify(@channel, @payload)", tenant);
            notify.Parameters.AddWithValue("channel", Sql(app).ControlChannel);
            notify.Parameters.AddWithValue("payload", payload);
            await notify.ExecuteNonQueryAsync();
        }
    }

    private async Task NotifyAndWaitForResyncAsync(TestApp app, IEnumerable<Producer> producers, params string[] payloads)
    {
        var before = producers.Select(p => (Producer: p, Resyncs: p.Resyncs)).ToArray();
        await NotifyAsTenantAsync(app, payloads);
        await WaitUntilAsync(() => before.All(b => b.Producer.Resyncs > b.Resyncs));
    }

    private static async Task AssertRunsAsync(TestApp app, string queue)
    {
        var job = await app.Client.InsertAsync(new RecordArgs(queue), new InsertOptions { Queue = queue });
        await app.WaitForStateAsync(job.Job.Id, JobState.Completed, TimeSpan.FromSeconds(5));
    }

    private static Task WaitUntilAsync(Func<bool> condition) => WaitUntilAsync(() => Task.FromResult(condition()));

    private static async Task WaitUntilAsync(Func<Task<bool>> condition)
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        while (!await condition())
        {
            await Task.Delay(20, cts.Token);
        }
    }

    private static async Task<int> WaitForListenerAsync(TestApp app)
    {
        int? pid = null;
        await WaitUntilAsync(async () => (pid = await FindListenerAsync(app)) is not null);
        return pid!.Value;
    }

    private static async Task<int?> FindListenerAsync(TestApp app)
    {
        var sql = Sql(app);
        string[] listens = [.. new[] { sql.InsertChannel, sql.ControlChannel, sql.LeadershipChannel, sql.SequenceChannel }
            .Select(channel => $"LISTEN {Identifiers.Quote(channel)}")];
        await using var command = app.DataSource.CreateCommand(
            "SELECT pid FROM pg_stat_activity WHERE state = 'idle' AND query = ANY(@listens)");
        command.Parameters.AddWithValue("listens", listens);
        return await command.ExecuteScalarAsync() as int?;
    }
}

[JobKind("gated-first")]
public sealed record GatedFirstArgs : IJobArgs;

/// <summary>Its first attempt ignores cancellation and waits to be released; later attempts block until cancelled.</summary>
public sealed class GatedFirstWorker(JobRecorder recorder) : IWorker<GatedFirstArgs>
{
    private static readonly ConcurrentDictionary<long, TaskCompletionSource> Gates = new();

    public static void Release(long jobId) => Gate(jobId).TrySetResult();

    public async Task WorkAsync(Job<GatedFirstArgs> job, CancellationToken cancellationToken)
    {
        recorder.Started(job.Id);
        if (job.Attempt == 1)
        {
            await Gate(job.Id).Task;
            return;
        }

        await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
    }

    public TimeSpan? GetTimeout(Job<GatedFirstArgs> job) => Timeout.InfiniteTimeSpan;

    private static TaskCompletionSource Gate(long jobId) =>
        Gates.GetOrAdd(jobId, _ => new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously));
}
