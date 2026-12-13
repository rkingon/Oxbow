using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using Oxbow.Internal;
using Oxbow.Processing;

namespace Oxbow.IntegrationTests;

public sealed class RescueRequestTests(PostgresFixture database)
{
    private static readonly TimeSpan Minute = TimeSpan.FromMinutes(1);

    [Fact]
    public async Task A_request_is_recorded_only_for_the_current_attempt_once_it_has_been_quiet_long_enough()
    {
        var prefix = await database.CreateSchemaAsync();
        await using var app = await TestApp.StartAsync(database, prefix);

        var precise = await InsertRunningAsync(prefix, attemptedAt: "timestamptz '2026-12-01 10:00:00.123456+00'");
        var attemptedAt = (await app.Client.GetAsync(precise))!.AttemptedAt!.Value;
        Assert.Equal(new DateTimeOffset(2026, 12, 1, 10, 0, 0, TimeSpan.Zero).AddTicks(1_234_560), attemptedAt);

        var otherAttempt = await app.Client.RequestRescueAsync(precise, attemptedAt.AddTicks(10), Minute);
        Assert.Equal(JobState.Running, otherAttempt!.State);
        Assert.Null(otherAttempt.RescueRequestedAt);

        var sameInstant = await app.Client.RequestRescueAsync(precise, attemptedAt.ToOffset(TimeSpan.FromHours(5)), Minute);
        Assert.Equal(JobState.Running, sameInstant!.State);
        Assert.NotNull(sameInstant.RescueRequestedAt);

        var tenMinutes = await InsertRunningAsync(prefix, attemptedAt: "now() - interval '10 minutes'");
        var tenMinutesAt = (await app.Client.GetAsync(tenMinutes))!.AttemptedAt!.Value;
        Assert.Null((await app.Client.RequestRescueAsync(tenMinutes, tenMinutesAt, TimeSpan.FromMinutes(11)))!.RescueRequestedAt);
        Assert.NotNull((await app.Client.RequestRescueAsync(tenMinutes, tenMinutesAt, TimeSpan.FromMinutes(9)))!.RescueRequestedAt);

        var beating = await InsertRunningAsync(
            prefix,
            attemptedAt: "now() - interval '1 hour'",
            metadata: "jsonb_build_object('oxbow:heartbeat_at', now() - interval '1 second')");
        var beatingAt = (await app.Client.GetAsync(beating))!.AttemptedAt!.Value;
        Assert.Null((await app.Client.RequestRescueAsync(beating, beatingAt, Minute))!.RescueRequestedAt);

        var available = (await app.Client.InsertAsync(new RecordArgs("x"), new InsertOptions { Queue = "elsewhere" })).Job;
        var notRunning = await app.Client.RequestRescueAsync(available.Id, attemptedAt, Minute);
        Assert.Equal(JobState.Available, notRunning!.State);
        Assert.Null(notRunning.RescueRequestedAt);

        Assert.Null(await app.Client.RequestRescueAsync(long.MaxValue, attemptedAt, Minute));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => app.Client.RequestRescueAsync(precise, attemptedAt, TimeSpan.Zero));
    }

    [Fact]
    public async Task A_stale_request_leaves_the_next_attempts_request_alone()
    {
        var prefix = await database.CreateSchemaAsync();
        await using var app = await TestApp.StartAsync(database, prefix);
        var id = await InsertRunningAsync(prefix, attemptedAt: "now() - interval '1 hour'");
        var first = (await app.Client.GetAsync(id))!.AttemptedAt!.Value;
        Assert.NotNull((await app.Client.RequestRescueAsync(id, first, Minute))!.RescueRequestedAt);

        await database.ExecuteAsOwnerAsync(
            $"UPDATE public.{prefix}job SET attempt = 2, attempted_at = now() - interval '30 minutes' WHERE id = {id}");
        var second = (await app.Client.GetAsync(id))!.AttemptedAt!.Value;
        Assert.Null((await app.Client.GetAsync(id))!.RescueRequestedAt);
        var requested = (await app.Client.RequestRescueAsync(id, second, Minute))!.RescueRequestedAt;
        Assert.NotNull(requested);

        var stale = await app.Client.RequestRescueAsync(id, first, Minute);

        Assert.Equal(second, stale!.AttemptedAt);
        Assert.Equal(requested, stale.RescueRequestedAt);
    }

    [Fact]
    public async Task A_request_waits_for_a_lock_on_the_job_and_answers_with_the_job_as_it_then_is()
    {
        var prefix = await database.CreateSchemaAsync();
        await using var app = await TestApp.StartAsync(database, prefix);
        var id = await InsertRunningAsync(prefix, attemptedAt: "now() - interval '1 hour'");
        var attemptedAt = (await app.Client.GetAsync(id))!.AttemptedAt!.Value;

        await using var connection = new NpgsqlConnection(database.OwnerConnectionString);
        await connection.OpenAsync();
        await using var transaction = await connection.BeginTransactionAsync();
        await using (var share = new NpgsqlCommand($"SELECT 1 FROM public.{prefix}job WHERE id = {id} FOR SHARE", connection, transaction))
        {
            await share.ExecuteNonQueryAsync();
        }

        var request = app.Client.RequestRescueAsync(id, attemptedAt, Minute);
        using (var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15)))
        {
            while (!await database.ScalarAsOwnerAsync<bool>($"""
                SELECT EXISTS (
                    SELECT 1 FROM pg_stat_activity
                    WHERE wait_event_type = 'Lock' AND query LIKE '%{prefix}job%rescue_requested%')
                """))
            {
                await Task.Delay(20, cts.Token);
            }
        }

        await using (var complete = new NpgsqlCommand(
            $"UPDATE public.{prefix}job SET state = 'completed', finalized_at = now() WHERE id = {id}", connection, transaction))
        {
            await complete.ExecuteNonQueryAsync();
        }

        await transaction.CommitAsync();
        var answered = await request;

        Assert.Equal(JobState.Completed, answered!.State);
        Assert.Null(answered.RescueRequestedAt);
        Assert.False(answered.Metadata.TryGetProperty("oxbow:rescue_requested", out _));
    }

    [Fact]
    public async Task The_leader_rescues_requested_jobs_as_it_would_any_stuck_job()
    {
        var prefix = await database.CreateSchemaAsync();
        await using var requester = await TestApp.StartAsync(database, prefix);

        var retried = await InsertRunningAsync(prefix, attemptedAt: "now() - interval '10 minutes'", maxAttempts: 3);
        var discarded = await InsertRunningAsync(prefix, attemptedAt: "now() - interval '10 minutes'", maxAttempts: 1);
        var cancelled = await InsertRunningAsync(
            prefix,
            attemptedAt: "now() - interval '10 minutes'",
            metadata: "jsonb_build_object('cancel_attempted_at', now())");
        var noTimeout = await InsertRunningAsync(prefix, attemptedAt: "now() - interval '10 minutes'", kind: "block");
        var withinTimeout = await InsertRunningAsync(prefix, attemptedAt: "now()");
        var heardFrom = await InsertRunningAsync(prefix, attemptedAt: "now() - interval '10 minutes'");
        var malformed = await InsertRunningAsync(
            prefix,
            attemptedAt: "now() - interval '10 minutes'",
            metadata: """'{"oxbow:rescue_requested": {"attempted_at": "garbage", "quiet_since": 5}}'""");
        var noRequestTime = await InsertRunningAsync(
            prefix,
            attemptedAt: "now() - interval '10 minutes'",
            metadata: """
                jsonb_build_object('oxbow:rescue_requested', jsonb_build_object(
                    'attempted_at', now() - interval '10 minutes', 'quiet_since', now()))
                """);
        var notAnObject = await InsertRunningAsync(
            prefix,
            attemptedAt: "now() - interval '10 minutes'",
            metadata: """'{"oxbow:rescue_requested": "please"}'""");
        var unrequested = await InsertRunningAsync(prefix, attemptedAt: "now() - interval '10 minutes'");

        foreach (var id in new[] { retried, retried, discarded, cancelled, noTimeout, heardFrom })
        {
            Assert.NotNull((await RequestAsync(requester, id, Minute))!.RescueRequestedAt);
        }

        Assert.NotNull((await RequestAsync(requester, withinTimeout, TimeSpan.FromMicroseconds(1)))!.RescueRequestedAt);
        await database.ExecuteAsOwnerAsync($"""
            UPDATE public.{prefix}job SET metadata = metadata || jsonb_build_object('oxbow:heartbeat_at', now())
            WHERE id = {heardFrom}
            """);

        // With no leader yet, the requests stand.
        await Task.Delay(1_000);
        Assert.NotNull((await requester.Client.GetAsync(retried))!.RescueRequestedAt);

        await using var leader = await TestApp.StartAsync(database, prefix, o =>
        {
            o.Queues["default"] = new QueueOptions();
            o.RescueStuckJobsAfter = TimeSpan.FromHours(1);
            o.JobTimeout = TimeSpan.FromSeconds(4);
        }, b => b.AddWorker<RecordArgs, RecordWorker>().AddWorker<BlockArgs, BlockWorker>());

        var retriedRow = await leader.WaitForAsync(retried, j => j.State != JobState.Running);
        Assert.Contains(retriedRow.State, new[] { JobState.Retryable, JobState.Available });
        Assert.Equal("Stuck job rescued by Oxbow's rescuer on request.", Assert.Single(retriedRow.Errors).Error);
        Assert.Equal(1, retriedRow.Metadata.GetProperty("oxbow:rescue_count").GetInt32());
        Assert.False(retriedRow.Metadata.TryGetProperty("oxbow:rescue_requested", out _));

        Assert.Single((await leader.WaitForStateAsync(discarded, JobState.Discarded)).Errors);
        await leader.WaitForStateAsync(cancelled, JobState.Cancelled);
        var afterTimeout = await leader.WaitForAsync(withinTimeout, j => j.State != JobState.Running);
        Assert.True(afterTimeout.Errors.Single().At - afterTimeout.AttemptedAt >= TimeSpan.FromSeconds(3.5));

        await Task.Delay(1_500);
        foreach (var id in new[] { noTimeout, heardFrom, malformed, noRequestTime, notAnObject, unrequested })
        {
            var row = (await leader.Client.GetAsync(id))!;
            Assert.Equal(JobState.Running, row.State);
            Assert.Empty(row.Errors);
        }

        Assert.NotNull((await leader.Client.GetAsync(noTimeout))!.RescueRequestedAt);
        Assert.Null((await leader.Client.GetAsync(heardFrom))!.RescueRequestedAt);
    }

    [Fact]
    public async Task A_decision_is_dropped_if_the_attempt_is_heard_from_or_replaced_before_it_is_applied_and_a_cancel_wins()
    {
        var prefix = await database.CreateSchemaAsync();
        await using var app = await TestApp.StartAsync(database, prefix, register: b => b.AddWorker<RecordArgs, RecordWorker>());
        var heardFrom = await InsertRunningAsync(prefix, attemptedAt: "now() - interval '10 minutes'");
        var replaced = await InsertRunningAsync(prefix, attemptedAt: "now() - interval '10 minutes'");
        var cancelled = await InsertRunningAsync(prefix, attemptedAt: "now() - interval '10 minutes'");
        var rescued = await InsertRunningAsync(prefix, attemptedAt: "now() - interval '10 minutes'");
        foreach (var id in new[] { heardFrom, replaced, cancelled, rescued })
        {
            Assert.NotNull((await RequestAsync(app, id, Minute))!.RescueRequestedAt);
        }

        var maintenance = MaintenanceOf(app, async cancellationToken =>
        {
            await database.ExecuteAsOwnerAsync($"""
                UPDATE public.{prefix}job SET metadata = metadata || jsonb_build_object('oxbow:heartbeat_at', now())
                WHERE id = {heardFrom};
                UPDATE public.{prefix}job SET attempt = 2, attempted_at = now() - interval '5 minutes' WHERE id = {replaced};
                """);
            var next = (await app.Client.GetAsync(replaced, cancellationToken))!.AttemptedAt!.Value;
            Assert.NotNull((await app.Client.RequestRescueAsync(replaced, next, Minute, cancellationToken))!.RescueRequestedAt);
            await app.Client.CancelAsync(cancelled, cancellationToken);
        });

        await maintenance.RescueAsync(CancellationToken.None);

        var heardFromRow = (await app.Client.GetAsync(heardFrom))!;
        Assert.Equal(JobState.Running, heardFromRow.State);
        Assert.Empty(heardFromRow.Errors);
        var replacedRow = (await app.Client.GetAsync(replaced))!;
        Assert.Equal((JobState.Running, 2), (replacedRow.State, replacedRow.Attempt));
        Assert.Empty(replacedRow.Errors);
        Assert.NotNull(replacedRow.RescueRequestedAt);
        var cancelledRow = (await app.Client.GetAsync(cancelled))!;
        Assert.Equal(JobState.Cancelled, cancelledRow.State);
        Assert.NotNull(cancelledRow.FinalizedAt);
        Assert.Equal(JobState.Retryable, (await app.Client.GetAsync(rescued))!.State);
    }

    [Fact]
    public async Task A_heartbeat_or_progress_report_voids_a_request_whenever_its_transaction_started()
    {
        var prefix = await database.CreateSchemaAsync();
        await using var app = await TestApp.StartAsync(database, prefix,
            o => o.Queues["default"] = new QueueOptions(), b => b.AddWorker<HoldArgs, HoldWorker>());
        var key = Guid.NewGuid();
        await app.Client.InsertAsync(new HoldArgs(key));
        var (job, release) = await HoldWorker.WaitHeldAsync(key);
        try
        {
            Assert.NotNull((await RequestAsync(app, job.Id, TimeSpan.FromMicroseconds(1)))!.RescueRequestedAt);
            await job.HeartbeatAsync();
            var afterHeartbeat = (await app.Client.GetAsync(job.Id))!;
            Assert.NotNull(afterHeartbeat.HeartbeatAt);
            Assert.False(afterHeartbeat.Metadata.TryGetProperty("oxbow:rescue_requested", out _));

            await Task.Delay(10);
            Assert.NotNull((await RequestAsync(app, job.Id, TimeSpan.FromMicroseconds(1)))!.RescueRequestedAt);
            await job.ReportProgressAsync(50);
            Assert.False((await app.Client.GetAsync(job.Id))!.Metadata.TryGetProperty("oxbow:rescue_requested", out _));
        }
        finally
        {
            release.TrySetResult();
        }
    }

    private static async Task<JobRow?> RequestAsync(TestApp app, long id, TimeSpan quietFor) =>
        await app.Client.RequestRescueAsync(id, (await app.Client.GetAsync(id))!.AttemptedAt!.Value, quietFor);

    /// <summary>The running row of a worker that died, in a queue nothing works.</summary>
    private async Task<long> InsertRunningAsync(
        string prefix,
        string attemptedAt,
        string metadata = "'{}'",
        int maxAttempts = 3,
        string kind = "record") =>
        await database.ScalarAsOwnerAsync<long>($"""
            INSERT INTO public.{prefix}job (args, kind, queue, state, attempt, attempted_at, max_attempts, metadata)
            VALUES ('{"{"}"value": "x"{"}"}', '{kind}', 'elsewhere', 'running', 1, {attemptedAt}, {maxAttempts}, {metadata})
            RETURNING id
            """);

    private static Maintenance MaintenanceOf(TestApp app, Func<CancellationToken, Task> beforeRescueUpdate)
    {
        var services = app.Host.Services;
        return new Maintenance(
            services.GetRequiredService<OxbowRuntime>(),
            services.GetRequiredService<WorkerRegistry>(),
            services.GetRequiredService<OxbowClient>(),
            services.GetRequiredService<IServiceScopeFactory>(),
            services.GetRequiredService<IRetryPolicy>(),
            TimeProvider.System,
            _ => { },
            new DiscardHooks(services.GetRequiredService<OxbowRuntime>(), [], services.GetRequiredService<IServiceScopeFactory>(), NullLogger.Instance),
            NullLogger.Instance,
            beforeRescueUpdate: beforeRescueUpdate);
    }
}
