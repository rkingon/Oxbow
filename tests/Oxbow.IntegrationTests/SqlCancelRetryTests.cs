using System.Text.Json;
using Npgsql;
using static Oxbow.IntegrationTests.SqlInsertTests;

namespace Oxbow.IntegrationTests;

/// <summary>
/// <c>{prefix}job_cancel</c> and <c>{prefix}job_retry</c>, held to the client's CancelAsync and RetryAsync: twin jobs in
/// each state end the same and send the same notifications.
/// </summary>
public sealed class SqlCancelRetryTests(PostgresFixture database)
{
    public static TheoryData<string, string?> CancelCases => new()
    {
        { "available", "waiting" },
        { "scheduled", "waiting" },
        { "retryable", "waiting" },
        { "running", "running" },
        { "completed", "finished" },
        { "discarded", "finished" },
        { "cancelled", "finished" },
    };

    [Theory]
    [MemberData(nameof(CancelCases))]
    public async Task Cancels_as_the_client_does(string state, string? outcome)
    {
        var prefix = await database.CreateSchemaAsync(sqlFunctions: true);
        await using var app = await TestApp.StartAsync(database, prefix, start: false);
        await using var listener = await Listener.StartAsync(database, prefix);
        var (a, b) = (await SeedAsync(app, state), await SeedAsync(app, state));
        await listener.CollectAsync();

        var client = (await app.Client.CancelAsync(a))!;
        var clientSent = await listener.CollectAsync();
        Assert.Equal(outcome, await CallAsync(app, $"SELECT public.{prefix}job_cancel({b})"));
        var functionSent = await listener.CollectAsync();

        var function = (await app.Client.GetAsync(b))!;
        Assert.Equal(Comparable(client), Comparable(function));
        Assert.Equal(Normalized(clientSent, a), Normalized(functionSent, b));
        Assert.Equal(outcome is "finished" ? 0 : 1, functionSent.Count);
    }

    [Fact]
    public async Task Cancel_of_a_missing_job_is_null()
    {
        var prefix = await database.CreateSchemaAsync(sqlFunctions: true);
        await using var app = await TestApp.StartAsync(database, prefix, start: false);
        Assert.Null(await CallAsync(app, $"SELECT public.{prefix}job_cancel(424242)"));
        Assert.Null(await CallAsync(app, $"SELECT public.{prefix}job_retry(424242)"));
    }

    [Fact]
    public async Task A_running_job_cancelled_from_sql_is_cancelled_by_its_producer()
    {
        var prefix = await database.CreateSchemaAsync(sqlFunctions: true);
        await using var app = await TestApp.StartAsync(database, prefix, o => o.Queues["default"] = new QueueOptions(),
            b => b.AddWorker<BlockArgs, BlockWorker>());
        var job = await app.Client.InsertAsync(new BlockArgs());
        await app.Recorder.WaitStartedAsync(job.Job.Id);

        Assert.Equal("running", await CallAsync(app, $"SELECT public.{prefix}job_cancel({job.Job.Id})"));
        await app.WaitForStateAsync(job.Job.Id, JobState.Cancelled, TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task A_rolled_back_cancel_leaves_no_mark_and_sends_nothing()
    {
        var prefix = await database.CreateSchemaAsync(sqlFunctions: true);
        await using var app = await TestApp.StartAsync(database, prefix, start: false);
        await using var listener = await Listener.StartAsync(database, prefix);
        var id = await SeedAsync(app, "running");
        await listener.CollectAsync();

        await using (var connection = await app.DataSource.OpenConnectionAsync())
        await using (var transaction = await connection.BeginTransactionAsync())
        {
            await using var cancel = new NpgsqlCommand($"SELECT public.{prefix}job_cancel({id})", connection, transaction);
            Assert.Equal("running", await cancel.ExecuteScalarAsync());
            await transaction.RollbackAsync();
        }

        Assert.Empty(await listener.CollectAsync());
        Assert.False((await app.Client.GetAsync(id))!.Metadata.TryGetProperty("cancel_attempted_at", out _));
    }

    [Fact]
    public async Task A_cancel_that_waited_behind_a_completion_finds_it_finished_and_sends_nothing()
    {
        var prefix = await database.CreateSchemaAsync(sqlFunctions: true);
        await using var app = await TestApp.StartAsync(database, prefix, start: false);
        await using var listener = await Listener.StartAsync(database, prefix);
        var (a, b) = (await SeedAsync(app, "running"), await SeedAsync(app, "running"));
        await listener.CollectAsync();

        var client = await BehindCompletionAsync(prefix, a, () => app.Client.CancelAsync(a));
        Assert.Equal(JobState.Completed, client!.State);
        Assert.Equal("finished", await BehindCompletionAsync(prefix, b, () => CallAsync(app, $"SELECT public.{prefix}job_cancel({b})")));
        Assert.Empty(await listener.CollectAsync());
    }

    [Fact]
    public async Task A_retry_that_waited_behind_a_completion_retries_it_and_wakes_its_queue()
    {
        var prefix = await database.CreateSchemaAsync(sqlFunctions: true);
        await using var app = await TestApp.StartAsync(database, prefix, start: false);
        await using var listener = await Listener.StartAsync(database, prefix);
        var (a, b) = (await SeedAsync(app, "running"), await SeedAsync(app, "running"));
        await listener.CollectAsync();

        var client = await BehindCompletionAsync(prefix, a, () => app.Client.RetryAsync(a));
        Assert.Equal(JobState.Available, client!.State);
        Assert.Equal("retried", await BehindCompletionAsync(prefix, b, () => CallAsync(app, $"SELECT public.{prefix}job_retry({b})")));
        Assert.Equal(new[] { "default", "default" }, listener.Wakes(await listener.CollectAsync()));
    }

    [Fact]
    public async Task A_key_share_lock_such_as_a_step_insert_takes_blocks_neither()
    {
        var prefix = await database.CreateSchemaAsync(sqlFunctions: true);
        await using var app = await TestApp.StartAsync(database, prefix, start: false);
        var ids = new[] { await SeedAsync(app, "running"), await SeedAsync(app, "running"), await SeedAsync(app, "discarded"), await SeedAsync(app, "discarded") };
        await using var holder = new NpgsqlConnection(database.OwnerConnectionString);
        await holder.OpenAsync();
        await using var transaction = await holder.BeginTransactionAsync();
        await using (var share = new NpgsqlCommand($"SELECT 1 FROM public.{prefix}job WHERE id = ANY(@ids) FOR KEY SHARE", holder, transaction))
        {
            share.Parameters.AddWithValue("ids", ids);
            await share.ExecuteNonQueryAsync();
        }

        var within = TimeSpan.FromSeconds(5);
        await app.Client.CancelAsync(ids[0]).WaitAsync(within);
        Assert.Equal("running", await CallAsync(app, $"SELECT public.{prefix}job_cancel({ids[1]})").WaitAsync(within));
        await app.Client.RetryAsync(ids[2]).WaitAsync(within);
        Assert.Equal("retried", await CallAsync(app, $"SELECT public.{prefix}job_retry({ids[3]})").WaitAsync(within));
    }

    [Fact]
    public async Task Works_when_the_caller_already_holds_the_rows_lock()
    {
        var prefix = await database.CreateSchemaAsync(sqlFunctions: true);
        await using var app = await TestApp.StartAsync(database, prefix, start: false);
        var (a, b) = (await SeedAsync(app, "available"), await SeedAsync(app, "discarded"));

        Assert.Equal("waiting", await CallAsync(app,
            $"SELECT public.{prefix}job_cancel(id) FROM (SELECT id FROM public.{prefix}job WHERE id = {a} FOR NO KEY UPDATE) AS j"));
        Assert.Equal("retried", await CallAsync(app,
            $"SELECT public.{prefix}job_retry(id) FROM (SELECT id FROM public.{prefix}job WHERE id = {b} FOR UPDATE) AS j"));
    }

    public static TheoryData<string, string> RetryCases => new()
    {
        { "available", "waiting" },
        { "available_later", "retried" },
        { "scheduled", "retried" },
        { "retryable", "retried" },
        { "running", "running" },
        { "completed", "retried" },
        { "discarded", "retried" },
        { "cancelled", "retried" },
    };

    [Theory]
    [MemberData(nameof(RetryCases))]
    public async Task Retries_as_the_client_does(string state, string outcome)
    {
        var prefix = await database.CreateSchemaAsync(sqlFunctions: true);
        await using var app = await TestApp.StartAsync(database, prefix, start: false);
        await using var listener = await Listener.StartAsync(database, prefix);
        var (a, b) = (await SeedAsync(app, state), await SeedAsync(app, state));
        await listener.CollectAsync();

        var client = (await app.Client.RetryAsync(a))!;
        var clientSent = await listener.CollectAsync();
        Assert.Equal(outcome, await CallAsync(app, $"SELECT public.{prefix}job_retry({b})"));
        var functionSent = await listener.CollectAsync();

        var function = (await app.Client.GetAsync(b))!;
        Assert.Equal(Comparable(client), Comparable(function));
        Assert.Equal(Normalized(clientSent, a), Normalized(functionSent, b));
        // A job left available was held locked, so it's woken too.
        Assert.Equal(outcome is "retried" or "waiting" ? new[] { "default" } : [], listener.Wakes(functionSent));
    }

    [Fact]
    public async Task A_retry_gives_one_more_attempt_even_past_the_budget()
    {
        var prefix = await database.CreateSchemaAsync(sqlFunctions: true);
        await using var app = await TestApp.StartAsync(database, prefix, start: false);
        var ids = new[] { await SeedAsync(app, "discarded"), await SeedAsync(app, "discarded"), await SeedAsync(app, "discarded") };
        await database.ExecuteAsOwnerAsync($"UPDATE public.{prefix}job SET attempt = 5, max_attempts = 3 WHERE id = ANY(ARRAY[{string.Join(',', ids)}])");

        await app.Client.RetryAsync(ids[0]);
        Assert.Equal("retried", await CallAsync(app, $"SELECT public.{prefix}job_retry({ids[1]})"));
        await app.Client.RetryManyAsync(new JobFilter { States = [JobState.Discarded] });

        foreach (var id in ids)
        {
            Assert.Equal(6, (await app.Client.GetAsync(id))!.MaxAttempts);
        }
    }

    [Fact]
    public async Task A_job_at_the_attempt_ceiling_is_left_as_it_is()
    {
        var prefix = await database.CreateSchemaAsync(sqlFunctions: true);
        await using var app = await TestApp.StartAsync(database, prefix, start: false);
        var ids = new[] { await SeedAsync(app, "discarded"), await SeedAsync(app, "discarded") };
        await database.ExecuteAsOwnerAsync($"UPDATE public.{prefix}job SET attempt = 32767, max_attempts = 32767 WHERE id = ANY(ARRAY[{string.Join(',', ids)}])");

        Assert.Equal(JobState.Discarded, (await app.Client.RetryAsync(ids[0]))!.State);
        Assert.Equal("spent", await CallAsync(app, $"SELECT public.{prefix}job_retry({ids[1]})"));
        Assert.Equal(new RetryManyResult(0, 0), await app.Client.RetryManyAsync(new JobFilter { States = [JobState.Discarded] }));
    }

    [Fact]
    public async Task A_retry_another_live_job_holds_the_key_of_is_a_duplicate_and_leaves_the_transaction_usable()
    {
        var prefix = await database.CreateSchemaAsync(sqlFunctions: true);
        await using var app = await TestApp.StartAsync(database, prefix, start: false);
        var first = await app.Client.InsertAsync(new UniqueArgs("c1", "t1"));
        await database.ExecuteAsOwnerAsync($"UPDATE public.{prefix}job SET state = 'discarded', finalized_at = now() WHERE id = {first.Job.Id}");
        var live = await app.Client.InsertAsync(new UniqueArgs("c1", "t2"));
        Assert.False(live.UniqueSkippedAsDuplicate);

        var ex = await Assert.ThrowsAsync<PostgresException>(() => app.Client.RetryAsync(first.Job.Id));
        Assert.Equal(PostgresErrorCodes.UniqueViolation, ex.SqlState);

        await using var connection = await app.DataSource.OpenConnectionAsync();
        await using var transaction = await connection.BeginTransactionAsync();
        await using (var retry = new NpgsqlCommand($"SELECT public.{prefix}job_retry({first.Job.Id})", connection, transaction))
        {
            Assert.Equal("duplicate", await retry.ExecuteScalarAsync());
        }

        await using (var after = new NpgsqlCommand($"SELECT state::text FROM public.{prefix}job WHERE id = {first.Job.Id}", connection, transaction))
        {
            Assert.Equal("discarded", await after.ExecuteScalarAsync());
        }

        await transaction.CommitAsync();
    }

    [Fact]
    public async Task Any_other_unique_violation_propagates()
    {
        var prefix = await database.CreateSchemaAsync(sqlFunctions: true);
        await using var app = await TestApp.StartAsync(database, prefix, start: false);
        await SeedAsync(app, "available");
        var discarded = await SeedAsync(app, "discarded");
        await database.ExecuteAsOwnerAsync($"CREATE UNIQUE INDEX {prefix}one_available ON public.{prefix}job (kind) WHERE state = 'available'");

        var ex = await Assert.ThrowsAsync<PostgresException>(() => CallAsync(app, $"SELECT public.{prefix}job_retry({discarded})"));
        Assert.Equal(PostgresErrorCodes.UniqueViolation, ex.SqlState);
        Assert.Equal($"{prefix}one_available", ex.ConstraintName);
    }

    [Fact]
    public async Task RetryMany_wakes_each_queue_it_made_a_job_available_in_once()
    {
        var prefix = await database.CreateSchemaAsync(sqlFunctions: true);
        await using var app = await TestApp.StartAsync(database, prefix, start: false);
        await using var listener = await Listener.StartAsync(database, prefix);
        var q1 = new InsertOptions { Queue = "q1" };
        foreach (var args in new IJobArgs[] { new RecordArgs("a"), new RecordArgs("b"), new UniqueArgs("c1", "t1") })
        {
            await app.Client.InsertAsync(args, q1);
        }

        await app.Client.InsertAsync(new RecordArgs("c"), new InsertOptions { Queue = "q2" });
        await database.ExecuteAsOwnerAsync($"UPDATE public.{prefix}job SET state = 'discarded', finalized_at = now()");
        await app.Client.InsertAsync(new UniqueArgs("c1", "t2"), new InsertOptions { Queue = "q3" });
        await listener.CollectAsync();

        var result = await app.Client.RetryManyAsync(new JobFilter { States = [JobState.Discarded] });

        Assert.Equal(new RetryManyResult(3, 1), result);
        Assert.Equal(new[] { "q1", "q2" }, listener.Wakes(await listener.CollectAsync()).Order());
    }

    [Fact]
    public async Task A_job_retried_from_sql_or_the_client_starts_without_the_poll()
    {
        var prefix = await database.CreateSchemaAsync(sqlFunctions: true);
        await using var app = await TestApp.StartAsync(database, prefix, o =>
        {
            o.Queues["default"] = new QueueOptions();
            o.FetchPollInterval = TimeSpan.FromMinutes(10);
        }, b => b.AddWorker<RecordArgs, RecordWorker>().AddWorker<BlockArgs, BlockWorker>());
        await StartSentinelAsync(app);

        var sql = await SeedAsync(app, "discarded");
        await CallAsync(app, $"SELECT public.{prefix}job_retry({sql})");
        await app.Recorder.WaitStartedAsync(sql);

        var client = await SeedAsync(app, "discarded");
        await Task.Delay(TimeSpan.FromMilliseconds(300));
        await app.Client.RetryAsync(client);
        await app.Recorder.WaitStartedAsync(client);
    }

    [Fact]
    public async Task Sequence_jobs_rejoin_or_keep_their_place_and_ask_the_leader_to_promote()
    {
        var prefix = await database.CreateSchemaAsync(sqlFunctions: true);
        await using var app = await TestApp.StartAsync(database, prefix, start: false);
        await using var listener = await Listener.StartAsync(database, prefix);
        var options = new InsertOptions { SequenceKey = "s1" };
        var head = (await app.Client.InsertAsync(new RecordArgs("head"), options)).Job;
        var sibling = (await app.Client.InsertAsync(new RecordArgs("sibling"), options)).Job;
        await database.ExecuteAsOwnerAsync($"UPDATE public.{prefix}job SET state = 'scheduled', scheduled_at = now() + interval '1 hour' WHERE id = {head.Id}");
        await listener.CollectAsync();

        // A live head keeps its place.
        Assert.Equal("retried", await CallAsync(app, $"SELECT public.{prefix}job_retry({head.Id})"));
        Assert.Equal(JobState.Available, (await app.Client.GetAsync(head.Id))!.State);
        Assert.Equal(new[] { "default" }, listener.Wakes(await listener.CollectAsync()));

        // A cancelled head frees the sequence, and a retried terminal one rejoins it.
        Assert.Equal("waiting", await CallAsync(app, $"SELECT public.{prefix}job_cancel({head.Id})"));
        var cancelled = await listener.CollectAsync();
        Assert.Equal(new[] { head.SequenceKey }, cancelled.Where(n => n.Channel == listener.Sql.SequenceChannel).Select(n => (string?)n.Payload));

        Assert.Equal("retried", await CallAsync(app, $"SELECT public.{prefix}job_retry({head.Id})"));
        Assert.Equal(JobState.Pending, (await app.Client.GetAsync(head.Id))!.State);
        var rejoined = await listener.CollectAsync();
        Assert.Equal(new[] { (listener.Sql.SequenceChannel, head.SequenceKey) }, rejoined.Select(n => (n.Channel, (string?)n.Payload)));
        Assert.Equal(JobState.Pending, (await app.Client.GetAsync(sibling.Id))!.State);
    }

    [Fact]
    public async Task Wakes_the_queue_a_trigger_stored_and_reports_a_change_a_trigger_skipped_as_none()
    {
        var prefix = await database.CreateSchemaAsync(sqlFunctions: true);
        await using var app = await TestApp.StartAsync(database, prefix, start: false);
        var (rerouted, frozenRetry, frozenCancel) = (await SeedAsync(app, "discarded"), await SeedAsync(app, "discarded"), await SeedAsync(app, "available"));
        await database.ExecuteAsOwnerAsync($$"""
            UPDATE public.{{prefix}}job SET kind = 'frozen' WHERE id IN ({{frozenRetry}}, {{frozenCancel}});
            CREATE FUNCTION public.{{prefix}}route() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF OLD.kind = 'frozen' THEN
                    RETURN NULL;
                END IF;
                NEW.queue := 'rerouted';
                RETURN NEW;
            END $$;
            CREATE TRIGGER route BEFORE UPDATE ON public.{{prefix}}job FOR EACH ROW EXECUTE FUNCTION public.{{prefix}}route();
            """);
        await using var listener = await Listener.StartAsync(database, prefix);

        Assert.Equal("retried", await CallAsync(app, $"SELECT public.{prefix}job_retry({rerouted})"));
        Assert.Equal(new[] { "rerouted" }, listener.Wakes(await listener.CollectAsync()));

        Assert.Null(await CallAsync(app, $"SELECT public.{prefix}job_retry({frozenRetry})"));
        Assert.Null(await CallAsync(app, $"SELECT public.{prefix}job_cancel({frozenCancel})"));
        Assert.Empty(await listener.CollectAsync());
    }

    /// <summary>A job in <paramref name="state"/>, put there by the owner so nothing is notified.</summary>
    private async Task<long> SeedAsync(TestApp app, string state)
    {
        var id = await database.ScalarAsOwnerAsync<long>($$"""
            INSERT INTO public.{{app.Prefix}}job (args, kind, max_attempts, queue, priority, tags, metadata, partition_key)
            VALUES ('{"value": "seed"}', 'record', 3, 'default', 2, '{keep-me}', '{"keep": [1]}', 'p1') RETURNING id
            """);
        var set = state switch
        {
            "available" => "state = 'available', scheduled_at = now() - interval '1 minute'",
            "available_later" => "state = 'available', scheduled_at = now() + interval '1 hour'",
            "scheduled" => "state = 'scheduled', scheduled_at = now() + interval '1 hour'",
            "retryable" => "state = 'retryable', attempt = 1, attempted_at = now(), scheduled_at = now() + interval '1 hour'",
            "running" => "state = 'running', attempt = 1, attempted_at = now(), attempted_by = '{node}'",
            "completed" => "state = 'completed', attempt = 1, attempted_at = now(), finalized_at = now()",
            "discarded" => "state = 'discarded', attempt = 3, attempted_at = now(), finalized_at = now(), attempted_by = '{node}', errors = ARRAY['{\"attempt\": 3, \"error\": \"boom\", \"at\": \"2026-01-01T00:00:00Z\"}'::jsonb]",
            "cancelled" => "state = 'cancelled', finalized_at = now(), metadata = metadata || '{\"cancel_attempted_at\": \"2026-01-01T00:00:00Z\"}'",
            _ => throw new ArgumentOutOfRangeException(nameof(state)),
        };
        await database.ExecuteAsOwnerAsync($"UPDATE public.{app.Prefix}job SET {set} WHERE id = {id}");
        return id;
    }

    /// <summary>
    /// Runs <paramref name="action"/> while another transaction holds the job's row to complete it, then commits that,
    /// so the action waits for the lock and acts on the completed row.
    /// </summary>
    private async Task<T> BehindCompletionAsync<T>(string prefix, long id, Func<Task<T>> action)
    {
        await using var worker = new NpgsqlConnection(database.OwnerConnectionString);
        await worker.OpenAsync();
        await using var transaction = await worker.BeginTransactionAsync();
        await using (var complete = new NpgsqlCommand(
            $"UPDATE public.{prefix}job SET state = 'completed', finalized_at = now() WHERE id = {id}", worker, transaction))
        {
            await complete.ExecuteNonQueryAsync();
        }

        var acting = action();
        await WaitBlockedAsync(worker);
        await transaction.CommitAsync();
        return await acting;
    }

    private async Task WaitBlockedAsync(NpgsqlConnection holder)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        while (await database.ScalarAsOwnerAsync<long>(
            $"SELECT count(*) FROM pg_stat_activity WHERE {holder.ProcessID} = ANY(pg_blocking_pids(pid))") == 0)
        {
            await Task.Delay(20, timeout.Token);
        }
    }

    private static async Task<string?> CallAsync(TestApp app, string sql)
    {
        await using var connection = await app.DataSource.OpenConnectionAsync();
        await using var command = new NpgsqlCommand(sql, connection);
        return await command.ExecuteScalarAsync() as string;
    }

    /// <summary>The whole row but its id and times, which twins can't share; times only as set or not.</summary>
    private static object Comparable(JobRow row)
    {
        var metadata = System.Text.Json.Nodes.JsonNode.Parse(row.Metadata.GetRawText())!.AsObject();
        if (metadata.ContainsKey("cancel_attempted_at"))
        {
            metadata["cancel_attempted_at"] = "set";
        }

        return new
        {
            row.State,
            row.Attempt,
            row.MaxAttempts,
            Attempted = row.AttemptedAt is not null,
            AttemptedBy = string.Join(",", row.AttemptedBy),
            Finalized = row.FinalizedAt is not null,
            DueNow = row.ScheduledAt <= DateTimeOffset.UtcNow.AddSeconds(5) && row.ScheduledAt >= DateTimeOffset.UtcNow.AddSeconds(-30),
            row.Priority,
            Args = row.Args.GetRawText(),
            Errors = string.Join(",", row.Errors.Select(e => e.Error)),
            row.Kind,
            Metadata = metadata.ToJsonString(),
            row.Queue,
            Tags = string.Join(",", row.Tags),
            row.SequenceKey,
            row.PartitionKey,
        };
    }

    /// <summary>The notifications with the job's own id replaced, so twins' can be compared.</summary>
    private static string[] Normalized(IEnumerable<Listener.Notification> notifications, long id) =>
    [
        .. notifications.Select(n =>
        {
            using var payload = JsonDocument.Parse(n.Payload.StartsWith('{') ? n.Payload : JsonSerializer.Serialize(n.Payload));
            var fields = payload.RootElement.ValueKind == JsonValueKind.Object
                ? payload.RootElement.EnumerateObject().OrderBy(p => p.Name, StringComparer.Ordinal)
                    .Select(p => p.Name == "job_id" ? $"job_id={(p.Value.GetInt64() == id ? "self" : "other")}" : $"{p.Name}={p.Value}")
                : [payload.RootElement.ToString()];
            return $"{n.Channel}:{string.Join(",", fields)}";
        }),
    ];
}
