using System.Text.Json;
using System.Text.Json.Nodes;
using Npgsql;

namespace Oxbow.IntegrationTests;

/// <summary>
/// <c>{prefix}job_insert</c>, held to the client's insert: the same row for the same options, the same wake-up, and the
/// caller's privileges.
/// </summary>
public sealed class SqlInsertTests(PostgresFixture database)
{
    private static readonly DateTimeOffset Past = new DateTimeOffset(2026, 1, 2, 3, 4, 5, TimeSpan.Zero).AddTicks(6_789_120);

    public static TheoryData<string> Cases => ["defaults", "queue_and_priority", "max_attempts", "past", "future", "tags_and_metadata", "partition_key"];

    [Theory]
    [MemberData(nameof(Cases))]
    public async Task Inserts_the_row_the_client_inserts_for_the_same_options(string name)
    {
        var future = DateTimeOffset.UtcNow.AddHours(1);
        var (options, sql) = name switch
        {
            "defaults" => ((InsertOptions?)null, ""),
            "queue_and_priority" => (new InsertOptions { Queue = "q1", Priority = 3 }, ", queue => 'q1', priority => 3"),
            "max_attempts" => (new InsertOptions { MaxAttempts = 7 }, ""),
            "past" => (new InsertOptions { ScheduledAt = Past }, ", scheduled_at => @scheduled_at"),
            "future" => (new InsertOptions { ScheduledAt = future }, ", scheduled_at => @scheduled_at"),
            "tags_and_metadata" => (
                new InsertOptions { Tags = ["a-b", "c_d"], Metadata = new JsonObject { ["x"] = 1, ["y"] = "z" } },
                """, tags => '{"a-b","c_d"}', metadata => '{"x": 1, "y": "z"}'"""),
            "partition_key" => (new InsertOptions { PartitionKey = "tenant-1" }, ", partition_key => 'tenant-1'"),
            _ => throw new ArgumentOutOfRangeException(nameof(name)),
        };

        var prefix = await database.CreateSchemaAsync(sqlFunctions: true);
        await using var app = await TestApp.StartAsync(database, prefix, start: false);
        await using var connection = await app.DataSource.OpenConnectionAsync();
        await using var transaction = await connection.BeginTransactionAsync();
        var expected = (await app.Client.InsertAsync(connection, transaction, new RecordArgs("x"), options)).Job;
        await using var insert = new NpgsqlCommand(
            $"SELECT public.{prefix}job_insert(kind => 'record', args => @args::jsonb, max_attempts => @max_attempts{sql})", connection, transaction);
        insert.Parameters.AddWithValue("args", expected.Args.GetRawText());
        insert.Parameters.AddWithValue("max_attempts", expected.MaxAttempts);
        insert.Parameters.Add(Timestamp("scheduled_at", options?.ScheduledAt));
        var id = (long)(await insert.ExecuteScalarAsync())!;
        await transaction.CommitAsync();

        var actual = (await app.Client.GetAsync(id))!;
        Assert.Equal(Comparable(expected), Comparable(actual));
        if (options?.ScheduledAt is { } at)
        {
            Assert.Equal(at.UtcTicks / 10, actual.ScheduledAt.UtcTicks / 10);
        }
        else
        {
            Assert.InRange(actual.ScheduledAt - expected.ScheduledAt, TimeSpan.Zero, TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task Wakes_the_queue_on_the_clients_channel_with_its_payload_and_a_scheduled_job_wakes_nothing()
    {
        var prefix = await database.CreateSchemaAsync(sqlFunctions: true);
        await using var app = await TestApp.StartAsync(database, prefix, start: false);
        await using var listener = await Listener.StartAsync(database, prefix);

        await InTransactionAsync(app, (c, t) => app.Client.InsertAsync(c, t, new RecordArgs("x"), new InsertOptions { Queue = "q1" }));
        var client = await listener.CollectAsync();
        await InTransactionAsync(app, (c, t) => ScalarAsync(c, t, $"SELECT public.{prefix}job_insert('record', '{{}}', 25, 'q1')"));
        var function = await listener.CollectAsync();
        await InTransactionAsync(app, (c, t) => ScalarAsync(c, t, $"SELECT public.{prefix}job_insert('record', '{{}}', 25, 'q1', scheduled_at => now() + interval '1 hour')"));
        var scheduled = await listener.CollectAsync();

        Assert.Equal(new[] { "q1" }, listener.Wakes(client));
        Assert.Equal(client.Select(n => n.Channel), function.Select(n => n.Channel));
        Assert.Equal(listener.Wakes(client), listener.Wakes(function));
        Assert.Empty(scheduled);
    }

    [Fact]
    public async Task A_job_committed_in_the_callers_transaction_starts_without_the_poll()
    {
        var prefix = await database.CreateSchemaAsync(sqlFunctions: true);
        await using var app = await TestApp.StartAsync(database, prefix, o =>
        {
            o.Queues["default"] = new QueueOptions();
            o.FetchPollInterval = TimeSpan.FromMinutes(10);
        }, b => b.AddWorker<RecordArgs, RecordWorker>().AddWorker<BlockArgs, BlockWorker>());
        await StartSentinelAsync(app);

        var id = await InTransactionAsync(app, (c, t) => ScalarAsync(c, t, $$"""SELECT public.{{prefix}}job_insert('record', '{"value": "sql"}', 25)"""));
        await app.Recorder.WaitStartedAsync(id);
    }

    [Fact]
    public async Task Classifies_a_scheduled_time_by_the_clock_at_the_call_not_the_transactions_start()
    {
        var prefix = await database.CreateSchemaAsync(sqlFunctions: true);
        await using var app = await TestApp.StartAsync(database, prefix, start: false);
        await using var listener = await Listener.StartAsync(database, prefix);
        await using var connection = await app.DataSource.OpenConnectionAsync();
        await using var transaction = await connection.BeginTransactionAsync();
        await ScalarAsync(connection, transaction, "SELECT now()");
        await ScalarAsync(connection, transaction, "SELECT pg_sleep(0.5)");
        var id = await ScalarAsync(connection, transaction,
            $"SELECT public.{prefix}job_insert('record', '{{}}', 25, scheduled_at => now() + interval '250 milliseconds')");
        await using (var read = new NpgsqlCommand(
            $"SELECT state::text, scheduled_at = now() + interval '250 milliseconds' FROM public.{prefix}job WHERE id = {id}", connection, transaction))
        await using (var reader = await read.ExecuteReaderAsync())
        {
            await reader.ReadAsync();
            Assert.Equal("available", reader.GetString(0));
            Assert.True(reader.GetBoolean(1));
        }

        await transaction.CommitAsync();
        Assert.Equal(new[] { "default" }, listener.Wakes(await listener.CollectAsync()));
    }

    public static TheoryData<string, string> Invalid => new()
    {
        { "kind", "NULL" },
        { "kind", "'  '" },
        { "kind", "repeat('k', 128)" },
        { "args", "NULL" },
        { "args", "'\"oxbow:enc:v1:x\"'" },
        { "args", "'[1]'" },
        { "max_attempts", "NULL" },
        { "max_attempts", "0" },
        { "max_attempts", "32768" },
        { "queue", "NULL" },
        { "queue", "''" },
        { "queue", "' '" },
        { "queue", "'*'" },
        { "queue", "repeat('q', 128)" },
        { "priority", "NULL" },
        { "priority", "0" },
        { "priority", "5" },
        { "tags", "NULL" },
        { "tags", "'{{a-b,c-d}}'" },
        { "tags", "'{ab}'" },
        { "tags", "'{NULL}'" },
        { "tags", "'{\"a b c\"}'" },
        { "tags", "ARRAY[repeat('t', 256)]" },
        { "metadata", "NULL" },
        { "metadata", "'[]'" },
        { "partition_key", "''" },
        { "partition_key", "repeat('p', 256)" },
    };

    [Theory]
    [MemberData(nameof(Invalid))]
    public async Task Refuses_what_the_client_refuses(string parameter, string value)
    {
        var prefix = await database.CreateSchemaAsync();
        var arguments = new Dictionary<string, string> { ["kind"] = "'record'", ["args"] = "'{}'", ["max_attempts"] = "25" };
        arguments[parameter] = value;
        var call = string.Join(", ", arguments.Select(a => $"{a.Key} => {a.Value}"));

        var ex = await Assert.ThrowsAsync<PostgresException>(() =>
            database.ExecuteAsOwnerAsync($"SELECT public.{prefix}job_insert({call})"));
        Assert.Equal(PostgresErrorCodes.InvalidParameterValue, ex.SqlState);
    }

    [Fact]
    public async Task Accepts_the_bounds_the_client_accepts()
    {
        var prefix = await database.CreateSchemaAsync();
        await database.ExecuteAsOwnerAsync($"""
            SELECT public.{prefix}job_insert(repeat('k', 127), '{"{}"}', 32767, repeat('q', 127), 4,
                tags => ARRAY['abc', repeat('t', 255)], partition_key => repeat('p', 255));
            SELECT public.{prefix}job_insert('k', '{"{}"}', 1, priority => 1, partition_key => 'p');
            """);
        Assert.Equal(2L, await database.ScalarAsOwnerAsync<long>($"SELECT count(*) FROM public.{prefix}job"));
    }

    [Fact]
    public async Task Works_in_a_custom_schema_and_prefix_and_wakes_their_channel()
    {
        var schema = $"sqlfn_{Guid.NewGuid():N}"[..20];
        const string prefix = "x_";
        await database.ExecuteSerializedAsOwnerAsync($"CREATE SCHEMA {schema}");
        foreach (var migration in OxbowSchema.GetMigrations(0, schema: schema, tablePrefix: prefix))
        {
            await database.ExecuteAsOwnerAsync(migration.Sql);
        }

        await using var listener = await Listener.StartAsync(database, prefix, schema);
        var id = await database.ScalarAsOwnerAsync<long>($"SELECT {schema}.{prefix}job_insert('record', '{{}}', 3, 'custom')");

        Assert.Equal(1L, await database.ScalarAsOwnerAsync<long>($"SELECT count(*) FROM {schema}.{prefix}job WHERE id = {id} AND queue = 'custom'"));
        var notifications = await listener.CollectAsync();
        Assert.Equal($"{schema}.{prefix}insert", Assert.Single(notifications).Channel);
        Assert.Equal(new[] { "custom" }, listener.Wakes(notifications));
    }

    [Fact]
    public async Task Runs_as_its_caller_with_a_pinned_search_path_and_no_grant_to_public()
    {
        var prefix = await database.CreateSchemaAsync();
        Assert.True(await database.ScalarAsOwnerAsync<bool>($"""
            SELECT count(*) = 3
                AND bool_and(NOT prosecdef)
                AND bool_and(proconfig = ARRAY['search_path=pg_catalog, pg_temp'])
                AND NOT bool_or(has_function_privilege('{PostgresFixture.TenantRole}', oid, 'EXECUTE'))
                AND NOT bool_or(has_function_privilege('{PostgresFixture.AppRole}', oid, 'EXECUTE'))
            FROM pg_proc
            WHERE pronamespace = 'public'::regnamespace
              AND proname IN ('{prefix}job_insert', '{prefix}job_cancel', '{prefix}job_retry')
            """));

        var insert = $"SELECT public.{prefix}job_insert('record', '{{}}', 3)";
        await AssertDeniedAsync(database.TenantConnectionString, insert);
        await AssertDeniedAsync(database.AppConnectionString, insert);

        await database.ExecuteSerializedAsOwnerAsync($"""
            GRANT EXECUTE ON FUNCTION public.{prefix}job_insert(text, jsonb, integer, text, integer, timestamptz, text[], jsonb, text)
                TO {PostgresFixture.AppRole}, {PostgresFixture.TenantRole};
            """);
        await ExecuteAsync(database.AppConnectionString, insert);

        // EXECUTE confers nothing: without the job table's own grants, the insert is refused.
        await AssertDeniedAsync(database.TenantConnectionString, insert);
    }

    [Fact]
    public async Task A_security_definer_function_enqueues_for_a_role_with_no_grants_and_the_job_starts_at_once()
    {
        var prefix = await database.CreateSchemaAsync();
        await database.ExecuteSerializedAsOwnerAsync($$"""
            CREATE FUNCTION public.{{prefix}}enqueue_for_tenant(value text) RETURNS bigint
            LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog
            AS $$ SELECT public.{{prefix}}job_insert('record', jsonb_build_object('value', value), 3) $$;
            REVOKE ALL ON FUNCTION public.{{prefix}}enqueue_for_tenant(text) FROM PUBLIC;
            GRANT EXECUTE ON FUNCTION public.{{prefix}}enqueue_for_tenant(text) TO {{PostgresFixture.TenantRole}};
            """);
        await using var app = await TestApp.StartAsync(database, prefix, o =>
        {
            o.Queues["default"] = new QueueOptions();
            o.FetchPollInterval = TimeSpan.FromMinutes(10);
        }, b => b.AddWorker<RecordArgs, RecordWorker>().AddWorker<BlockArgs, BlockWorker>());
        await StartSentinelAsync(app);

        long id;
        await using (var tenant = new NpgsqlConnection(database.TenantConnectionString))
        {
            await tenant.OpenAsync();
            await using var transaction = await tenant.BeginTransactionAsync();
            id = await ScalarAsync(tenant, transaction, $"SELECT public.{prefix}enqueue_for_tenant('tenant')");
            await transaction.CommitAsync();
        }

        await app.Recorder.WaitStartedAsync(id);
    }

    [Fact]
    public async Task Row_level_security_and_column_grants_on_the_job_table_hold_for_inserts_through_it()
    {
        var prefix = await database.CreateSchemaAsync();
        var role = $"{prefix}restricted";
        await database.ExecuteSerializedAsOwnerAsync($"""
            CREATE ROLE {role} LOGIN PASSWORD 'restricted' NOSUPERUSER;
            GRANT USAGE ON SCHEMA public TO {role};
            GRANT INSERT (args, kind, max_attempts, metadata, priority, queue, scheduled_at, state, tags, unique_key, unique_states,
                batch_id, sequence_key, sequence_continue_on, partition_key) ON public.{prefix}job TO {role};
            GRANT SELECT ON public.{prefix}job TO {role};
            GRANT USAGE ON SEQUENCE public.{prefix}job_id_seq TO {role};
            GRANT EXECUTE ON FUNCTION public.{prefix}job_insert(text, jsonb, integer, text, integer, timestamptz, text[], jsonb, text) TO {role};
            ALTER TABLE public.{prefix}job ENABLE ROW LEVEL SECURITY;
            CREATE POLICY admitted ON public.{prefix}job FOR INSERT TO {role} WITH CHECK (kind = 'allowed');
            CREATE POLICY visible ON public.{prefix}job FOR SELECT TO {role} USING (true);
            """);
        var connectionString = new NpgsqlConnectionStringBuilder(database.OwnerConnectionString) { Username = role, Password = "restricted" }.ConnectionString;

        await ExecuteAsync(connectionString, $"SELECT public.{prefix}job_insert('allowed', '{{}}', 3)");
        var ex = await Assert.ThrowsAsync<PostgresException>(() =>
            ExecuteAsync(connectionString, $"SELECT public.{prefix}job_insert('refused', '{{}}', 3)"));
        Assert.Equal(PostgresErrorCodes.InsufficientPrivilege, ex.SqlState);
        Assert.Equal(1L, await database.ScalarAsOwnerAsync<long>($"SELECT count(*) FROM public.{prefix}job"));
    }

    [Fact]
    public async Task Wakes_the_queue_a_trigger_stored_and_nothing_for_a_row_a_trigger_skipped()
    {
        var prefix = await database.CreateSchemaAsync();
        await database.ExecuteAsOwnerAsync($$"""
            CREATE FUNCTION public.{{prefix}}route() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF NEW.kind = 'skip' THEN
                    RETURN NULL;
                END IF;
                NEW.queue := 'rerouted';
                RETURN NEW;
            END $$;
            CREATE TRIGGER route BEFORE INSERT ON public.{{prefix}}job FOR EACH ROW EXECUTE FUNCTION public.{{prefix}}route();
            """);
        await using var listener = await Listener.StartAsync(database, prefix);

        await database.ExecuteAsOwnerAsync($"SELECT public.{prefix}job_insert('reroute', '{{}}', 3)");
        Assert.Equal(new[] { "rerouted" }, listener.Wakes(await listener.CollectAsync()));

        Assert.Null(await database.ScalarAsOwnerAsync<long?>($"SELECT public.{prefix}job_insert('skip', '{{}}', 3)"));
        Assert.Empty(await listener.CollectAsync());
    }

    private static object Comparable(JobRow row)
    {
        var metadata = JsonNode.Parse(row.Metadata.GetRawText())!.AsObject();
        metadata.Remove("traceparent");
        return new
        {
            row.State,
            row.Attempt,
            row.MaxAttempts,
            row.AttemptedAt,
            row.FinalizedAt,
            row.Priority,
            Args = row.Args.GetRawText(),
            row.Kind,
            Metadata = metadata.ToJsonString(),
            row.Queue,
            Tags = string.Join(",", row.Tags),
            row.SequenceKey,
            row.PartitionKey,
            row.BatchId,
        };
    }

    private static NpgsqlParameter Timestamp(string name, DateTimeOffset? value) =>
        new(name, NpgsqlTypes.NpgsqlDbType.TimestampTz) { Value = value is { } at ? at.UtcDateTime : DBNull.Value };

    /// <summary>
    /// Starts a job that never finishes, once the producer's first fetch has run: with no completion to trigger another,
    /// only a wake-up starts the next job.
    /// </summary>
    internal static async Task StartSentinelAsync(TestApp app)
    {
        var sentinel = await InTransactionAsync(app, (c, t) => app.Client.InsertAsync(c, t, new BlockArgs()));
        await app.Recorder.WaitStartedAsync(sentinel.Job.Id);
    }

    internal static async Task<T> InTransactionAsync<T>(TestApp app, Func<NpgsqlConnection, NpgsqlTransaction, Task<T>> action)
    {
        await using var connection = await app.DataSource.OpenConnectionAsync();
        await using var transaction = await connection.BeginTransactionAsync();
        var result = await action(connection, transaction);
        await transaction.CommitAsync();
        return result;
    }

    internal static async Task<long> ScalarAsync(NpgsqlConnection connection, NpgsqlTransaction? transaction, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection, transaction);
        return await command.ExecuteScalarAsync() is long id ? id : 0;
    }

    internal static async Task ExecuteAsync(string connectionString, string sql)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }

    private static async Task AssertDeniedAsync(string connectionString, string sql)
    {
        var ex = await Assert.ThrowsAsync<PostgresException>(() => ExecuteAsync(connectionString, sql));
        Assert.Equal(PostgresErrorCodes.InsufficientPrivilege, ex.SqlState);
    }
}
