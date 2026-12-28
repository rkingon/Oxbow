using System.Text.Json;
using System.Threading.Channels;
using Npgsql;
using Oxbow.Internal;

namespace Oxbow.IntegrationTests;

/// <summary>A connection LISTENing on Oxbow's channels for a prefix, recording what arrives.</summary>
public sealed class Listener : IAsyncDisposable
{
    private const string MarkerChannel = "oxbow_test_marker";

    private readonly NpgsqlConnection _connection;
    private readonly string _connectionString;
    private readonly CancellationTokenSource _stop = new();
    private readonly Channel<Notification> _received = Channel.CreateUnbounded<Notification>();
    private readonly Task _loop;

    private Listener(NpgsqlConnection connection, string connectionString, string schema, string prefix)
    {
        _connection = connection;
        _connectionString = connectionString;
        Sql = new OxbowSql(schema, prefix);
        _connection.Notification += (_, e) => _received.Writer.TryWrite(new Notification(e.Channel, e.Payload));
        _loop = LoopAsync();
    }

    internal OxbowSql Sql { get; }

    public static async Task<Listener> StartAsync(PostgresFixture database, string prefix, string schema = "public")
    {
        var connection = new NpgsqlConnection(database.OwnerConnectionString);
        await connection.OpenAsync();
        var sql = new OxbowSql(schema, prefix);
        foreach (var channel in new[] { sql.InsertChannel, sql.ControlChannel, sql.SequenceChannel, MarkerChannel })
        {
            await using var listen = new NpgsqlCommand($"LISTEN {Identifiers.Quote(channel)}", connection);
            await listen.ExecuteNonQueryAsync();
        }

        return new Listener(connection, database.OwnerConnectionString, schema, prefix);
    }

    /// <summary>
    /// Everything received before a marker sent now. Postgres delivers notifications in commit order, so that's every
    /// one committed before the call.
    /// </summary>
    public async Task<IReadOnlyList<Notification>> CollectAsync()
    {
        var marker = Guid.NewGuid().ToString("N");
        await using (var sender = new NpgsqlConnection(_connectionString))
        {
            await sender.OpenAsync();
            await using var notify = new NpgsqlCommand("SELECT pg_notify(@channel, @marker)", sender);
            notify.Parameters.AddWithValue("channel", MarkerChannel);
            notify.Parameters.AddWithValue("marker", marker);
            await notify.ExecuteNonQueryAsync();
        }

        var received = new List<Notification>();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        while (true)
        {
            var next = await _received.Reader.ReadAsync(timeout.Token);
            if (next.Channel == MarkerChannel)
            {
                if (next.Payload == marker)
                {
                    return received;
                }

                continue;
            }

            received.Add(next);
        }
    }

    /// <summary>Waits for a wake-up of <paramref name="queue"/>, for one sent after a change others can already see.</summary>
    public async Task WaitForWakeAsync(string queue)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        while (!Wakes(await CollectAsync()).Contains(queue))
        {
            await Task.Delay(50, timeout.Token);
        }
    }

    /// <summary>The queues named by insert wake-ups among <paramref name="notifications"/>.</summary>
    public IReadOnlyList<string> Wakes(IEnumerable<Notification> notifications) =>
        [.. notifications.Where(n => n.Channel == Sql.InsertChannel).Select(n => JsonDocument.Parse(n.Payload).RootElement.GetProperty("queue").GetString()!)];

    public async ValueTask DisposeAsync()
    {
        await _stop.CancelAsync();
        try
        {
            await _loop;
        }
        catch (OperationCanceledException)
        {
        }

        await _connection.DisposeAsync();
        _stop.Dispose();
    }

    private async Task LoopAsync()
    {
        while (!_stop.IsCancellationRequested)
        {
            await _connection.WaitAsync(_stop.Token);
        }
    }

    public sealed record Notification(string Channel, string Payload);
}
