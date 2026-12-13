using System.Diagnostics;
using System.Text.Json;
using System.Threading.Channels;
using Microsoft.Extensions.Logging;
using Npgsql;
using Oxbow.Internal;

namespace Oxbow.Processing;

/// <summary>River's leader election: one row in the leader table, held by re-electing before its TTL runs out.</summary>
internal sealed class Elector(OxbowRuntime runtime, ILogger logger)
{
    private readonly TimeSpan _electInterval = runtime.Options.ElectInterval;
    private static readonly TimeSpan TrustMargin = TimeSpan.FromSeconds(1);

    private TimeSpan Ttl => _electInterval + TimeSpan.FromSeconds(10);

    private readonly Channel<bool> _wake = Channel.CreateBounded<bool>(
        new BoundedChannelOptions(1) { FullMode = BoundedChannelFullMode.DropWrite });

    // Stopwatch timestamp until which a lease is known held, by this node or another; 0 if none has been.
    private long _heldUntil;

    public bool IsLeader { get; private set; }

    internal long HeldUntil => Interlocked.Read(ref _heldUntil);

    /// <summary>
    /// Present while a lease is known held; otherwise reads the lease, so a node that can't elect (or has stopped)
    /// still sees another's. Throws if the leader table can't be read.
    /// </summary>
    public async ValueTask<LeaderPresence> PresenceAsync(long launchedAt, CancellationToken cancellationToken)
    {
        var started = Stopwatch.GetTimestamp();
        if (started < Interlocked.Read(ref _heldUntil))
        {
            return LeaderPresence.Present;
        }

        var command = runtime.DataSource.CreateCommand(runtime.Sql.LeaderRemaining);
        double? remaining;
        await using (command.ConfigureAwait(false))
        {
            remaining = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) as double?;
        }

        if (remaining > 0)
        {
            Extend(started + ToTimestamp(TimeSpan.FromSeconds(remaining.Value)));
        }

        return Judge(remaining, Interlocked.Read(ref _heldUntil), launchedAt, Stopwatch.GetTimestamp(), ToTimestamp(Ttl), ToTimestamp(HandoffGrace));
    }

    // A lapsed or resigned lease is taken by the next candidate's attempt, within a jittered interval of it.
    private TimeSpan HandoffGrace => (_electInterval * 1.2) + TrustMargin;

    /// <summary>
    /// Judges a read of the lease: the seconds it has left (negative once lapsed but not yet replaced), or null with no
    /// lease. A lease lapsed for less than a handoff is still Present; with none found, Unknown for a lease's length
    /// from launch, as the first attempts may still be under way, and Absent after. Stopwatch timestamps;
    /// <paramref name="heldUntil"/> 0 when none was known held.
    /// </summary>
    internal static LeaderPresence Judge(double? remaining, long heldUntil, long launchedAt, long now, long lease, long grace)
    {
        if (remaining > 0)
        {
            return LeaderPresence.Present;
        }

        long? lapsedFor = remaining is { } lapsed ? ToTimestamp(TimeSpan.FromSeconds(-lapsed)) : heldUntil != 0 ? now - heldUntil : null;
        return lapsedFor < grace ? LeaderPresence.Present
            : now - launchedAt < lease ? LeaderPresence.Unknown
            : LeaderPresence.Absent;
    }

    /// <summary>A leader resigned; try to take over now rather than at the next interval.</summary>
    public void OnLeadershipNotification(string payload)
    {
        var notification = JsonSerializer.Deserialize(payload, OxbowJsonContext.Default.ControlPayload);
        if (notification?.Action == "resigned")
        {
            Released();
            _wake.Writer.TryWrite(true);
        }
    }

    public async Task RunAsync(Func<CancellationToken, Task> leaderWork, CancellationToken cancellationToken)
    {
        var failures = 0;
        while (!cancellationToken.IsCancellationRequested)
        {
            DateTimeOffset? electedAt;
            var attemptStarted = Stopwatch.GetTimestamp();
            try
            {
                (electedAt, var held) = await AttemptElectAsync(cancellationToken).ConfigureAwait(false);
                failures = 0;
                if (held is { } remaining)
                {
                    Extend(attemptStarted + ToTimestamp(remaining));
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception ex)
            {
                Log.ElectionFailed(logger, ex);
                await Backoff.DelayAsync(Backoff.For(++failures), cancellationToken).ConfigureAwait(false);
                continue;
            }

            if (electedAt is null)
            {
                await WaitForNextAttemptAsync(cancellationToken).ConfigureAwait(false);
                continue;
            }

            await LeadAsync(electedAt.Value, attemptStarted, leaderWork, cancellationToken).ConfigureAwait(false);
        }
    }

    private async Task LeadAsync(
        DateTimeOffset electedAt,
        long attemptStarted,
        Func<CancellationToken, Task> leaderWork,
        CancellationToken cancellationToken)
    {
        IsLeader = true;
        Log.GainedLeadership(logger, runtime.ClientId);
        using var leaderSource = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var work = Task.Run(() => leaderWork(leaderSource.Token), CancellationToken.None);
        var trustedUntil = attemptStarted + ToTimestamp(Ttl - TrustMargin);
        try
        {
            while (true)
            {
                await Task.Delay(_electInterval, cancellationToken).ConfigureAwait(false);
                var reelectStarted = Stopwatch.GetTimestamp();
                try
                {
                    if (!await AttemptReelectAsync(electedAt, cancellationToken).ConfigureAwait(false))
                    {
                        break;
                    }

                    trustedUntil = reelectStarted + ToTimestamp(Ttl - TrustMargin);
                    Extend(reelectStarted + ToTimestamp(Ttl));
                }
                catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
                {
                    Log.ElectionFailed(logger, ex);
                    if (Stopwatch.GetTimestamp() >= trustedUntil)
                    {
                        break;
                    }
                }
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
        }

        await leaderSource.CancelAsync().ConfigureAwait(false);
        try
        {
            await work.ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
        }
#pragma warning disable CA1031 // A failed term must not stop the elector; the next term restarts maintenance.
        catch (Exception ex)
#pragma warning restore CA1031
        {
            Log.MaintenanceFailed(logger, ex, "leader");
        }

        IsLeader = false;
        Log.LostLeadership(logger, runtime.ClientId);
        if (cancellationToken.IsCancellationRequested)
        {
            await ResignAsync(electedAt).ConfigureAwait(false);
            Released();
        }
    }

    private async Task WaitForNextAttemptAsync(CancellationToken cancellationToken)
    {
        using var delay = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        delay.CancelAfter(Backoff.Jitter(_electInterval, 0.2));
        try
        {
            await _wake.Reader.ReadAsync(delay.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
        }
    }

    /// <summary>
    /// When this node was elected, if it was, and how long the lease it now holds or found held has left (as read, which
    /// is after the attempt started, so the deadline it gives errs early); null if the lease was released before it
    /// could be read.
    /// </summary>
    private async Task<(DateTimeOffset? ElectedAt, TimeSpan? Held)> AttemptElectAsync(CancellationToken cancellationToken)
    {
        var connection = await runtime.DataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using (connection.ConfigureAwait(false))
        {
            var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
            await using (transaction.ConfigureAwait(false))
            {
                var deleteExpired = new NpgsqlCommand(runtime.Sql.LeaderDeleteExpired, connection, transaction);
                await using (deleteExpired.ConfigureAwait(false))
                {
                    await deleteExpired.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                }

                var elect = new NpgsqlCommand(runtime.Sql.LeaderAttemptElect, connection, transaction);
                await using (elect.ConfigureAwait(false))
                {
                    elect.Parameters.AddWithValue("leader_id", runtime.ClientId);
                    elect.Parameters.AddWithValue("ttl", Ttl.TotalSeconds);
                    if (await elect.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is DateTime at)
                    {
                        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                        return (new DateTimeOffset(at, TimeSpan.Zero), Ttl);
                    }
                }

                // Expired leases were deleted first, so the conflict was another node's live lease. A new statement's
                // snapshot sees it even if it was inserted while the insert ran.
                var remaining = new NpgsqlCommand(runtime.Sql.LeaderRemaining, connection, transaction);
                await using (remaining.ConfigureAwait(false))
                {
                    var seconds = await remaining.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
                    await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                    return (null, seconds is double s ? TimeSpan.FromSeconds(s) : null);
                }
            }
        }
    }

    private async Task<bool> AttemptReelectAsync(DateTimeOffset electedAt, CancellationToken cancellationToken)
    {
        var command = runtime.DataSource.CreateCommand(runtime.Sql.LeaderAttemptReelect);
        await using (command.ConfigureAwait(false))
        {
            command.Parameters.AddWithValue("leader_id", runtime.ClientId);
            command.Parameters.AddWithValue("elected_at", electedAt);
            command.Parameters.AddWithValue("ttl", Ttl.TotalSeconds);
            return await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is not null;
        }
    }

    private async Task ResignAsync(DateTimeOffset electedAt)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        try
        {
            var command = runtime.DataSource.CreateCommand(runtime.Sql.LeaderResign);
            await using (command.ConfigureAwait(false))
            {
                command.Parameters.AddWithValue("leader_id", runtime.ClientId);
                command.Parameters.AddWithValue("elected_at", electedAt);
                command.Parameters.AddWithValue("channel", runtime.Sql.LeadershipChannel);
                await command.ExecuteNonQueryAsync(timeout.Token).ConfigureAwait(false);
            }
        }
        catch (Exception ex) when (ex is NpgsqlException or OperationCanceledException)
        {
            // The row expires on its own; resigning only speeds up the handover.
            Log.ElectionFailed(logger, ex);
        }
    }

    // A resigned lease is no longer held: the handoff grace runs from now, not from when it would have expired.
    private void Released() => Interlocked.Exchange(ref _heldUntil, Stopwatch.GetTimestamp());

    private void Extend(long heldUntil)
    {
        var known = Interlocked.Read(ref _heldUntil);
        while (heldUntil > known && Interlocked.CompareExchange(ref _heldUntil, heldUntil, known) is var seen && seen != known)
        {
            known = seen;
        }
    }

    internal static long ToTimestamp(TimeSpan duration) => (long)(duration.TotalSeconds * Stopwatch.Frequency);
}
