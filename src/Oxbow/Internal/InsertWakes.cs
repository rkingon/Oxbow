using System.Collections.Concurrent;
using System.Text.Json;
using Microsoft.Extensions.Logging;
using Oxbow.Processing;

namespace Oxbow.Internal;

/// <summary>
/// Coalesces the insert NOTIFYs of Oxbow's own transactions to one per queue per fetch cooldown, because each NOTIFY
/// takes a global lock at commit that serializes concurrent committers. An insert whose NOTIFY was held back
/// gets a trailing one sent after it commits, so no committed job is left to the poll.
/// </summary>
internal sealed class InsertWakes(OxbowRuntime runtime, TimeProvider timeProvider, ILogger logger)
{
    private readonly ConcurrentDictionary<string, QueueWake> _queues = new(StringComparer.Ordinal);

    /// <summary>Whether to NOTIFY in the inserting transaction; if not, call <see cref="Trail"/> once it commits.</summary>
    public bool TryLead(string queue)
    {
        var wake = _queues.GetOrAdd(queue, _ => new QueueWake());
        var now = timeProvider.GetTimestamp();
        lock (wake)
        {
            if (wake.Notified && timeProvider.GetElapsedTime(wake.LastNotified, now) < runtime.Options.FetchCooldown)
            {
                return false;
            }

            wake.Notified = true;
            wake.LastNotified = now;
            return true;
        }
    }

    public void Trail(string queue)
    {
        var wake = _queues[queue];
        TimeSpan delay;
        lock (wake)
        {
            // A pending trailing NOTIFY hasn't been sent yet, so it's sent after this commit too.
            if (wake.TrailPending)
            {
                return;
            }

            wake.TrailPending = true;
            delay = runtime.Options.FetchCooldown - timeProvider.GetElapsedTime(wake.LastNotified);
        }

        _ = SendTrailAsync(queue, wake, delay);
    }

    private async Task SendTrailAsync(string queue, QueueWake wake, TimeSpan delay)
    {
        try
        {
            if (delay > TimeSpan.Zero)
            {
                await Task.Delay(delay, timeProvider).ConfigureAwait(false);
            }

            lock (wake)
            {
                wake.TrailPending = false;
                wake.LastNotified = timeProvider.GetTimestamp();
            }

            var notify = runtime.DataSource.CreateCommand(runtime.Sql.Notify);
            await using (notify.ConfigureAwait(false))
            {
                notify.Parameters.AddWithValue("channel", runtime.Sql.InsertChannel);
                notify.Parameters.Add(OxbowClient.TextArray(
                    "payloads",
                    [JsonSerializer.Serialize(new InsertPayload(queue), OxbowJsonContext.Default.InsertPayload)]));
                await notify.ExecuteNonQueryAsync().ConfigureAwait(false);
            }
        }
        catch (Exception ex)
        {
            Log.TrailingNotifyFailed(logger, ex, queue);
        }
    }

    private sealed class QueueWake
    {
        public bool Notified;
        public long LastNotified;
        public bool TrailPending;
    }
}
