using System.Threading.Channels;

namespace Oxbow.Processing;

/// <summary>
/// Job IDs that cancel notifications named, waiting to be checked against their rows. Bounded: when hints overflow, or
/// may have been missed, the next batch takes every job this node is running instead. One reader.
/// </summary>
internal sealed class CancelHints
{
    public const int MaxBatch = 1000;
    private const int MaxHintsPerBatch = 100;

    private readonly Channel<long[]> _channel;
    private readonly Queue<long> _sweep = new();
    private int _sweepRequested;

    public CancelHints(int capacity = 1_000) =>
        _channel = Channel.CreateBounded<long[]>(
            new BoundedChannelOptions(capacity) { SingleReader = true, FullMode = BoundedChannelFullMode.DropWrite },
            _ => Volatile.Write(ref _sweepRequested, 1));

    public void Add(long[] ids) => _channel.Writer.TryWrite(ids);

    public void RequestSweep()
    {
        Volatile.Write(ref _sweepRequested, 1);

        // Wakes the reader. If it's dropped, the reader has hints to wake for.
        _channel.Writer.TryWrite([]);
    }

    /// <summary>The next IDs to check, about <see cref="MaxBatch"/> at most; empty when there's nothing to check.</summary>
    public long[] TakeBatch(Func<IEnumerable<long>> runningJobIds)
    {
        // A sweep requested during another starts once that one is through, so repeated requests can't keep it from
        // reaching the jobs at its end.
        if (_sweep.Count == 0 && Interlocked.Exchange(ref _sweepRequested, 0) == 1)
        {
            foreach (var id in runningJobIds())
            {
                _sweep.Enqueue(id);
            }
        }

        // Half the batch at most, so hints aren't held up behind a long sweep.
        var batch = new HashSet<long>();
        while (batch.Count < MaxBatch / 2 && _sweep.TryDequeue(out var id))
        {
            batch.Add(id);
        }

        for (var hints = 0; hints < MaxHintsPerBatch && batch.Count < MaxBatch && _channel.Reader.TryRead(out var ids); hints++)
        {
            batch.UnionWith(ids);
        }

        return [.. batch];
    }

    /// <summary>Waits until <see cref="TakeBatch"/> may have something.</summary>
    public async ValueTask WaitAsync(CancellationToken cancellationToken)
    {
        // A sweep requested after the last batch began has already written its wake, possibly consumed by that batch.
        if (Volatile.Read(ref _sweepRequested) == 0 && _sweep.Count == 0)
        {
            await _channel.Reader.WaitToReadAsync(cancellationToken).ConfigureAwait(false);
        }
    }
}
