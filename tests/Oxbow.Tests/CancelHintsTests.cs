using Oxbow.Processing;

namespace Oxbow.Tests;

public sealed class CancelHintsTests
{
    [Fact]
    public void An_overflow_checks_every_running_job()
    {
        var hints = new CancelHints(capacity: 1);
        hints.Add([1]);
        hints.Add([2]);

        Assert.Equal([1, 7, 8], hints.TakeBatch(() => [7, 8]).Order());
        Assert.Empty(hints.TakeBatch(() => [7, 8]));
    }

    [Fact]
    public async Task A_sweep_wakes_an_idle_reader()
    {
        var hints = new CancelHints();
        var waiting = hints.WaitAsync(TestContext.Current.CancellationToken).AsTask();
        Assert.False(waiting.IsCompleted);

        hints.RequestSweep();
        await waiting.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        Assert.Equal([3], hints.TakeBatch(() => [3]));
    }

    [Fact]
    public async Task A_sweep_requested_while_a_batch_is_taken_is_still_waited_for()
    {
        var hints = new CancelHints();
        hints.RequestSweep();

        // The second request lands after the batch has claimed the first, and its wake is drained with the batch.
        Assert.Empty(hints.TakeBatch(() =>
        {
            hints.RequestSweep();
            return [];
        }));

        await hints.WaitAsync(TestContext.Current.CancellationToken).AsTask().WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        Assert.Equal([5], hints.TakeBatch(() => [5]));
    }

    [Fact]
    public void Repeated_sweeps_still_reach_every_running_job()
    {
        var hints = new CancelHints();
        long[] running = [.. Enumerable.Range(0, 2_500).Select(id => (long)id)];
        var seen = new HashSet<long>();
        hints.RequestSweep();
        for (var i = 0; i < 10 && seen.Count < running.Length; i++)
        {
            seen.UnionWith(hints.TakeBatch(() => running));
            hints.RequestSweep();
        }

        Assert.Equal(running.Length, seen.Count);
    }

    [Fact]
    public void A_long_sweep_leaves_room_for_hints()
    {
        var hints = new CancelHints();
        hints.RequestSweep();
        hints.Add([-1]);

        Assert.Contains(-1, hints.TakeBatch(() => Enumerable.Range(0, 2_500).Select(id => (long)id)));
    }

    [Fact]
    public void A_batch_is_bounded()
    {
        var hints = new CancelHints();
        for (var i = 0; i < 20; i++)
        {
            hints.Add([.. Enumerable.Range(i * 300, 300).Select(id => (long)id)]);
        }

        Assert.InRange(hints.TakeBatch(() => []).Length, CancelHints.MaxBatch, CancelHints.MaxBatch + 300);
        Assert.NotEmpty(hints.TakeBatch(() => []));
    }
}
