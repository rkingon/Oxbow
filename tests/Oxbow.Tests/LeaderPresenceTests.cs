using Oxbow.Processing;

namespace Oxbow.Tests;

public sealed class LeaderPresenceTests
{
    private static readonly long Second = Elector.ToTimestamp(TimeSpan.FromSeconds(1));
    private static readonly long Lease = 15 * Second;
    private static readonly long Grace = 7 * Second;
    private static readonly long Launched = 1_000 * Second;

    [Theory]
    // A lease with time left.
    [InlineData(0.5, 0, 1, LeaderPresence.Present)]
    [InlineData(0.5, 0, 100, LeaderPresence.Present)]
    // Lapsed, not yet replaced: within a handoff it's still being taken over.
    [InlineData(-6.9, 0, 100, LeaderPresence.Present)]
    [InlineData(-7, 0, 100, LeaderPresence.Absent)]
    [InlineData(-7, 0, 14, LeaderPresence.Unknown)]
    public void A_lease_read_is_judged_by_its_time_left(double remaining, long heldUntilSeconds, long nowSeconds, LeaderPresence expected) =>
        Assert.Equal(expected, Judge(remaining, heldUntilSeconds, nowSeconds));

    [Theory]
    // No lease: a resigned one is handed off within the grace of when it was last known held.
    [InlineData(50, 56, LeaderPresence.Present)]
    [InlineData(50, 57, LeaderPresence.Absent)]
    // None ever known: the first attempts get a lease's length from launch.
    [InlineData(0, 14, LeaderPresence.Unknown)]
    [InlineData(0, 15, LeaderPresence.Absent)]
    public void No_lease_is_judged_by_when_one_was_last_known_held(long heldUntilSeconds, long nowSeconds, LeaderPresence expected) =>
        Assert.Equal(expected, Judge(null, heldUntilSeconds, nowSeconds));

    private static LeaderPresence Judge(double? remaining, long heldUntilSeconds, long nowSeconds) =>
        Elector.Judge(remaining, heldUntilSeconds == 0 ? 0 : Launched + (heldUntilSeconds * Second), Launched, Launched + (nowSeconds * Second), Lease, Grace);
}
