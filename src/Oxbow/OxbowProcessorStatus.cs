namespace Oxbow;

/// <summary>
/// This process's processor: whether the producers working its queues here are running, and whether the queues' shared
/// leader is present. Registered by <c>AddOxbow</c>, on hosts that work no queue too.
/// </summary>
public interface IOxbowProcessor
{
    /// <summary>
    /// The processor as it stands now. Producers are judged from memory, and the leader too while this process knows a
    /// lease to be held, as a healthy one does; otherwise the lease is read from the database.
    /// </summary>
    /// <param name="cancellationToken">A cancellation token.</param>
    /// <returns>The status.</returns>
    /// <exception cref="Npgsql.NpgsqlException">The leader table couldn't be read.</exception>
    ValueTask<OxbowProcessorStatus> GetStatusAsync(CancellationToken cancellationToken = default);
}

/// <summary>A snapshot of this process's processor.</summary>
/// <param name="Producers">One per queue this process works, ordered by name; empty for an insert-only client.</param>
/// <param name="Leader">
/// Whether some node, this one or another, holds the leader's lease. Followers read <see cref="LeaderPresence.Present"/>
/// too.
/// </param>
public sealed record OxbowProcessorStatus(IReadOnlyList<ProducerStatus> Producers, LeaderPresence Leader);

/// <summary>The producer that works one queue in this process.</summary>
/// <param name="Queue">The queue.</param>
/// <param name="State">Its lifecycle.</param>
/// <param name="Fault">What ended it, when <paramref name="State"/> is <see cref="ProducerState.Faulted"/>.</param>
public sealed record ProducerStatus(string Queue, ProducerState State, Exception? Fault = null);

/// <summary>Where a producer is in its lifecycle in this process.</summary>
public enum ProducerState
{
    /// <summary>
    /// Not fetching yet: the host hasn't started, or the producer is still recording its queue, which it retries with
    /// backoff while the database refuses it.
    /// </summary>
    Starting,

    /// <summary>Fetching and working jobs, or waiting for them. A paused queue's producer is still running.</summary>
    Running,

    /// <summary>
    /// The host has been asked to stop (from its <c>ApplicationStopping</c>, or Oxbow's own stop or disposal). Oxbow
    /// stops fetching once its own stop begins, and running jobs finish.
    /// </summary>
    Stopped,

    /// <summary>
    /// Its fetch loop ended on an unexpected exception: it fetches no more until the process restarts, while the jobs
    /// it was running finish and still receive cancels.
    /// </summary>
    Faulted,
}

/// <summary>Whether the queues' shared leader, which runs scheduling and maintenance, is present.</summary>
public enum LeaderPresence
{
    /// <summary>
    /// Not known here: this process takes no part in the election (it works no queue and has no periodic job), its
    /// processor hasn't started, or it started less than a lease's length ago and hasn't found a lease yet.
    /// </summary>
    Unknown,

    /// <summary>
    /// A node, this one or another, holds the lease, or its lease lapsed so recently that another node's next attempt
    /// is still due to take it over.
    /// </summary>
    Present,

    /// <summary>
    /// No node holds the lease, and none has taken it over within a handoff: scheduled jobs, retries, periodic jobs and
    /// maintenance wait until one does.
    /// </summary>
    Absent,
}
