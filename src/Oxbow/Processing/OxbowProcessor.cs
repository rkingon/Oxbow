using System.Diagnostics;
using Microsoft.Extensions.Hosting;
using Oxbow.Internal;

namespace Oxbow.Processing;

/// <summary>Reads the status of what <see cref="OxbowHostedService"/> launched in this process.</summary>
internal sealed class OxbowProcessor(OxbowRuntime runtime, IHostApplicationLifetime? lifetime = null) : IOxbowProcessor
{
    private readonly string[] _queues = runtime.Options.Queues.Keys.Order(StringComparer.Ordinal).ToArray();
    private volatile Launch? _launch;
    private volatile bool _stopping;

    public void Launched(IReadOnlyDictionary<string, Producer> producers, Elector elector) =>
        _launch = new Launch(producers, elector, Stopwatch.GetTimestamp());

    public void Stopping() => _stopping = true;

    public async ValueTask<OxbowProcessorStatus> GetStatusAsync(CancellationToken cancellationToken = default)
    {
        var launch = _launch;
        var stopping = _stopping || lifetime?.ApplicationStopping.IsCancellationRequested == true;
        var producers = _queues.Select(queue =>
        {
            var producer = launch?.Producers[queue];
            return producer?.Fault is { } fault ? new ProducerStatus(queue, ProducerState.Faulted, fault)
                : stopping ? new ProducerStatus(queue, ProducerState.Stopped)
                : new ProducerStatus(queue, producer?.Fetching == true ? ProducerState.Running : ProducerState.Starting);
        }).ToArray();
        var leader = launch is null
            ? LeaderPresence.Unknown
            : await launch.Elector.PresenceAsync(launch.LaunchedAt, cancellationToken).ConfigureAwait(false);
        return new OxbowProcessorStatus(producers, leader);
    }

    private sealed record Launch(IReadOnlyDictionary<string, Producer> Producers, Elector Elector, long LaunchedAt);
}
