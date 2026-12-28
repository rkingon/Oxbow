using System.Text.Json;
using System.Threading.Channels;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Oxbow.Internal;

namespace Oxbow.Processing;

/// <summary>
/// Checks the schema version as the host starts, then, once it has started, runs the notifier, one producer per queue
/// and leader election. On stop: no new fetches, running jobs get until the host's shutdown deadline, then they're
/// soft-stopped back to available.
/// </summary>
internal sealed class OxbowHostedService(
    OxbowRuntime runtime,
    WorkerRegistry workers,
    OxbowClient client,
    IServiceScopeFactory scopes,
    IRetryPolicy retryPolicy,
    TimeProvider timeProvider,
    IEnumerable<DiscardHandlerRegistration> discardHandlers,
    OxbowProcessor processor,
    ILoggerFactory loggerFactory,
    IHostApplicationLifetime? lifetime = null) : IHostedService, IDisposable
{
    private static readonly TimeSpan SoftStopGrace = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan DiscardHandlerGrace = TimeSpan.FromSeconds(5);

    private readonly ILogger _logger = loggerFactory.CreateLogger("Oxbow");
    private readonly CancellationTokenSource _fetchSource = new();
    private readonly CancellationTokenSource _workSource = new();
    private readonly CancellationTokenSource _notifierSource = new();
    private readonly Dictionary<string, Producer> _producers = new(StringComparer.Ordinal);
    private readonly List<Task> _loops = [];
    private readonly TaskCompletionSource _listening = new(TaskCreationOptions.RunContinuationsAsynchronously);

    // Bounded and lossy: a dropped signal waits for the leader's sweep.
    private readonly Channel<string> _signalledSequences = Channel.CreateBounded<string>(
        new BoundedChannelOptions(10_000) { SingleReader = true, FullMode = BoundedChannelFullMode.DropWrite });
    private readonly CancelHints _cancelHints = new();
    private long _cancelChecks;
    private readonly Lock _gate = new();
    private CancellationTokenRegistration _onStarted;
    private Task? _stopping;
    private bool _launched;
    private bool _disposed;
    private Task _notifierLoop = Task.CompletedTask;
    private Task _completerLoop = Task.CompletedTask;
    private Task _cancelCheckLoop = Task.CompletedTask;
    private Completer? _completer;
    private Maintenance? _maintenance;
    private DiscardHooks? _discardHooks;

    internal Elector? Elector { get; private set; }

    internal IReadOnlyDictionary<string, Producer> Producers => _producers;

    /// <summary>How many checks of cancel notifications against their rows have completed.</summary>
    internal long CancelChecks => Interlocked.Read(ref _cancelChecks);

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        await CheckSchemaVersionAsync(cancellationToken).ConfigureAwait(false);

        var options = runtime.Options;
        if (options.Queues.Count == 0 && options.PeriodicJobs.Count == 0)
        {
            return;
        }

        if (lifetime is null)
        {
            Launch();
            return;
        }

        // ApplicationStarted fires only once every hosted service has started, so a Host refused as it starts never
        // fetches a job or runs maintenance. Registered outside the gate: an already-started Host launches inline.
        var onStarted = lifetime.ApplicationStarted.Register(Launch);
        lock (_gate)
        {
            if (_stopping is null && !_disposed)
            {
                _onStarted.Unregister();
                _onStarted = onStarted;
                return;
            }
        }

        onStarted.Unregister();
    }

    // Graceful shutdown isn't reliable once disposal has begun. Callers can overlap (RunAsync's shutdown waiter and an
    // explicit host.StopAsync), so the first one claims the shutdown and later ones share it.
    public Task StopAsync(CancellationToken cancellationToken)
    {
        Task<Task> claim;
        Task stopping;
        lock (_gate)
        {
            if (_disposed)
            {
                return Task.CompletedTask;
            }

            if (_stopping is { } existing)
            {
                return existing;
            }

            claim = new Task<Task>(() => StopCoreAsync(cancellationToken));
            stopping = _stopping = claim.Unwrap();
            _onStarted.Unregister();
            processor.Stopping();
        }

        claim.RunSynchronously(TaskScheduler.Default);
        return stopping;
    }

    // Cancels rather than disposes: the sources own no timers or links, so disposing buys nothing and would race an
    // in-flight stop. Cancelling keeps a never-stopped service's loops from outliving the container.
    public void Dispose()
    {
        lock (_gate)
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            _onStarted.Unregister();
            processor.Stopping();
            if (_stopping is not null)
            {
                return;
            }
        }

        // Worker cancellation callbacks run inline; one throwing mustn't skip the rest or fail container disposal.
        foreach (var source in (CancellationTokenSource[])[_fetchSource, _workSource, _notifierSource])
        {
            try
            {
                source.Cancel();
            }
            catch (AggregateException ex)
            {
                Log.CancelCallbackFailed(_logger, ex);
            }
        }

        _completer?.Complete();
        _discardHooks?.Cancel();
    }

    private void Launch()
    {
        lock (_gate)
        {
            if (_launched || _stopping is not null || _disposed || lifetime?.ApplicationStopping.IsCancellationRequested == true)
            {
                return;
            }

            _launched = true;
            var options = runtime.Options;
            _completer = new Completer(runtime, _logger);
            _completerLoop = Task.Run(_completer.RunAsync, CancellationToken.None);
            _discardHooks = new DiscardHooks(runtime, discardHandlers.ToArray(), scopes, _logger);
            _discardHooks.Start();
            var executor = new JobExecutor(runtime, workers, scopes, retryPolicy, _completer, _discardHooks, timeProvider, _logger);
            foreach (var (queue, queueOptions) in options.Queues)
            {
                _producers[queue] = new Producer(queue, queueOptions, runtime, executor, timeProvider, _logger);
            }

            Elector = new Elector(runtime, _logger);
            var maintenance = new Maintenance(
                runtime, workers, client, scopes, retryPolicy, timeProvider, TriggerFetch, _discardHooks, _logger, _signalledSequences.Reader);
            _maintenance = maintenance;

            if (!options.PollOnly)
            {
                var notifier = new Notifier(runtime, _logger);
                notifier.Subscribe(runtime.Sql.InsertChannel, OnInsertNotification);
                notifier.Subscribe(runtime.Sql.ControlChannel, OnControlNotification);
                notifier.Subscribe(runtime.Sql.LeadershipChannel, Elector.OnLeadershipNotification);
                notifier.Subscribe(runtime.Sql.SequenceChannel, OnSequenceNotification);
                notifier.Connected += () =>
                {
                    _listening.TrySetResult();
                    foreach (var producer in _producers.Values)
                    {
                        producer.Resync();
                    }

                    _cancelHints.RequestSweep();
                };
                _notifierLoop = Task.Run(() => notifier.RunAsync(_notifierSource.Token), CancellationToken.None);

                // Outlives the producers' cancel polls, which stop with fetching, so draining jobs still get cancels.
                _cancelCheckLoop = Task.Run(() => CheckCancelsAsync(_notifierSource.Token), CancellationToken.None);
            }
            else
            {
                _listening.TrySetResult();
            }

            foreach (var producer in _producers.Values)
            {
                _loops.Add(Task.Run(() => producer.RunAsync(_listening.Task, _fetchSource.Token, _workSource.Token), CancellationToken.None));
            }

            processor.Launched(_producers, Elector);

            _loops.Add(Task.Run(() => Elector.RunAsync(maintenance.RunAsync, _fetchSource.Token), CancellationToken.None));
        }

        Log.Started(_logger, runtime.ClientId, string.Join(", ", _producers.Keys));
    }

    private async Task StopCoreAsync(CancellationToken cancellationToken)
    {
        await _fetchSource.CancelAsync().ConfigureAwait(false);
        await Task.WhenAll(_loops).ConfigureAwait(false);

        // Every job fetched is now registered, so this sees any an earlier sweep missed.
        _cancelHints.RequestSweep();
        var drainSweeps = runtime.Options.PollOnly ? Task.CompletedTask : SweepWhileDrainingAsync(_notifierSource.Token);

        var idle = Task.WhenAll(_producers.Values.Select(p => p.WhenIdleAsync()));
        try
        {
            await idle.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            Log.SoftStopping(_logger, _producers.Values.Sum(p => p.ActiveCount));
            await _workSource.CancelAsync().ConfigureAwait(false);
            try
            {
                await idle.WaitAsync(SoftStopGrace, CancellationToken.None).ConfigureAwait(false);
            }
            catch (TimeoutException)
            {
                // Jobs that ignore their token stay running; the rescuer picks them up.
            }
        }

        _completer?.Complete();
        await _completerLoop.ConfigureAwait(false);
        if (_discardHooks is not null)
        {
            await _discardHooks.StopAsync(DiscardHandlerGrace).ConfigureAwait(false);
        }

        await _notifierSource.CancelAsync().ConfigureAwait(false);
        await _notifierLoop.ConfigureAwait(false);
        await _cancelCheckLoop.ConfigureAwait(false);
        await drainSweeps.ConfigureAwait(false);
    }

    private async Task CheckSchemaVersionAsync(CancellationToken cancellationToken)
    {
        int version;
        try
        {
            var command = runtime.DataSource.CreateCommand(runtime.Sql.SchemaVersion);
            await using (command.ConfigureAwait(false))
            {
                version = Convert.ToInt32(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false), System.Globalization.CultureInfo.InvariantCulture);
            }
        }
        catch (Npgsql.PostgresException ex) when (ex.SqlState == Npgsql.PostgresErrorCodes.UndefinedTable)
        {
            version = 0;
        }

        if (version < OxbowSchema.RequiredVersion)
        {
            throw new InvalidOperationException(
                $"Oxbow's schema in '{runtime.Options.Schema}' with prefix '{runtime.Options.TablePrefix}' is at version {version}, " +
                $"but this release needs version {OxbowSchema.RequiredVersion}. Apply the SQL from " +
                $"OxbowSchema.GetMigrations({version}, {OxbowSchema.LatestVersion}) in your own migrations; Oxbow never runs DDL itself.");
        }

        if (version < OxbowSchema.LatestVersion)
        {
            Log.SchemaBehind(_logger, runtime.Options.Schema, runtime.Options.TablePrefix, version, OxbowSchema.LatestVersion);
        }
    }

    private void TriggerFetch(string queue)
    {
        if (_producers.TryGetValue(queue, out var producer))
        {
            producer.TriggerFetch();
        }
    }

    private void OnInsertNotification(string payload)
    {
        var insert = JsonSerializer.Deserialize(payload, OxbowJsonContext.Default.InsertPayload);
        if (insert is not null)
        {
            TriggerFetch(insert.Queue);
        }
    }

    private void OnSequenceNotification(string key)
    {
        if (Elector?.IsLeader == true)
        {
            _signalledSequences.Writer.TryWrite(key);
        }
    }

    // Anyone who can connect can NOTIFY, so a control notification only says a row may have changed: what's cancelled
    // or paused is what the rows say.
    private void OnControlNotification(string payload)
    {
        var control = JsonSerializer.Deserialize(payload, OxbowJsonContext.Default.ControlPayload);
        if (control?.Action == ControlPayload.PeriodicJobChanged)
        {
            _maintenance?.WakePeriodic();
            return;
        }

        if (control?.Queue is not { } queue)
        {
            return;
        }

        switch (control.Action)
        {
            // CancelAsync sends job_id; CancelManyAsync sends job_ids, which alpha.3 nodes ignore and pick up by polling.
            case "cancel" when _producers.ContainsKey(queue):
                if (control.JobId is { } jobId)
                {
                    _cancelHints.Add([jobId]);
                }

                if (control.JobIds is { Length: > 0 } jobIds)
                {
                    _cancelHints.Add(jobIds);
                }

                break;
            case "pause" or "resume":
                foreach (var target in _producers.Values.Where(p => queue == "*" || p.Queue == queue))
                {
                    target.Resync();
                }

                break;
        }
    }

    // Stands in for the producers' cancel polls, which stop with fetching, for a cancel whose notification was checked
    // before its row committed.
    private async Task SweepWhileDrainingAsync(CancellationToken cancellationToken)
    {
        var interval = Producer.CancelPollIntervalFor(runtime.Options);
        while (!cancellationToken.IsCancellationRequested)
        {
            await Backoff.DelayAsync(Backoff.Jitter(interval), cancellationToken).ConfigureAwait(false);
            _cancelHints.RequestSweep();
        }
    }

    private async Task CheckCancelsAsync(CancellationToken cancellationToken)
    {
        long[] batch = [];
        var failures = 0;
        try
        {
            while (true)
            {
                if (batch.Length == 0)
                {
                    batch = _cancelHints.TakeBatch(() => _producers.Values.SelectMany(p => p.ActiveJobIds));
                    if (batch.Length == 0)
                    {
                        await _cancelHints.WaitAsync(cancellationToken).ConfigureAwait(false);
                        continue;
                    }
                }

                List<CancelRequest> requests;
                try
                {
                    requests = await Producer.ReadCancelRequestedAsync(runtime, batch, cancellationToken).ConfigureAwait(false);
                    failures = 0;
                }
                catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
                {
                    Log.CancelCheckFailed(_logger, ex, batch.Length);
                    await Backoff.DelayAsync(Backoff.For(++failures), cancellationToken).ConfigureAwait(false);
                    continue;
                }

                batch = [];
                foreach (var request in requests)
                {
                    if (_producers.TryGetValue(request.Queue, out var producer))
                    {
                        producer.CancelJob(request.Id, request.AttemptedAt);
                    }
                }

                Interlocked.Increment(ref _cancelChecks);
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
        }
    }
}
