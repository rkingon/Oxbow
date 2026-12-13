using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Hosting.Internal;
using Oxbow.Processing;

namespace Oxbow.IntegrationTests;

public sealed class StartupTests(PostgresFixture database)
{
    private const string Refusal = "Refused as the host starts.";

    [Theory]
    [InlineData(typeof(RefuseOnStarted), false, false)]
    [InlineData(typeof(RefuseOnStarted), true, false)]
    [InlineData(typeof(RefuseOnStart), false, true)]
    [InlineData(typeof(RefuseOnStart), true, true)]
    public async Task A_host_refused_as_it_starts_begins_no_job(Type refuser, bool startConcurrently, bool stopBeforeDispose)
    {
        var prefix = await database.CreateSchemaAsync();
        var app = await StartAsync(prefix, b =>
        {
            b.Services.AddSingleton(typeof(IHostedService), refuser);
            b.Services.Configure<HostOptions>(o => o.ServicesStartConcurrently = startConcurrently);
        });
        using var host = app.Host;
        var due = await app.Client.InsertAsync(new RecordArgs("due"));
        var service = OxbowOf(app);

        var refused = await Assert.ThrowsAsync<InvalidOperationException>(() => host.StartAsync());
        Assert.Equal(Refusal, refused.Message);
        Assert.Null(service.Elector);
        await AssertNothingBegunAsync(app, due.Job.Id);

        // A refused Host is disposed without being stopped; a stop may still come either side of it.
        if (stopBeforeDispose)
        {
            await service.StopAsync(CancellationToken.None);
            host.Dispose();
        }
        else
        {
            host.Dispose();
            await service.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task A_host_told_to_stop_as_it_starts_begins_no_job()
    {
        var prefix = await database.CreateSchemaAsync();
        await using var app = await StartAsync(prefix, b => b.Services.AddHostedService<StopOnStarted>());
        var due = await app.Client.InsertAsync(new RecordArgs("due"));

        await app.Host.StartAsync();
        Assert.Null(OxbowOf(app).Elector);
        await AssertNothingBegunAsync(app, due.Job.Id);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_service_stopped_before_its_host_started_stays_stopped(bool disposed)
    {
        var prefix = await database.CreateSchemaAsync();
        var app = await StartAsync(prefix);
        using var host = app.Host;
        var due = await app.Client.InsertAsync(new RecordArgs("due"));
        var service = OxbowOf(app);
        var lifetime = (ApplicationLifetime)host.Services.GetRequiredService<IHostApplicationLifetime>();

        await service.StartAsync(CancellationToken.None);
        if (disposed)
        {
            service.Dispose();
        }
        else
        {
            await service.StopAsync(CancellationToken.None);
        }

        lifetime.NotifyStarted();

        Assert.Null(service.Elector);
        await AssertNothingBegunAsync(app, due.Job.Id);
        var status = await host.Services.GetRequiredService<IOxbowProcessor>().GetStatusAsync();
        Assert.Equal(new ProducerStatus("default", ProducerState.Stopped), status.Producers.Single());
        Assert.Equal(LeaderPresence.Unknown, status.Leader);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Periodic_only_and_poll_only_nodes_launch_once_their_host_started(bool pollOnly)
    {
        var prefix = await database.CreateSchemaAsync();
        await using var app = await TestApp.StartAsync(database, prefix, o =>
        {
            o.PollOnly = pollOnly;
            if (pollOnly)
            {
                o.Queues["default"] = new QueueOptions();
            }
            else
            {
                o.AddPeriodicJob("hourly", PeriodicSchedule.Every(TimeSpan.FromHours(1)), () => new RecordArgs("hourly"), runOnStart: true);
            }
        }, b => b.AddWorker<RecordArgs, RecordWorker>());

        Assert.NotNull(OxbowOf(app).Elector);
    }

    [Fact]
    public async Task Starting_again_launches_nothing_twice()
    {
        var prefix = await database.CreateSchemaAsync();
        await using var app = await StartAsync(prefix);
        await app.Host.StartAsync();
        var service = OxbowOf(app);
        var elector = service.Elector;
        Assert.NotNull(elector);

        await service.StartAsync(CancellationToken.None);
        Assert.Same(elector, service.Elector);
    }

    [Fact]
    public async Task A_service_started_outside_a_host_starts_at_once()
    {
        var prefix = await database.CreateSchemaAsync();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(new JobRecorder());
        services.AddNpgsqlDataSource(database.AppConnectionString);
        services.AddOxbow(o =>
        {
            o.TablePrefix = prefix;
            o.FetchPollInterval = TimeSpan.FromMilliseconds(200);
            o.Queues["default"] = new QueueOptions();
        }).AddWorker<RecordArgs, RecordWorker>();
        await using var provider = services.BuildServiceProvider();
        var service = provider.GetServices<IHostedService>().OfType<OxbowHostedService>().Single();

        await service.StartAsync(CancellationToken.None);
        var result = await provider.GetRequiredService<IOxbowNpgsqlClient>().InsertAsync(new RecordArgs("bare"));
        await provider.GetRequiredService<JobRecorder>().WaitStartedAsync(result.Job.Id);
        await service.StopAsync(CancellationToken.None);
    }

    private Task<TestApp> StartAsync(string prefix, Action<IOxbowBuilder>? register = null) =>
        TestApp.StartAsync(database, prefix, o =>
        {
            o.Queues["default"] = new QueueOptions();
            o.AddPeriodicJob("hourly", PeriodicSchedule.Every(TimeSpan.FromHours(1)), () => new RecordArgs("hourly"), runOnStart: true);
        }, b =>
        {
            b.AddWorker<RecordArgs, RecordWorker>();
            register?.Invoke(b);
        }, start: false);

    private static OxbowHostedService OxbowOf(TestApp app) =>
        app.Host.Services.GetServices<IHostedService>().OfType<OxbowHostedService>().Single();

    // Several fetch polls and election intervals: a started producer or elector would have left a row by now.
    private static async Task AssertNothingBegunAsync(TestApp app, long jobId)
    {
        await Task.Delay(TimeSpan.FromSeconds(1));
        var job = await app.Client.GetAsync(jobId);
        Assert.Equal(JobState.Available, job!.State);
        Assert.Equal(0, job.Attempt);
        Assert.Equal(1, await CountAsync(app, "job"));
        Assert.Equal(0, await CountAsync(app, "queue"));
        Assert.Equal(0, await CountAsync(app, "leader"));
        Assert.Equal(0, await CountAsync(app, "periodic_job"));
    }

    private static async Task<long> CountAsync(TestApp app, string table)
    {
        await using var command = app.DataSource.CreateCommand($"SELECT count(*) FROM public.{app.Prefix}{table}");
        return (long)(await command.ExecuteScalarAsync())!;
    }

    private sealed class RefuseOnStart : IHostedService
    {
        public async Task StartAsync(CancellationToken cancellationToken)
        {
            await Task.Yield();
            throw new InvalidOperationException(Refusal);
        }

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }

    private sealed class RefuseOnStarted : IHostedLifecycleService
    {
        public Task StartingAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public async Task StartedAsync(CancellationToken cancellationToken)
        {
            await Task.Yield();
            throw new InvalidOperationException(Refusal);
        }

        public Task StoppingAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StoppedAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }

    private sealed class StopOnStarted(IHostApplicationLifetime lifetime) : IHostedLifecycleService
    {
        public Task StartingAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StartedAsync(CancellationToken cancellationToken)
        {
            lifetime.StopApplication();
            return Task.CompletedTask;
        }

        public Task StoppingAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StoppedAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }
}
