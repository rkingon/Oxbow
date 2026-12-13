using System.Text.Json;
using Oxbow.Internal;
using Oxbow.Testing;

namespace Oxbow.Tests;

public sealed class RescueRequestTests
{
    private static readonly DateTimeOffset Attempted = new(2026, 12, 1, 10, 0, 0, TimeSpan.Zero);

    [Fact]
    public void A_standing_request_reads_its_time()
    {
        var row = Row(JobState.Running, Request("2026-12-01T10:00:00+00:00", quietSince: "2026-12-01T10:30:00+00:00"));
        Assert.Equal(new DateTimeOffset(2026, 12, 1, 11, 0, 0, TimeSpan.Zero), row.RescueRequestedAt);
    }

    [Fact]
    public void The_request_matches_the_attempt_as_an_instant()
    {
        var row = Row(JobState.Running, Request("2026-12-01T15:00:00+05:00", quietSince: "2026-12-01T10:30:00+00:00"));
        Assert.NotNull(row.RescueRequestedAt);
    }

    [Theory]
    [InlineData("2026-12-01T10:00:00.000001+00:00", null)]
    [InlineData("2026-12-01T10:00:00+00:00", "2026-12-01T10:30:00.000001+00:00")]
    public void A_request_for_another_attempt_or_one_heard_from_since_reads_as_null(string attemptedAt, string? heartbeatAt)
    {
        var metadata = Request(attemptedAt, quietSince: "2026-12-01T10:30:00+00:00", heartbeatAt);
        Assert.Null(Row(JobState.Running, metadata).RescueRequestedAt);
    }

    [Fact]
    public void A_heartbeat_at_the_cutoff_leaves_the_request_standing()
    {
        var metadata = Request(
            "2026-12-01T10:00:00+00:00",
            quietSince: "2026-12-01T10:30:00+00:00",
            heartbeatAt: "2026-12-01T10:30:00+00:00");
        Assert.NotNull(Row(JobState.Running, metadata).RescueRequestedAt);
    }

    [Theory]
    [InlineData("""{}""")]
    [InlineData("""{"oxbow:rescue_requested": "yes"}""")]
    [InlineData("""{"oxbow:rescue_requested": {"attempted_at": "2026-12-01T10:00:00+00:00", "quiet_since": "soon", "at": "2026-12-01T11:00:00+00:00"}}""")]
    [InlineData("""{"oxbow:rescue_requested": {"attempted_at": "2026-12-01T10:00:00+00:00", "quiet_since": "2026-12-01T10:30:00+00:00"}}""")]
    public void A_missing_or_malformed_request_reads_as_null(string metadata) =>
        Assert.Null(Row(JobState.Running, metadata).RescueRequestedAt);

    [Fact]
    public void A_request_on_a_job_no_longer_running_reads_as_null() =>
        Assert.Null(Row(JobState.Completed, Request("2026-12-01T10:00:00+00:00", quietSince: "2026-12-01T10:30:00+00:00")).RescueRequestedAt);

    [Theory]
    [InlineData(1, 1)]
    [InlineData(10, 1)]
    [InlineData(11, 2)]
    [InlineData(20, 2)]
    public void Quiet_time_rounds_up_to_whole_microseconds(long ticks, long microseconds) =>
        Assert.Equal(microseconds, OxbowClient.CeilingMicroseconds(TimeSpan.FromTicks(ticks)));

    [Fact]
    public async Task The_recording_client_refuses_a_job_that_isnt_running_and_answers_null_for_a_missing_one()
    {
        var oxbow = new RecordingOxbowClient();
        var job = (await oxbow.InsertAsync(new Noop())).Job;

        var answered = await oxbow.RequestRescueAsync(job.Id, Attempted, TimeSpan.FromMinutes(1));

        Assert.Equal(JobState.Available, answered!.State);
        Assert.Null(answered.RescueRequestedAt);
        Assert.Null(await oxbow.RequestRescueAsync(job.Id + 1, Attempted, TimeSpan.FromMinutes(1)));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => oxbow.RequestRescueAsync(job.Id, Attempted, TimeSpan.Zero));
    }

    [JobKind("noop")]
    public sealed record Noop : IJobArgs;

    private static string Request(string attemptedAt, string quietSince, string? heartbeatAt = null) => $$"""
        {"oxbow:rescue_requested": {"attempted_at": "{{attemptedAt}}", "quiet_since": "{{quietSince}}", "at": "2026-12-01T11:00:00+00:00"}
         {{(heartbeatAt is null ? "" : $", \"oxbow:heartbeat_at\": \"{heartbeatAt}\"")}}}
        """;

    private static JobRow Row(JobState state, string metadata) => new()
    {
        Id = 1,
        State = state,
        Attempt = 1,
        MaxAttempts = 25,
        AttemptedAt = Attempted,
        AttemptedBy = [],
        CreatedAt = DateTimeOffset.UnixEpoch,
        ScheduledAt = DateTimeOffset.UnixEpoch,
        Priority = 1,
        Args = JsonDocument.Parse("{}").RootElement,
        Errors = [],
        Kind = "noop",
        Metadata = JsonDocument.Parse(metadata).RootElement,
        Queue = "default",
        Tags = [],
    };
}
