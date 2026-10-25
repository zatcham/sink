using Npgsql;
using ZachMatcham.Sink.Numbering;
using ZachMatcham.Sink.Numbering.Postgres;

namespace ZachMatcham.Sink.Postgres.Tests;

public sealed class NumberingTests
{
    [Test]
    public async Task ConcurrentGrantsAreDisjointAndRetriesAreIdempotent()
    {
        await using var source = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable("SINK_TEST_POSTGRES") ??
                                                         "Host=localhost;Port=55439;Username=postgres;Password=sink-test-only;Database=postgres");
        var issuer = new PostgresNumberBlockIssuer(source);
        var scope = Guid.NewGuid().ToString();
        await issuer.InitialiseAsync(new NumberSeries(scope, "jobs", 1000, 1999));
        var device = Guid.NewGuid();
        var request = Guid.NewGuid();
        var repeated = await Task.WhenAll(Enumerable.Range(0, 8)
            .Select(_ => issuer.IssueAsync(scope, "jobs", device, request, 20)));
        Assert.That(repeated.Distinct().Count(), Is.EqualTo(1));
        var blocks = await Task.WhenAll(Enumerable.Range(0, 20)
            .Select(_ => issuer.IssueAsync(scope, "jobs", Guid.NewGuid(), Guid.NewGuid(), 20)));
        var numbers = blocks.Append(repeated[0])
            .SelectMany(b => Enumerable.Range((int)b.First, (int)(b.Last - b.First + 1))).ToArray();
        Assert.That(numbers.Distinct().Count(), Is.EqualTo(numbers.Length));
        Assert.ThrowsAsync<ArgumentException>(() => issuer.IssueAsync(scope, "jobs", Guid.NewGuid(), request, 20));
        Assert.ThrowsAsync<InvalidOperationException>(() =>
            issuer.IssueAsync(scope, "jobs", device, Guid.NewGuid(), 1000));
    }
}