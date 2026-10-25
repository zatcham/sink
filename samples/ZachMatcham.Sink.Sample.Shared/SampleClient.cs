using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using ZachMatcham.Sink.Algorithms;
using ZachMatcham.Sink.Contracts;
using ZachMatcham.Sink.Engine;
using ZachMatcham.Sink.Files;
using ZachMatcham.Sink.Http;
using ZachMatcham.Sink.Sqlite;

namespace ZachMatcham.Sink.Sample.Shared;

public sealed class SampleClient : IAsyncDisposable
{
    public static readonly PayloadDescriptor[] Schemas = [new("Inventory", 1, 1), new("Quote", 1, 1)];
    private readonly HttpClient http;
    private readonly RSA key;

    public SampleClient(string directory)
    {
        Directory.CreateDirectory(directory);
        key = RSA.Create();
        key.ImportFromPem(File.ReadAllText(Required("SINK_PUBLIC_KEY")));
        var uri = new Uri(Required("SINK_SERVER"));
        if (uri.Scheme != "https" && !uri.IsLoopback)
            throw new InvalidOperationException("TLS is required for remote servers.");
        http = new HttpClient { BaseAddress = uri };
        http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", Required("SINK_TOKEN"));
        var scope = Required("SINK_SCOPE");
        var blobs = new LocalBlobStore(Path.Combine(directory, "blobs"));
        Replica = new SqliteReplica("Data Source=" + Path.Combine(directory, "replica.db"), scope,
            [new DomainProjector("Inventory"), new DomainProjector("Quote")], blobs);
        var archives = new HttpArchiveTransfer(http, scope, blobs, Path.Combine(directory, "staging"),
            new SnapshotVerifier(new Dictionary<string, RSA> { { "sample", key } }));
        Engine = new SinkEngine(Replica, new HttpSinkTransport(http), Schemas, archives, archives);
    }

    public SqliteReplica Replica { get; }
    public SinkEngine Engine { get; }

    public ValueTask DisposeAsync()
    {
        http.Dispose();
        key.Dispose();
        return ValueTask.CompletedTask;
    }

    public static string Required(string name)
    {
        return Environment.GetEnvironmentVariable(name) ?? throw new InvalidOperationException($"Set {name}.");
    }

    public async Task<Guid> AddAsync<T>(string type, T value, CancellationToken ct = default)
    {
        var bytes = JsonSerializer.SerializeToUtf8Bytes(value);
        var key = new AggregateKey(type, Guid.CreateVersion7());
        var operation = new SinkOperation(Guid.NewGuid(), key, SinkOperationKind.Create, null, 1, bytes,
            PayloadHasher.Hash(bytes), [], []);
        await using var u = await Replica.BeginUnitOfWorkAsync(ct);
        await new DomainProjector(type).ApplyAsync(new AggregateEnvelope(key, 1, 1, false, bytes, []), u.Connection,
            u.Transaction, ct);
        await u.EnqueueAsync(operation, ct);
        await u.CommitAsync(ct);
        return key.Id;
    }

    public async Task<IReadOnlyList<string>> ReadAsync(CancellationToken ct = default)
    {
        await using var u = await Replica.BeginUnitOfWorkAsync(ct);
        using var cmd = u.Connection.CreateCommand();
        cmd.Transaction = u.Transaction;
        cmd.CommandText =
            "CREATE TABLE IF NOT EXISTS app_records(type TEXT NOT NULL,id TEXT NOT NULL,payload BLOB NOT NULL,PRIMARY KEY(type,id))";
        await cmd.ExecuteNonQueryAsync(ct);
        cmd.CommandText = "SELECT type,payload FROM app_records ORDER BY type,id";
        using var reader = await cmd.ExecuteReaderAsync(ct);
        var rows = new List<string>();
        while (await reader.ReadAsync(ct))
            rows.Add(reader.GetString(0) + ": " + Encoding.UTF8.GetString((byte[])reader[1]));
        return rows;
    }
}