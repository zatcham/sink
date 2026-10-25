using System.Data.Common;
using System.Diagnostics;
using System.Net;
using System.Security.Claims;
using System.Security.Cryptography;
using System.Text;
using System.Text.Encodings.Web;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;
using ZachMatcham.Sink.Abstractions;
using ZachMatcham.Sink.Algorithms;
using ZachMatcham.Sink.AspNetCore;
using ZachMatcham.Sink.Contracts;
using ZachMatcham.Sink.Engine;
using ZachMatcham.Sink.Files;
using ZachMatcham.Sink.Http;
using ZachMatcham.Sink.Postgres;
using ZachMatcham.Sink.Server;
using ZachMatcham.Sink.Sqlite;

namespace ZachMatcham.Sink.IntegrationTests;

public sealed class ReplicationTests
{
    private static readonly PayloadDescriptor[] Schemas = [new("Inventory", 1, 1), new("Quote", 1, 1)];
    private WebApplication app = null!;
    private HttpClient client = null!;
    private RecordingHandler requests = null!;
    private RSA rsa = null!;
    private string scope = null!, root = null!;
    private NpgsqlDataSource source = null!;
    private PostgresStore store = null!;

    [SetUp]
    public async Task Setup()
    {
        source = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable("SINK_TEST_POSTGRES") ??
                                         "Host=localhost;Port=55439;Username=postgres;Password=sink-test-only;Database=postgres");
        scope = Guid.NewGuid().ToString();
        root = Path.Combine(Path.GetTempPath(), "sink-" + scope);
        Directory.CreateDirectory(root);
        rsa = RSA.Create(2048);

        IBlobStore Blobs(string s)
        {
            return new LocalBlobStore(Path.Combine(root, "server", PayloadHasher.Hash(Encoding.UTF8.GetBytes(s))));
        }

        store = new PostgresStore(source, [new Handler("Inventory"), new Handler("Quote")], Schemas, Blobs);
        await store.InitialiseAsync(scope);
        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseTestServer();
        builder.Logging.ClearProviders();
        builder.Services.AddAuthentication("test").AddScheme<AuthenticationSchemeOptions, Auth>("test", _ => { });
        builder.Services.AddAuthorization();
        app = builder.Build();
        app.UseAuthentication();
        app.UseAuthorization();
        var signer = new SnapshotSigner("test", rsa);
        app.MapSink(store, new ClaimScopeAuthorizer(), signer, Blobs,
            new ArchiveBundlePublisher(Blobs, signer, Path.Combine(root, "archive-staging")));
        await app.StartAsync();
        requests = new RecordingHandler(app.GetTestServer().CreateHandler());
        client = new HttpClient(requests) { BaseAddress = new Uri("http://localhost/") };
        client.DefaultRequestHeaders.Add("X-Test-Scope", scope);
    }

    [TearDown]
    public async Task Cleanup()
    {
        client?.Dispose();
        requests?.Dispose();
        if (app is not null) await app.DisposeAsync();
        rsa?.Dispose();
        if (source is not null) await source.DisposeAsync();
        SqliteConnection.ClearAllPools();
        if (root is not null) Directory.Delete(root, true);
    }

    private async Task<(SqliteReplica Replica, SinkEngine Engine, LocalBlobStore Blobs)> Replica(string name)
    {
        var blobs = new LocalBlobStore(Path.Combine(root, name + "-blobs"));
        var replica = new SqliteReplica("Data Source=" + Path.Combine(root, name + ".db"), scope, blobs: blobs);
        await replica.InitialiseAsync();
        var archives = new HttpArchiveTransfer(client, scope, blobs, Path.Combine(root, name + "-staging"),
            new SnapshotVerifier(new Dictionary<string, RSA> { { "test", rsa } }));
        var engine = new SinkEngine(replica, new HttpSinkTransport(client), Schemas, archives, archives);
        await engine.SyncAsync();
        return (replica, engine, blobs);
    }

    private static SinkOperation Op(string type = "Inventory", AggregateKey? key = null, long? version = null,
        string payload = "{}")
    {
        var bytes = Encoding.UTF8.GetBytes(payload);
        return new SinkOperation(Guid.NewGuid(), key ?? new AggregateKey(type, Guid.CreateVersion7()),
            version is null ? SinkOperationKind.Create : SinkOperationKind.Replace, version, 1, bytes,
            PayloadHasher.Hash(bytes), [], []);
    }

    private static async Task Edit(SqliteReplica replica, SinkOperation operation)
    {
        await using var u = await replica.BeginUnitOfWorkAsync();
        await u.EnqueueAsync(operation);
        await u.CommitAsync();
    }

    [Test]
    public async Task TwoOfflineDomainsConvergeThroughHttp()
    {
        var a = await Replica("a");
        var b = await Replica("b");
        var inventory = Op();
        var quote = Op("Quote", payload: "{\"agreedPrice\":12.50}");
        await Edit(a.Replica, inventory);
        await Edit(b.Replica, quote);
        await a.Engine.SyncAsync();
        await b.Engine.SyncAsync();
        await a.Engine.SyncAsync();
        Assert.That((await a.Replica.GetShadowAsync(quote.Aggregate))!.Payload.ToArray(),
            Is.EqualTo(quote.Payload.ToArray()));
        Assert.That(await b.Replica.GetShadowAsync(inventory.Aggregate), Is.Not.Null);
        Assert.That((await a.Replica.GetOperationsAsync()).All(o => o.State == OperationState.Reconciled), Is.True);
    }

    [Test]
    public async Task ConflictingOfflineChangesRetainDraftAndCanResolve()
    {
        var a = await Replica("a");
        var b = await Replica("b");
        var create = Op();
        await Edit(a.Replica, create);
        await a.Engine.SyncAsync();
        await b.Engine.SyncAsync();
        var first = Op(key: create.Aggregate, version: 1, payload: "first");
        var second = Op(key: create.Aggregate, version: 1, payload: "second");
        await Edit(a.Replica, first);
        await Edit(b.Replica, second);
        await a.Engine.SyncAsync();
        await b.Engine.SyncAsync();
        Assert.That((await b.Replica.GetConflictAsync(second.OperationId))!.Proposal.Payload.ToArray(),
            Is.EqualTo(second.Payload.ToArray()));
        await b.Replica.ResolveAsync(second.OperationId, Op(key: create.Aggregate, version: 2, payload: "resolved"));
        await b.Engine.SyncAsync();
        await a.Engine.SyncAsync();
        Assert.That((await a.Replica.GetShadowAsync(create.Aggregate))!.Version, Is.EqualTo(3));
    }

    [Test]
    public async Task LostAcknowledgementAfterCompactionDoesNotDuplicateMutation()
    {
        var a = await Replica("a");
        var operation = Op();
        await Edit(a.Replica, operation);
        var sent = await a.Replica.GetPendingAsync(10);
        await store.PushAsync(new PushRequest(scope, sent));
        await store.CompactAsync(scope, 1);
        await a.Engine.SyncAsync();
        Assert.That((await store.ExportSnapshotAsync(scope)).Cursor.Sequence, Is.EqualTo(1));
        Assert.That((await a.Replica.GetOperationsAsync()).Single().State, Is.EqualTo(OperationState.Reconciled));
    }

    [Test]
    public async Task BlobsTransferAndWrongScopeIsDenied()
    {
        var a = await Replica("a");
        var b = await Replica("b");
        var bytes = RandomNumberGenerator.GetBytes(100000);
        var blob = new BlobReference(PayloadHasher.Hash(bytes), bytes.Length);
        await a.Blobs.PutAsync(blob, new MemoryStream(bytes));
        var operation = Op() with { RequiredBlobs = [blob] };
        await Edit(a.Replica, operation);
        await a.Engine.SyncAsync();
        await b.Engine.SyncAsync();
        Assert.That(await b.Blobs.ContainsAsync(blob), Is.True);
        using var response =
            await client.GetAsync($"/sink/v1/scopes/not-authorised/blobs/{blob.Hash}?length={blob.Length}");
        Assert.That(response.StatusCode, Is.EqualTo(HttpStatusCode.Forbidden));
        client.DefaultRequestHeaders.Remove("X-Test-Scope");
        using var unauthenticated = await client.GetAsync($"/sink/v1/scopes/{scope}/bootstrap");
        Assert.That(unauthenticated.StatusCode, Is.EqualTo(HttpStatusCode.Unauthorized));
    }

    [Test]
    public async Task ConcurrentDuplicateRequestsCommitExactlyOnce()
    {
        var operation = Op();
        var replies = await Task.WhenAll(Enumerable.Range(0, 12)
            .Select(_ => store.PushAsync(new PushRequest(scope, [operation]))));
        Assert.That(replies.Select(r => r.Results.Single().ChangeSequence).Distinct().Count(), Is.EqualTo(1));
        Assert.That((await store.ExportSnapshotAsync(scope)).Cursor.Sequence, Is.EqualTo(1));
        var altered = operation with { Payload = "changed"u8.ToArray(), PayloadHash = PayloadHasher.Hash("changed"u8) };
        Assert.ThrowsAsync<ArgumentException>(() => store.PushAsync(new PushRequest(scope, [altered])));
    }

    [Test]
    public async Task RejectedHandlerRollsBackBusinessWritesAndDependentOperations()
    {
        var a = await Replica("a");
        var bad = Op(payload: "reject");
        var dependent = Op() with { Dependencies = [bad.OperationId] };
        var good = Op();
        await Edit(a.Replica, bad);
        await Edit(a.Replica, dependent);
        await Edit(a.Replica, good);
        await a.Engine.SyncAsync();
        Assert.That(
            (await a.Replica.GetOperationsAsync()).Single(r => r.Operation.OperationId == dependent.OperationId).State,
            Is.EqualTo(OperationState.Blocked));
        Assert.That((await store.ExportSnapshotAsync(scope)).Aggregates, Has.Count.EqualTo(1));
        await using var query =
            source.CreateCommand("SELECT COUNT(*) FROM sink_test_business WHERE scope=$1 AND id=$2");
        query.Parameters.AddWithValue(scope);
        query.Parameters.AddWithValue(bad.Aggregate.Id);
        Assert.That(Convert.ToInt32(await query.ExecuteScalarAsync()), Is.Zero);
    }

    [Test]
    public async Task ConcurrentVersionsProduceOneWinnerAndOrderedPages()
    {
        var create = Op();
        await store.PushAsync(new PushRequest(scope, [create]));
        var results = await Task.WhenAll(Enumerable.Range(0, 8).Select(i =>
            store.PushAsync(new PushRequest(scope, [Op(key: create.Aggregate, version: 1, payload: i.ToString())]))));
        Assert.That(results.Count(r => r.Results.Single().Outcome == OperationOutcome.Accepted), Is.EqualTo(1));
        var snapshot = await store.ExportSnapshotAsync(scope);
        var page = await store.PullAsync(new PullRequest(scope, new SinkCursor(snapshot.Cursor.Epoch, 0), 1));
        Assert.That(page.HasMore, Is.True);
        var next = await store.PullAsync(new PullRequest(scope, page.NextCursor, 1));
        Assert.That(next.Changes.Single().Sequence, Is.EqualTo(2));
    }

    [Test]
    public async Task PartialDownloadResumesAndVerifiesWholeBlob()
    {
        var a = await Replica("a");
        var bytes = RandomNumberGenerator.GetBytes(200000);
        var blob = new BlobReference(PayloadHasher.Hash(bytes), bytes.Length);
        await a.Blobs.PutAsync(blob, new MemoryStream(bytes));
        var upload = new HttpBlobTransport(client, scope, a.Blobs, Path.Combine(root, "a-stage"));
        await upload.UploadAsync(blob);
        var local = new LocalBlobStore(Path.Combine(root, "download"));
        var stage = Path.Combine(root, "resume");
        Directory.CreateDirectory(stage);
        await File.WriteAllBytesAsync(Path.Combine(stage, blob.Hash + ".partial"), bytes[..70000]);
        await new HttpBlobTransport(client, scope, local, stage).DownloadAsync(blob);
        Assert.That(await local.ContainsAsync(blob), Is.True);
    }

    [Test]
    public async Task RandomisedOfflineCreatesConvergeAndReportTiming()
    {
        var a = await Replica("a");
        var b = await Replica("b");
        var random = new Random(817);
        var started = Stopwatch.StartNew();
        for (var i = 0; i < 40; i++)
        {
            await Edit(random.Next(2) == 0 ? a.Replica : b.Replica, Op(payload: i.ToString()));
            if (random.Next(4) == 0) await (random.Next(2) == 0 ? a.Engine : b.Engine).SyncAsync();
        }

        await a.Engine.SyncAsync();
        await b.Engine.SyncAsync();
        await a.Engine.SyncAsync();
        var snapshot = await store.ExportSnapshotAsync(scope);
        Assert.That(snapshot.Aggregates, Has.Count.EqualTo(40));
        foreach (var item in snapshot.Aggregates)
        {
            Assert.That((await a.Replica.GetShadowAsync(item.Aggregate))!.Payload.ToArray(),
                Is.EqualTo(item.Payload.ToArray()));
            Assert.That((await b.Replica.GetShadowAsync(item.Aggregate))!.Payload.ToArray(),
                Is.EqualTo(item.Payload.ToArray()));
        }

        TestContext.Out.WriteLine($"40 offline mutations and reconciliation: {started.ElapsedMilliseconds} ms");
    }


    [Test]
    public async Task CompatiblePayloadVersionsUpcastBeforeCanonicalPublication()
    {
        var upgraded = new PostgresStore(source, [new Handler("Inventory")], [new("Inventory", 1, 2)], upcaster: new PayloadUpcaster([new InventoryUpcast()]));
        var old = Op(payload: "old-schema"); await upgraded.PushAsync(new(scope, [old]));
        var snapshot = await upgraded.ExportSnapshotAsync(scope);
        Assert.That(snapshot.Aggregates.Single().PayloadSchemaVersion, Is.EqualTo(2));
        Assert.That(Encoding.UTF8.GetString(snapshot.Aggregates.Single().Payload.Span), Is.EqualTo("upcasted"));
        Assert.ThrowsAsync<NotSupportedException>(() => upgraded.HandshakeAsync(new(scope, 1, 1, "old", 1, [new("Inventory", 1, 1)], null, [])));
        var replica = new SqliteReplica("Data Source=" + Path.Combine(root, "mixed.db"), scope); await replica.InitialiseAsync();
        await replica.InstallSnapshotAsync(new(scope, new(snapshot.Cursor.Epoch, 0), [], []));
        await new SinkEngine(replica, upgraded, [new("Inventory", 1, 2)]).SyncAsync();
        Assert.That((await replica.GetShadowAsync(old.Aggregate))!.PayloadSchemaVersion, Is.EqualTo(2));
    }
    [Test]
    public async Task CatchUpDownloadsManyAttachmentsInOneArchive()
    {
        var a = await Replica("bundle-a");
        var b = await Replica("bundle-b");
        var references = new List<BlobReference>();
        for (var i = 0; i < 12; i++)
        {
            var data = RandomNumberGenerator.GetBytes(10000);
            var blob = new BlobReference(PayloadHasher.Hash(data), data.Length);
            await a.Blobs.PutAsync(blob, new MemoryStream(data));
            references.Add(blob);
        }
        await Edit(a.Replica, Op() with { RequiredBlobs = references });
        await a.Engine.SyncAsync();
        requests.Calls.Clear();
        await b.Engine.SyncAsync();
        Assert.That(requests.Calls.Count(c => c.Path.EndsWith("/blob-archives")), Is.EqualTo(1));
        Assert.That(requests.Calls.Count(c => c.Path.Contains("/blobs/")), Is.EqualTo(1));
        foreach (var reference in references) Assert.That(await b.Blobs.ContainsAsync(reference), Is.True);
        requests.Calls.Clear();
        await b.Engine.SyncAsync();
        Assert.That(requests.Calls.Any(c => c.Path.Contains("/blobs/") || c.Path.EndsWith("/blob-archives")), Is.False);
    }

    [Test]
    public async Task BootstrapResumesTheSameImmutableArchiveAfterRestartAndServerChanges()
    {
        var a = await Replica("resume-a");
        var data = RandomNumberGenerator.GetBytes(300000);
        var blob = new BlobReference(PayloadHasher.Hash(data), data.Length);
        await a.Blobs.PutAsync(blob, new MemoryStream(data));
        var operation = Op() with { RequiredBlobs = [blob] };
        await Edit(a.Replica, operation);
        await a.Engine.SyncAsync();
        var stage = Path.Combine(root, "archive-resume");
        var local = new LocalBlobStore(Path.Combine(root, "archive-local"));
        var verifier = new SnapshotVerifier(new Dictionary<string, RSA> { { "test", rsa } });
        requests.FailNextDownload = true;
        Assert.ThrowsAsync<IOException>(() => new HttpArchiveTransfer(client, scope, local, stage, verifier)
            .GetVerifiedSnapshotAsync(scope));
        var first = requests.Calls.Last(c => c.Path.Contains("/blobs/"));
        Assert.That(Directory.GetFiles(stage, "*.partial", SearchOption.AllDirectories), Has.Length.EqualTo(1));
        await store.PushAsync(new(scope, [Op("Quote")]));
        requests.Calls.Clear();
        var snapshot = await new HttpArchiveTransfer(client, scope, local, stage, verifier).GetVerifiedSnapshotAsync(scope);
        Assert.That(snapshot.Cursor.Sequence, Is.EqualTo(1));
        Assert.That(snapshot.Aggregates.Single().Aggregate, Is.EqualTo(operation.Aggregate));
        Assert.That(await local.ContainsAsync(blob), Is.True);
        var resumed = requests.Calls.Single(c => c.Path.Contains("/blobs/"));
        Assert.That(resumed.Path, Is.EqualTo(first.Path));
        Assert.That(resumed.Range, Is.EqualTo(32768));
        Assert.That(resumed.Status, Is.EqualTo(HttpStatusCode.PartialContent));
        Assert.That(requests.Calls.Any(c => c.Path.EndsWith("/bootstrap-archive")), Is.False);
        // A later bootstrap must ask for a current manifest, not reinstall the consumed one.
        var fresh = await new HttpArchiveTransfer(client, scope, local, stage, verifier).GetVerifiedSnapshotAsync(scope);
        Assert.That(fresh.Cursor.Sequence, Is.EqualTo(2));
    }

    [Test]
    public async Task ArchiveBootstrapPreservesPendingDraftsAfterCompaction()
    {
        var a = await Replica("stale-a");
        var b = await Replica("stale-b");
        var initial = Op();
        await Edit(a.Replica, initial);
        await a.Engine.SyncAsync();
        await b.Engine.SyncAsync();
        var draft = Op(key: initial.Aggregate, version: 1, payload: "offline draft");
        await Edit(b.Replica, draft);
        await Edit(a.Replica, Op(key: initial.Aggregate, version: 1, payload: "remote edit"));
        await a.Engine.SyncAsync();
        await store.CompactAsync(scope, 2);
        var result = await b.Engine.SyncAsync();
        Assert.That(result.Bootstrapped, Is.True);
        Assert.That((await b.Replica.GetConflictAsync(draft.OperationId))!.Proposal.Payload.ToArray(),
            Is.EqualTo(draft.Payload.ToArray()));
        Assert.That((await b.Replica.GetShadowAsync(initial.Aggregate))!.Version, Is.EqualTo(2));
    }

    [Test]
    public async Task ArchiveManifestsAndPartsRequireTheAuthorisedScope()
    {
        using var denied = await client.GetAsync("/sink/v1/scopes/another/bootstrap-archive");
        Assert.That(denied.StatusCode, Is.EqualTo(HttpStatusCode.Forbidden));
        using var deniedBlobs = await client.PostAsync("/sink/v1/scopes/another/blob-archives",
            new StringContent("{\"Blobs\":[]}"));
        Assert.That(deniedBlobs.StatusCode, Is.EqualTo(HttpStatusCode.Forbidden));
        client.DefaultRequestHeaders.Remove("X-Test-Scope");
        using var anonymous = await client.GetAsync($"/sink/v1/scopes/{scope}/bootstrap-archive");
        Assert.That(anonymous.StatusCode, Is.EqualTo(HttpStatusCode.Unauthorized));
    }

    private sealed class RecordingHandler(HttpMessageHandler inner) : DelegatingHandler(inner)
    {
        public List<(string Path, long? Range, HttpStatusCode Status)> Calls { get; } = [];
        public bool FailNextDownload { get; set; }
        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
        {
            var response = await base.SendAsync(request, ct);
            Calls.Add((request.RequestUri!.AbsolutePath, request.Headers.Range?.Ranges.First().From, response.StatusCode));
            if (FailNextDownload && request.Method == HttpMethod.Get && request.RequestUri.AbsolutePath.Contains("/blobs/"))
            {
                FailNextDownload = false;
                var original = response.Content;
                var replacement = new StreamContent(new InterruptedStream(await original.ReadAsStreamAsync(ct), original));
                foreach (var header in original.Headers) replacement.Headers.TryAddWithoutValidation(header.Key, header.Value);
                response.Content = replacement;
            }
            return response;
        }
    }

    private sealed class InterruptedStream(Stream inner, IDisposable owner) : Stream
    {
        private int remaining = 32768;
        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken ct = default)
        {
            if (remaining == 0) throw new IOException("Injected disconnected archive download.");
            var count = await inner.ReadAsync(buffer[..Math.Min(buffer.Length, remaining)], ct);
            remaining -= count;
            return count;
        }
        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        public override void Flush() => throw new NotSupportedException();
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        protected override void Dispose(bool disposing) { if (disposing) owner.Dispose(); base.Dispose(disposing); }
    }

    private sealed class InventoryUpcast : IAggregateUpcaster
    {
        public string AggregateType => "Inventory"; public int FromVersion => 1; public int ToVersion => 2;
        public ReadOnlyMemory<byte> Upcast(ReadOnlyMemory<byte> payload) => "upcasted"u8.ToArray();
    }

    public sealed class Auth(
        IOptionsMonitor<AuthenticationSchemeOptions> options,
        ILoggerFactory logger,
        UrlEncoder encoder) : AuthenticationHandler<AuthenticationSchemeOptions>(options, logger, encoder)
    {
        protected override Task<AuthenticateResult> HandleAuthenticateAsync()
        {
            if (!Request.Headers.TryGetValue("X-Test-Scope", out var scope))
                return Task.FromResult(AuthenticateResult.NoResult());
            return Task.FromResult(AuthenticateResult.Success(new AuthenticationTicket(
                new ClaimsPrincipal(new ClaimsIdentity([new Claim("sink_scope", scope.ToString())], "test")), "test")));
        }
    }

    private sealed class Handler(string type) : IServerOperationHandler
    {
        public string AggregateType => type;

        public async ValueTask<AggregateEnvelope> ApplyAsync(string scope, SinkOperation operation,
            AggregateEnvelope? current, DbConnection connection, DbTransaction transaction,
            CancellationToken ct = default)
        {
            using var command = connection.CreateCommand();
            command.Transaction = transaction;
            command.CommandText =
                "CREATE TABLE IF NOT EXISTS sink_test_business(scope text NOT NULL, id uuid NOT NULL, PRIMARY KEY(scope,id))";
            await command.ExecuteNonQueryAsync(ct);
            command.CommandText = "INSERT INTO sink_test_business VALUES(@scope,@id) ON CONFLICT DO NOTHING";
            var scopeParameter = command.CreateParameter();
            scopeParameter.ParameterName = "@scope";
            scopeParameter.Value = scope;
            command.Parameters.Add(scopeParameter);
            var idParameter = command.CreateParameter();
            idParameter.ParameterName = "@id";
            idParameter.Value = operation.Aggregate.Id;
            command.Parameters.Add(idParameter);
            await command.ExecuteNonQueryAsync(ct);
            if (Encoding.UTF8.GetString(operation.Payload.Span) == "reject")
                throw new OperationRejectedException("business-invalid");
            return new AggregateEnvelope(operation.Aggregate, (current?.Version ?? 0) + 1,
                operation.PayloadSchemaVersion, operation.Kind == SinkOperationKind.Delete, operation.Payload,
                operation.RequiredBlobs);
        }
    }
}