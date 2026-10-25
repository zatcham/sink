using System.Security.Cryptography;
using Microsoft.Data.Sqlite;
using ZachMatcham.Sink.Algorithms;
using ZachMatcham.Sink.Contracts;
using ZachMatcham.Sink.Files;
using ZachMatcham.Sink.Numbering;
using ZachMatcham.Sink.Numbering.Sqlite;
using ZachMatcham.Sink.Sqlite;

namespace ZachMatcham.Sink.IntegrationTests;

public sealed class FilesAndNumberingTests
{
    [Test]
    public async Task InvalidBlobNeverPublishesAndValidBlobSurvivesRestart()
    {
        var root = Path.Combine(Path.GetTempPath(), Guid.NewGuid().ToString());
        try
        {
            var store = new LocalBlobStore(root);
            var bytes = "binary data"u8.ToArray();
            var blob = new BlobReference(PayloadHasher.Hash(bytes), bytes.Length);
            Assert.ThrowsAsync<InvalidDataException>(async () =>
                await store.PutAsync(blob, new MemoryStream("corrupt"u8.ToArray())));
            Assert.That(await store.ContainsAsync(blob), Is.False);
            await store.PutAsync(blob, new MemoryStream(bytes));
            Assert.That(await new LocalBlobStore(root).ContainsAsync(blob), Is.True);
            Assert.ThrowsAsync<ArgumentException>(async () =>
                await store.OpenReadAsync(new BlobReference("../escape", 1)));
        }
        finally
        {
            Directory.Delete(root, true);
        }
    }

    [Test]
    public void SnapshotRejectsTamperingWrongScopeUntrustedKeyAndExpiry()
    {
        using var key = RSA.Create(2048);
        using var other = RSA.Create(2048);
        var snapshot = new ReplicaSnapshot("scope", new SinkCursor(Guid.NewGuid(), 0), [], []);
        var signed = new SnapshotSigner("one", key).Sign(snapshot);
        var verifier = new SnapshotVerifier(new Dictionary<string, RSA> { { "one", key } });
        Assert.That(verifier.Verify(signed, "scope").Scope, Is.EqualTo("scope"));
        Assert.Throws<InvalidDataException>(() => verifier.Verify(signed, "other"));
        Assert.Throws<InvalidDataException>(() => verifier.Verify(signed with { KeyId = "unknown" }, "scope"));
        Assert.Throws<InvalidDataException>(() =>
            new SnapshotVerifier(new Dictionary<string, RSA> { { "one", other } }).Verify(signed, "scope"));
        Assert.Throws<InvalidDataException>(() =>
            new SnapshotVerifier(new Dictionary<string, RSA> { { "one", key } }, new FutureClock()).Verify(signed,
                "scope"));
        signed.Content[0] ^= 1;
        Assert.Throws<InvalidDataException>(() => verifier.Verify(signed, "scope"));
    }

    [Test]
    public async Task NumberConsumptionRollsBackWithRecordAndCannotReuseGrant()
    {
        var path = Path.Combine(Path.GetTempPath(), Guid.NewGuid() + ".db");
        try
        {
            var replica = new SqliteReplica("Data Source=" + path, "scope");
            await replica.InitialiseAsync();
            var device = Guid.NewGuid();
            var allocator = new SqliteNumberAllocator(device, "scope");
            var block = new NumberBlock(Guid.NewGuid(), "scope", "quotes", device, 10, 11, Guid.NewGuid());
            await using (var u = await replica.BeginUnitOfWorkAsync())
            {
                await allocator.ImportAsync(u, block);
                await u.CommitAsync();
            }

            await using (var u = await replica.BeginUnitOfWorkAsync())
            {
                Assert.That((await allocator.AllocateAsync(u, "quotes", Guid.NewGuid())).Number, Is.EqualTo(10));
            }

            var allocation = Guid.NewGuid();
            await using (var u = await replica.BeginUnitOfWorkAsync())
            {
                Assert.That((await allocator.AllocateAsync(u, "quotes", allocation)).Number, Is.EqualTo(10));
                await u.CommitAsync();
            }

            await using (var u = await replica.BeginUnitOfWorkAsync())
            {
                await allocator.ImportAsync(u, block);
                Assert.That((await allocator.AllocateAsync(u, "quotes", allocation)).Number, Is.EqualTo(10));
                Assert.That((await allocator.AllocateAsync(u, "quotes", Guid.NewGuid())).Number, Is.EqualTo(11));
                Assert.ThrowsAsync<InvalidOperationException>(() =>
                    allocator.AllocateAsync(u, "quotes", Guid.NewGuid()));
                Assert.ThrowsAsync<UnauthorizedAccessException>(() =>
                    new SqliteNumberAllocator(Guid.NewGuid(), "scope").InitialiseAsync(u));
            }
        }
        finally
        {
            SqliteConnection.ClearAllPools();
            File.Delete(path);
        }
    }


    [Test]
    public async Task EncryptedBlobRejectsWrongKeyAndCiphertextTampering()
    {
        var root = Path.Combine(Path.GetTempPath(), Guid.NewGuid().ToString());
        try
        {
            var bytes = "private attachment"u8.ToArray(); var blob = new BlobReference(PayloadHasher.Hash(bytes), bytes.Length);
            using var store = new EncryptedBlobStore(root, RandomNumberGenerator.GetBytes(32));
            await store.PutAsync(blob, new MemoryStream(bytes)); Assert.That(await store.ContainsAsync(blob), Is.True);
            using var wrong = new EncryptedBlobStore(root, RandomNumberGenerator.GetBytes(32)); Assert.That(await wrong.ContainsAsync(blob), Is.False);
            var path = Path.Combine(root, blob.Hash); var ciphertext = await File.ReadAllBytesAsync(path); ciphertext[^1] ^= 1; await File.WriteAllBytesAsync(path, ciphertext);
            Assert.That(await store.ContainsAsync(blob), Is.False);
        }
        finally { Directory.Delete(root, true); }
    }

    [Test]
    public async Task ReplenishmentRetriesTheSameDurableRequestAfterLostReply()
    {
        var path = Path.Combine(Path.GetTempPath(), Guid.NewGuid() + ".db");
        try
        {
            var replica = new SqliteReplica("Data Source=" + path, "scope"); await replica.InitialiseAsync();
            var device = Guid.NewGuid(); var allocator = new SqliteNumberAllocator(device, "scope"); var issuer = new LostGrantIssuer();
            var replenisher = new NumberReplenisher(replica, allocator, issuer, device, new(20, 5));
            Assert.ThrowsAsync<IOException>(() => replenisher.ReplenishAsync("jobs"));
            await replenisher.ReplenishAsync("jobs"); await replenisher.ReplenishAsync("jobs");
            Assert.That(issuer.Requests, Has.Count.EqualTo(2)); Assert.That(issuer.Requests.Distinct().Count(), Is.EqualTo(1));
            await using var u = await replica.BeginUnitOfWorkAsync(); Assert.That(await allocator.RemainingAsync(u, "jobs"), Is.EqualTo(20));
        }
        finally { SqliteConnection.ClearAllPools(); File.Delete(path); }
    }
    private sealed class LostGrantIssuer : INumberBlockIssuer
    {
        public List<Guid> Requests { get; } = []; private NumberBlock? block;
        public Task<NumberBlock> IssueAsync(string scope, string series, Guid deviceId, Guid requestId, int count, CancellationToken ct = default)
        {
            Requests.Add(requestId); block ??= new(Guid.NewGuid(), scope, series, deviceId, 100, 100 + count - 1, requestId);
            if (Requests.Count == 1) throw new IOException("Injected lost grant reply."); return Task.FromResult(block);
        }
    }
    private sealed class FutureClock : TimeProvider
    {
        public override DateTimeOffset GetUtcNow()
        {
            return DateTimeOffset.UtcNow.AddDays(1);
        }
    }
}