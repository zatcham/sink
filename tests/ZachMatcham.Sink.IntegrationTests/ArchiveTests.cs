using System.IO.Compression;
using System.Security.Cryptography;
using System.Text.Json;
using ZachMatcham.Sink.Algorithms;
using ZachMatcham.Sink.Contracts;
using ZachMatcham.Sink.Files;

namespace ZachMatcham.Sink.IntegrationTests;

public sealed class ArchiveTests
{
    private string root = null!;
    private RSA key = null!;
    private LocalBlobStore server = null!, local = null!;
    private SnapshotSigner signer = null!;
    private SnapshotVerifier verifier = null!;

    [SetUp]
    public void Setup()
    {
        root = Path.Combine(Path.GetTempPath(), "sink-archive-" + Guid.NewGuid());
        server = new LocalBlobStore(Path.Combine(root, "server"));
        local = new LocalBlobStore(Path.Combine(root, "local"));
        key = RSA.Create(2048);
        signer = new SnapshotSigner("test", key);
        verifier = new SnapshotVerifier(new Dictionary<string, RSA> { ["test"] = key });
    }

    [TearDown]
    public void Cleanup() { key.Dispose(); Directory.Delete(root, true); }

    [Test]
    public async Task PartsAreBoundedDeterministicAndContainMixedTypesAndBlobs()
    {
        var blobs = new List<BlobReference>();
        for (var i = 0; i < 8; i++)
        {
            var bytes = RandomNumberGenerator.GetBytes(6000);
            var blob = new BlobReference(PayloadHasher.Hash(bytes), bytes.Length);
            await server.PutAsync(blob, new MemoryStream(bytes));
            blobs.Add(blob);
        }
        var aggregates = new[] { "Inventory", "Quote" }.Select(type => new AggregateEnvelope(
            new AggregateKey(type, Guid.CreateVersion7()), 1, 1, false, "{}"u8.ToArray(), blobs)).ToArray();
        var snapshot = new ReplicaSnapshot("scope", new(Guid.NewGuid(), 5), aggregates, [Guid.NewGuid()]);
        var publisher = new ArchiveBundlePublisher(_ => server, signer, Path.Combine(root, "stage"), 14000);
        var manifest = verifier.VerifyArchive(await publisher.BootstrapAsync(snapshot), "scope");
        var repeated = verifier.VerifyArchive(await publisher.BootstrapAsync(snapshot), "scope");
        Assert.That(manifest.Parts, Has.Count.GreaterThan(1));
        Assert.That(manifest.Parts.Select(p => p.Blob), Is.EqualTo(repeated.Parts.Select(p => p.Blob)));
        Assert.That(manifest.Parts.All(p => p.Members.Sum(m => m.Content.Length) <= 14000), Is.True);
        var result = await ArchiveBundleReader.ReadAsync(manifest, server, local);
        Assert.That(result!.Aggregates.Select(a => a.Aggregate.Type), Is.EquivalentTo(new[] { "Inventory", "Quote" }));
        Assert.That(result.AcceptedOperationIds, Is.EqualTo(snapshot.AcceptedOperationIds));
        foreach (var blob in blobs) Assert.That(await local.ContainsAsync(blob), Is.True);
    }

    [Test]
    public async Task SignedManifestRejectsTamperingExpiryWrongScopeAndUntrustedKeys()
    {
        var publisher = new ArchiveBundlePublisher(_ => server, signer, Path.Combine(root, "stage"));
        var signed = await publisher.BootstrapAsync(new("scope", new(Guid.NewGuid(), 0), [], []));
        Assert.Throws<InvalidDataException>(() => verifier.VerifyArchive(signed, "another"));
        Assert.Throws<InvalidDataException>(() => verifier.VerifyArchive(signed with { KeyId = "unknown" }, "scope"));
        var future = new SnapshotVerifier(new Dictionary<string, RSA> { ["test"] = key }, new FutureClock());
        Assert.Throws<InvalidDataException>(() => future.VerifyArchive(signed, "scope"));
        signed.Content[0] ^= 1;
        Assert.Throws<InvalidDataException>(() => verifier.VerifyArchive(signed, "scope"));
    }

    [TestCase("../escape")]
    [TestCase("/absolute")]
    [TestCase("blobs/../../escape")]
    public void ManifestRejectsPathsBeforeOpeningAnyArchive(string name)
    {
        var reference = new BlobReference(new string('a', 64), 1);
        var manifest = new ArchiveManifest(1, "scope", DateTimeOffset.UtcNow.AddHours(1), null,
            [new(reference, [new(name, reference)])]);
        Assert.Throws<InvalidDataException>(() => ArchiveValidation.Validate(manifest));
    }

    [TestCase("extra")]
    [TestCase("duplicate")]
    [TestCase("corrupt")]
    [TestCase("oversized")]
    [TestCase("symlink")]
    public async Task InvalidMembersAreNeverPublished(string fault)
    {
        var content = "right"u8.ToArray();
        var expected = new BlobReference(PayloadHasher.Hash(content), content.Length);
        var name = "blobs/" + expected.Hash;
        using var bytes = new MemoryStream();
        using (var zip = new ZipArchive(bytes, ZipArchiveMode.Create, true))
        {
            var member = zip.CreateEntry(name);
            if (fault == "symlink") member.ExternalAttributes = 0xa000 << 16;
            using (var entry = member.Open())
                entry.Write(fault == "corrupt" ? "wrong"u8 : fault == "oversized" ? "too many bytes"u8 : content);
            if (fault is "extra" or "duplicate")
            {
                using var entry = zip.CreateEntry(fault == "duplicate" ? name : "../escape").Open();
                entry.WriteByte(1);
            }
        }
        var archive = new BlobReference(PayloadHasher.Hash(bytes.ToArray()), bytes.Length);
        bytes.Position = 0;
        await server.PutAsync(archive, bytes);
        var manifest = new ArchiveManifest(1, "scope", DateTimeOffset.UtcNow.AddHours(1), null,
            [new(archive, [new(name, expected)])]);
        Assert.ThrowsAsync<InvalidDataException>(() => ArchiveBundleReader.ReadAsync(manifest, server, local));
        Assert.That(await local.ContainsAsync(expected), Is.False);
    }

    [Test]
    public void ManifestRejectsExpandedSizeBomb()
    {
        var blob = new BlobReference(new string('a', 64), ArchiveValidation.MaxPartBytes + 1);
        var part = new BlobReference(new string('b', 64), 1000);
        var manifest = new ArchiveManifest(1, "scope", DateTimeOffset.UtcNow.AddHours(1), null,
            [new(part, [new("blobs/" + blob.Hash, blob)])]);
        Assert.Throws<InvalidDataException>(() => ArchiveValidation.Validate(manifest));
    }

    private sealed class FutureClock : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => DateTimeOffset.UtcNow.AddDays(2);
    }
}
