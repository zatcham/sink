using System.IO.Compression;
using System.Security.Cryptography;
using System.Text.Json;
using ZachMatcham.Sink.Abstractions;
using ZachMatcham.Sink.Algorithms;
using ZachMatcham.Sink.Contracts;
using ZachMatcham.Sink.Protocol;

namespace ZachMatcham.Sink.Files;

public sealed class ArchiveBundlePublisher(
    Func<string, IBlobStore> stores, SnapshotSigner signer, string stagingDirectory,
    long targetPartBytes = 64L * 1024 * 1024) : IArchivePublisher
{
    private readonly SemaphoreSlim gate = new(1, 1);

    public Task<SignedArchiveManifest> BootstrapAsync(ReplicaSnapshot snapshot, CancellationToken ct = default)
        => Publish(snapshot.Scope, snapshot, snapshot.Aggregates.SelectMany(a => a.Blobs).Distinct().ToArray(), ct);

    public Task<SignedArchiveManifest> BlobsAsync(string scope, IReadOnlyList<BlobReference> blobs, CancellationToken ct = default)
        => Publish(scope, null, blobs, ct);

    private async Task<SignedArchiveManifest> Publish(string scope, ReplicaSnapshot? snapshot,
        IReadOnlyList<BlobReference> blobs, CancellationToken ct)
    {
        if (targetPartBytes is <= 0 or > ArchiveValidation.MaxPartBytes) throw new ArgumentOutOfRangeException(nameof(targetPartBytes));
        if (blobs.Count > 100000) throw new ArgumentException("Too many blobs.");
        foreach (var blob in blobs)
        {
            ProtocolValidation.Validate(blob);
            if (blob.Length > ArchiveValidation.MaxPartBytes) throw new ArgumentException("Blob exceeds archive limit.");
        }
        if (blobs.GroupBy(b => b.Hash).Any(g => g.Select(b => b.Length).Distinct().Count() != 1))
            throw new ArgumentException("Conflicting blob lengths.");
        await gate.WaitAsync(ct);
        try
        {
            Directory.CreateDirectory(stagingDirectory);
            var store = stores(scope);
            var parts = new List<ArchivePart>();
            var members = new List<ArchiveMember>();
            long expanded = 0, total = 0, metadata = 0;
            using var file = new FileStream(Path.Combine(stagingDirectory, Guid.NewGuid() + ".zip"),
                FileMode.CreateNew, FileAccess.ReadWrite, FileShare.None, 65536,
                FileOptions.Asynchronous | FileOptions.DeleteOnClose);
            ZipArchive? zip = null;
            async Task Finish()
            {
                if (zip is null) return;
                zip.Dispose();
                zip = null;
                await file.FlushAsync(ct);
                file.Position = 0;
                var hash = Convert.ToHexStringLower(await SHA256.HashDataAsync(file, ct));
                var reference = new BlobReference(hash, file.Length);
                file.Position = 0;
                await store.PutAsync(reference, file, ct);
                parts.Add(new(reference, members.ToArray()));
                if (parts.Count > 4096) throw new InvalidDataException("Too many archive parts.");
                members.Clear();
                expanded = 0;
                file.SetLength(0);
                file.Position = 0;
            }
            async Task Add(string name, BlobReference reference, Func<ValueTask<Stream>> open)
            {
                ct.ThrowIfCancellationRequested();
                total += reference.Length;
                if (name.StartsWith("records/", StringComparison.Ordinal)) metadata += reference.Length;
                if (total > ArchiveValidation.MaxBundleBytes || metadata > ArchiveValidation.MaxMetadataBytes)
                    throw new InvalidDataException("Bundle exceeds preview limits.");
                if (members.Count > 0 && (expanded + reference.Length > targetPartBytes || members.Count == 1024))
                    await Finish();
                zip ??= new ZipArchive(file, ZipArchiveMode.Create, true);
                var entry = zip.CreateEntry(name, name.StartsWith("records/", StringComparison.Ordinal)
                    ? CompressionLevel.Fastest : CompressionLevel.NoCompression);
                entry.LastWriteTime = new DateTimeOffset(1980, 1, 1, 0, 0, 0, TimeSpan.Zero);
                await using var source = await open();
                await using var output = entry.Open();
                using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
                var buffer = new byte[65536];
                long length = 0;
                int count;
                while ((count = await source.ReadAsync(buffer, ct)) > 0)
                {
                    length += count;
                    if (length > reference.Length) throw new InvalidDataException("Oversized archive member.");
                    hash.AppendData(buffer, 0, count);
                    await output.WriteAsync(buffer.AsMemory(0, count), ct);
                }
                if (length != reference.Length || Convert.ToHexStringLower(hash.GetHashAndReset()) != reference.Hash)
                    throw new InvalidDataException("Archive member integrity failure.");
                members.Add(new(name, reference));
                expanded += length;
            }
            async Task Records(ArchiveRecords records)
            {
                var bytes = JsonSerializer.SerializeToUtf8Bytes(records);
                if (bytes.Length > ArchiveValidation.MaxRecordBytes) throw new InvalidDataException("Record part too large.");
                var reference = new BlobReference(PayloadHasher.Hash(bytes), bytes.Length);
                await Add("records/" + reference.Hash + ".json", reference,
                    () => ValueTask.FromResult<Stream>(new MemoryStream(bytes, false)));
            }
            try
            {
                if (snapshot is not null)
                {
                    ProtocolValidation.Validate(snapshot.Cursor);
                    foreach (var chunk in snapshot.Aggregates.OrderBy(a => a.Aggregate.Type, StringComparer.Ordinal)
                                 .ThenBy(a => a.Aggregate.Id).Chunk(8))
                    {
                        foreach (var aggregate in chunk) ProtocolValidation.Validate(aggregate);
                        await Records(new(chunk, []));
                    }
                    foreach (var chunk in snapshot.AcceptedOperationIds.Order().Chunk(4096))
                        await Records(new([], chunk));
                }
                foreach (var blob in blobs.Distinct().OrderBy(b => b.Hash, StringComparer.Ordinal))
                    await Add("blobs/" + blob.Hash, blob, () => store.OpenReadAsync(blob, ct));
                await Finish();
                return signer.SignArchive(new(1, scope, default, snapshot?.Cursor, parts));
            }
            finally { zip?.Dispose(); }
        }
        finally { gate.Release(); }
    }
}
