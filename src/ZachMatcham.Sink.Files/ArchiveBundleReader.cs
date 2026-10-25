using System.IO.Compression;
using System.Text.Json;
using ZachMatcham.Sink.Abstractions;
using ZachMatcham.Sink.Algorithms;
using ZachMatcham.Sink.Contracts;
using ZachMatcham.Sink.Protocol;

namespace ZachMatcham.Sink.Files;

public static class ArchiveBundleReader
{
    public static async Task<bool> NeedsPartAsync(ArchivePart part, IBlobStore blobs, CancellationToken ct = default)
    {
        foreach (var member in part.Members)
            if (member.Name.StartsWith("records/", StringComparison.Ordinal) || !await blobs.ContainsAsync(member.Content, ct))
                return true;
        return false;
    }

    public static async Task<ReplicaSnapshot?> ReadAsync(ArchiveManifest manifest, IBlobStore archives,
        IBlobStore blobs, CancellationToken ct = default)
    {
        ArchiveValidation.Validate(manifest);
        var aggregates = new List<AggregateEnvelope>();
        var accepted = new HashSet<Guid>();
        var keys = new HashSet<AggregateKey>();
        foreach (var part in manifest.Parts)
        {
            if (!await NeedsPartAsync(part, blobs, ct)) continue;
            await using var input = await archives.OpenReadAsync(part.Blob, ct);
            using var zip = new ZipArchive(input, ZipArchiveMode.Read);
            if (zip.Entries.Count != part.Members.Count || zip.Entries.Select(e => e.FullName).Distinct().Count() != zip.Entries.Count)
                throw new InvalidDataException("Unexpected or duplicate archive entries.");
            foreach (var member in part.Members)
            {
                var entry = zip.GetEntry(member.Name) ?? throw new InvalidDataException("Missing archive member.");
                if (entry.Length != member.Content.Length || ((entry.ExternalAttributes >> 16) & 0xf000) == 0xa000)
                    throw new InvalidDataException("Invalid archive entry.");
                await using var stream = entry.Open();
                if (member.Name.StartsWith("blobs/", StringComparison.Ordinal))
                {
                    // Never extract paths from ZIP metadata. The blob store verifies and publishes by hash.
                    await blobs.PutAsync(member.Content, stream, ct);
                    continue;
                }
                var bytes = new byte[checked((int)member.Content.Length)];
                await stream.ReadExactlyAsync(bytes, ct);
                if (stream.ReadByte() != -1 || PayloadHasher.Hash(bytes) != member.Content.Hash)
                    throw new InvalidDataException("Record integrity failure.");
                var records = JsonSerializer.Deserialize<ArchiveRecords>(bytes) ?? throw new InvalidDataException();
                if (records.Aggregates is null || records.AcceptedOperationIds is null) throw new InvalidDataException();
                foreach (var aggregate in records.Aggregates)
                {
                    ProtocolValidation.Validate(aggregate);
                    if (!keys.Add(aggregate.Aggregate)) throw new InvalidDataException("Duplicate snapshot aggregate.");
                    aggregates.Add(aggregate);
                }
                foreach (var id in records.AcceptedOperationIds)
                    if (id == Guid.Empty || !accepted.Add(id)) throw new InvalidDataException("Invalid accepted operation ID.");
            }
        }
        if (manifest.Cursor is null) return null;
        var expected = aggregates.SelectMany(a => a.Blobs).ToHashSet();
        var included = manifest.Parts.SelectMany(p => p.Members)
            .Where(m => m.Name.StartsWith("blobs/", StringComparison.Ordinal)).Select(m => m.Content).ToHashSet();
        if (!expected.SetEquals(included)) throw new InvalidDataException("Snapshot attachment manifest mismatch.");
        return new(manifest.Scope, manifest.Cursor.Value, aggregates, accepted.ToArray());
    }
}
