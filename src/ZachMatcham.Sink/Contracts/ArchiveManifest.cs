namespace ZachMatcham.Sink.Contracts;

public sealed record ArchiveMember(string Name, BlobReference Content);
public sealed record ArchivePart(BlobReference Blob, IReadOnlyList<ArchiveMember> Members);
public sealed record ArchiveManifest(int Version, string Scope, DateTimeOffset ExpiresAt,
    SinkCursor? Cursor, IReadOnlyList<ArchivePart> Parts);
public sealed record SignedArchiveManifest(string KeyId, byte[] Content, byte[] Signature);
public sealed record BlobArchiveRequest(IReadOnlyList<BlobReference> Blobs);
public sealed record ArchiveRecords(IReadOnlyList<AggregateEnvelope> Aggregates, IReadOnlyList<Guid> AcceptedOperationIds);

public interface IArchivePublisher
{
    Task<SignedArchiveManifest> BootstrapAsync(ReplicaSnapshot snapshot, CancellationToken ct = default);
    Task<SignedArchiveManifest> BlobsAsync(string scope, IReadOnlyList<BlobReference> blobs, CancellationToken ct = default);
}
