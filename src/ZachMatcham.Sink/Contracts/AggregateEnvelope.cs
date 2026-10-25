namespace ZachMatcham.Sink.Contracts;

public sealed record AggregateEnvelope(
    AggregateKey Aggregate,
    long Version,
    int PayloadSchemaVersion,
    bool IsDeleted,
    ReadOnlyMemory<byte> Payload,
    IReadOnlyList<BlobReference> Blobs
);