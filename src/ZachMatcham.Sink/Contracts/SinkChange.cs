namespace ZachMatcham.Sink.Contracts;

public sealed record SinkChange(
    long Sequence,
    Guid OperationId,
    AggregateKey Aggregate,
    long AggregateVersion,
    int PayloadSchemaVersion,
    bool IsDeleted,
    ReadOnlyMemory<byte> PostImage,
    IReadOnlyList<BlobReference> Blobs);