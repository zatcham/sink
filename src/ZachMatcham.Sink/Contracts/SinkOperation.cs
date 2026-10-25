namespace ZachMatcham.Sink.Contracts;

public enum SinkOperationKind
{
    Create,
    Replace,
    Delete
}

public sealed record SinkOperation(
    Guid OperationId,
    AggregateKey Aggregate,
    SinkOperationKind Kind,
    long? BaseVersion,
    int PayloadSchemaVersion,
    ReadOnlyMemory<byte> Payload,
    string PayloadHash,
    IReadOnlyList<Guid> Dependencies,
    IReadOnlyList<BlobReference> RequiredBlobs);