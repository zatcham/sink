namespace ZachMatcham.Sink.Abstractions;

public interface IAggregateCodec<T>
{
    string AggregateType { get; }
    int SchemaVersion { get; }
    ReadOnlyMemory<byte> Encode(T aggregate);
    T Decode(ReadOnlyMemory<byte> payload, int schemaVersion);
}