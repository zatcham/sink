namespace ZachMatcham.Sink.Abstractions;

public interface IAggregateUpcaster
{
    string AggregateType { get; }
    int FromVersion { get; }
    int ToVersion { get; }
    ReadOnlyMemory<byte> Upcast(ReadOnlyMemory<byte> payload);
}