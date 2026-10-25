using ZachMatcham.Sink.Abstractions;

namespace ZachMatcham.Sink.Server;

public interface ISinkServer : ISinkTransport
{
    Task<ReplicaSnapshot> ExportSnapshotAsync(string scope, CancellationToken ct = default);
}