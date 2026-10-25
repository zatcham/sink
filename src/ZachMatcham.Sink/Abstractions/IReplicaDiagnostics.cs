using ZachMatcham.Sink.Contracts;
namespace ZachMatcham.Sink.Abstractions;

public sealed record ReplicaDiagnostics(int PendingCount, DateTimeOffset? OldestPendingAt, int UnresolvedCount, SinkCursor Cursor);
public interface IReplicaDiagnostics
{
    Task<ReplicaDiagnostics> GetDiagnosticsAsync(CancellationToken ct = default);
}
