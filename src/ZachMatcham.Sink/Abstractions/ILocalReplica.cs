using ZachMatcham.Sink.Contracts;

namespace ZachMatcham.Sink.Abstractions;

public interface ILocalReplica
{
    string Scope { get; }
    Task<IAsyncDisposable> AcquireSyncLeaseAsync(CancellationToken ct = default);
    Task<int> GetUnresolvedCountAsync(CancellationToken ct = default);

    // Atomically freezes selected operations before returning them. Retries return identical bytes.
    Task<IReadOnlyList<SinkOperation>> GetPendingAsync(int limit, CancellationToken ct = default);
    Task<SinkCursor> GetCursorAsync(CancellationToken ct = default);
    Task AcknowledgeAsync(PushResponse push, CancellationToken ct = default);
    Task ApplyAndCheckpointAsync(PullResponse pull, CancellationToken ct = default);
    Task InstallSnapshotAsync(ReplicaSnapshot snapshot, CancellationToken ct = default);
}