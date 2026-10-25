using ZachMatcham.Sink.Contracts;

namespace ZachMatcham.Sink;

public enum OperationState
{
    Pending,
    InFlight,
    AcceptedAwaitingEcho,
    Reconciled,
    Conflict,
    Rejected,
    Blocked
}

public sealed record LocalOperation(SinkOperation Operation, OperationState State, string? Reason);

public sealed class CursorExpiredException() : Exception("The cursor has expired; a verified bootstrap is required.");

public sealed class OperationRejectedException(string code) : Exception(code);

public sealed record ReplicaSnapshot(
    string Scope,
    SinkCursor Cursor,
    IReadOnlyList<AggregateEnvelope> Aggregates,
    IReadOnlyList<Guid> AcceptedOperationIds);