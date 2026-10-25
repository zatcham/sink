namespace ZachMatcham.Sink.Contracts;

public enum OperationOutcome
{
    Accepted,
    Conflict,
    Rejected,
    Blocked,
    TransientFailure
}

// An acceptance identifies the committed echo; it never advances the local cursor.
public sealed record OperationResult(
    Guid OperationId,
    OperationOutcome Outcome,
    long? AggregateVersion = null,
    long? ChangeSequence = null,
    string? ErrorCode = null,
    AggregateEnvelope? Current = null
);