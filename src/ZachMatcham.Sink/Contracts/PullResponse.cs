namespace ZachMatcham.Sink.Contracts;

public sealed record PullResponse(
    string Scope,
    IReadOnlyList<SinkChange> Changes,
    SinkCursor NextCursor,
    bool HasMore);