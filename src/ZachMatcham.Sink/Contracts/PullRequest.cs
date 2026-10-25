namespace ZachMatcham.Sink.Contracts;

public sealed record PullRequest(
    string Scope,
    SinkCursor Cursor,
    int MaxChanges = 250,
    int MaxBytes = 4 * 1024 * 1024
);