namespace ZachMatcham.Sink.Contracts;

public sealed record PushResponse(string Scope, IReadOnlyList<OperationResult> Results);