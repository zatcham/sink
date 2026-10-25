namespace ZachMatcham.Sink.Contracts;

public sealed record PushRequest(string Scope, IReadOnlyList<SinkOperation> Operations);