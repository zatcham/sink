namespace ZachMatcham.Sink.Contracts;

public sealed record HandshakeResponse(
    string Scope,
    int ProtocolVersion,
    SinkCursor HighWatermark,
    long OldestRetainedSequence,
    bool RequiresBootstrap,
    IReadOnlyList<PayloadDescriptor> PayloadSchemas,
    IReadOnlyList<string> Capabilities
);