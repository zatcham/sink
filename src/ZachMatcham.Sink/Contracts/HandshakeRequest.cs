namespace ZachMatcham.Sink.Contracts;

public sealed record HandshakeRequest(
    string Scope,
    int MinProtocolVersion,
    int MaxProtocolVersion,
    string ApplicationVersion,
    int DatabaseSchemaVersion,
    IReadOnlyList<PayloadDescriptor> PayloadSchemas,
    SinkCursor? Cursor,
    IReadOnlyList<string> Capabilities
);