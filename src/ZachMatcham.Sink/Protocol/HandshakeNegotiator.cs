using ZachMatcham.Sink.Contracts;

namespace ZachMatcham.Sink.Protocol;

public static class HandshakeNegotiator
{
    // The host must authorise the scope before calling this method
    public static HandshakeResponse Negotiate(HandshakeRequest request, string authorisedScope,
        SinkCursor highWatermark, long oldestRetainedSequence,
        IReadOnlyList<PayloadDescriptor> serverSchemas, IReadOnlyList<string> serverCapabilities)
    {
        ProtocolValidation.Validate(request);
        if (request.Scope != authorisedScope)
            throw new UnauthorizedAccessException("Replication scope mismatch.");
        if (request.MinProtocolVersion > ProtocolValidation.Version ||
            request.MaxProtocolVersion < ProtocolValidation.Version)
            throw new NotSupportedException("No compatible protocol version; an application update is required.");

        ArgumentNullException.ThrowIfNull(serverCapabilities);
        var bootstrap = request.Cursor is not { } cursor || cursor.Epoch != highWatermark.Epoch
                                                         || cursor.Sequence < oldestRetainedSequence - 1 ||
                                                         cursor.Sequence > highWatermark.Sequence;
        var response = new HandshakeResponse(authorisedScope, ProtocolValidation.Version, highWatermark,
            oldestRetainedSequence, bootstrap, serverSchemas,
            [
                .. serverCapabilities.Intersect(request.Capabilities, StringComparer.Ordinal)
                    .Order(StringComparer.Ordinal)
            ]);
        ProtocolValidation.Validate(response);
        foreach (var schema in serverSchemas)
        {
            var supported = request.PayloadSchemas.SingleOrDefault(s => s.AggregateType == schema.AggregateType);
            if (supported is null || supported.MinVersion > schema.MinVersion ||
                supported.MaxVersion < schema.MaxVersion)
                throw new NotSupportedException($"Unsupported payload schema for {schema.AggregateType}.");
        }

        return response;
    }
}