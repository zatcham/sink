using ZachMatcham.Sink.Algorithms;
using ZachMatcham.Sink.Contracts;

namespace ZachMatcham.Sink.Protocol;

public static class ProtocolValidation
{
    public const int Version = 1;

    public static void Validate(object message)
    {
        ArgumentNullException.ThrowIfNull(message);
        switch (message)
        {
            case AggregateKey key:
                Text(key.Type);
                Require(key.Id.Version == 7 && (key.Id.ToByteArray(true)[8] & 0xc0) == 0x80,
                    "Aggregate IDs must be RFC UUIDv7.");
                break;
            case SinkCursor cursor:
                Require(cursor.Epoch != Guid.Empty && cursor.Sequence >= 0, "Invalid cursor.");
                break;
            case BlobReference blob:
                Hash(blob.Hash);
                Require(blob.Length >= 0, "Invalid blob length.");
                break;
            case AggregateEnvelope envelope:
                Validate(envelope.Aggregate);
                Require(envelope.Version > 0, "Invalid aggregate version.");
                State(envelope.PayloadSchemaVersion, envelope.IsDeleted, envelope.Payload, envelope.Blobs);
                break;
            case SinkOperation operation:
                Require(operation.OperationId != Guid.Empty, "An operation ID is required.");
                Validate(operation.Aggregate);
                Require(Enum.IsDefined(operation.Kind), "Unknown operation kind.");
                Require(
                    operation.Kind == SinkOperationKind.Create
                        ? operation.BaseVersion is null
                        : operation.BaseVersion > 0,
                    "Creates have no base version; replacements and deletes require a positive base version.");
                State(operation.PayloadSchemaVersion, operation.Kind == SinkOperationKind.Delete,
                    operation.Payload, operation.RequiredBlobs);
                Hash(operation.PayloadHash);
                Require(operation.PayloadHash == PayloadHasher.Hash(operation.Payload.Span), "Payload hash mismatch.");
                ArgumentNullException.ThrowIfNull(operation.Dependencies);
                Require(operation.Dependencies.Count <= 1024, "Too many dependencies.");
                Require(operation.Dependencies.All(id => id != Guid.Empty && id != operation.OperationId)
                        && operation.Dependencies.Distinct().Count() == operation.Dependencies.Count,
                    "Invalid dependencies.");
                break;
            case SinkChange change:
                Require(change.Sequence > 0 && change.AggregateVersion > 0 && change.OperationId != Guid.Empty,
                    "Invalid change identity or version.");
                Validate(change.Aggregate);
                State(change.PayloadSchemaVersion, change.IsDeleted, change.PostImage, change.Blobs);
                break;
            case PushRequest push:
                Text(push.Scope);
                Items(push.Operations);
                Require(push.Operations.Select(o => o.OperationId).Distinct().Count() == push.Operations.Count,
                    "Duplicate operation IDs.");
                break;
            case PushResponse push:
                Text(push.Scope);
                Items(push.Results);
                Require(push.Results.Select(r => r.OperationId).Distinct().Count() == push.Results.Count,
                    "Duplicate result IDs.");
                break;
            case PullRequest pull:
                Text(pull.Scope);
                Validate(pull.Cursor);
                Require(pull.MaxChanges > 0 && pull.MaxBytes > 0, "Page limits must be positive.");
                break;
            case PullResponse pull:
                Text(pull.Scope);
                Validate(pull.NextCursor);
                Items(pull.Changes);
                long previous = 0;
                foreach (var change in pull.Changes)
                {
                    Require(change.Sequence > previous, "Changes must be strictly ordered.");
                    previous = change.Sequence;
                }

                Require(pull.Changes.Count == 0 ? !pull.HasMore : previous == pull.NextCursor.Sequence,
                    "Cursor must identify the final change; empty pages cannot claim more changes.");
                break;
            case OperationResult result:
                Require(result.OperationId != Guid.Empty && Enum.IsDefined(result.Outcome),
                    "Invalid operation result.");
                if (result.Outcome == OperationOutcome.Accepted)
                {
                    Require(result.AggregateVersion > 0 && result.ChangeSequence > 0 && result.ErrorCode is null
                            && result.Current is null, "Acceptance requires committed version and sequence only.");
                }
                else
                {
                    Text(result.ErrorCode);
                    Require(result.AggregateVersion is null && result.ChangeSequence is null,
                        "An unsuccessful result cannot acknowledge a commit.");
                    Require(result.Current is null || result.Outcome == OperationOutcome.Conflict,
                        "Only conflicts may include current state.");
                }

                if (result.Current is not null) Validate(result.Current);
                break;
            case SinkConflict conflict:
                Validate(conflict.Proposal);
                Text(conflict.Reason);
                if (conflict.Original is not null)
                {
                    Validate(conflict.Original);
                    Require(conflict.Original.Aggregate == conflict.Proposal.Aggregate,
                        "Conflict base identity mismatch.");
                }

                if (conflict.Remote is not null)
                {
                    Validate(conflict.Remote);
                    Require(conflict.Remote.Aggregate == conflict.Proposal.Aggregate,
                        "Conflict remote identity mismatch.");
                }

                break;
            case PayloadDescriptor schema:
                Text(schema.AggregateType);
                Require(schema.MinVersion > 0 && schema.MaxVersion >= schema.MinVersion,
                    "Invalid payload schema range.");
                break;
            case HandshakeRequest handshake:
                Text(handshake.Scope);
                Text(handshake.ApplicationVersion);
                Require(handshake.MinProtocolVersion > 0 && handshake.MaxProtocolVersion >= handshake.MinProtocolVersion
                                                         && handshake.DatabaseSchemaVersion > 0,
                    "Invalid client compatibility metadata.");
                Schemas(handshake.PayloadSchemas);
                Capabilities(handshake.Capabilities);
                if (handshake.Cursor is { } clientCursor) Validate(clientCursor);
                break;
            case HandshakeResponse handshake:
                Text(handshake.Scope);
                Validate(handshake.HighWatermark);
                Require(handshake.ProtocolVersion == Version, "Unsupported protocol version.");
                Require(handshake.OldestRetainedSequence > 0
                        && handshake.OldestRetainedSequence - 1 <= handshake.HighWatermark.Sequence,
                    "Invalid retention boundary.");
                Schemas(handshake.PayloadSchemas);
                Capabilities(handshake.Capabilities);
                break;
            default:
                throw new ArgumentException($"Unsupported protocol type: {message.GetType().Name}.");
        }
    }

    public static void ValidatePage(PullRequest request, PullResponse response)
    {
        Validate(request);
        Validate(response);
        Require(request.Scope == response.Scope && request.Cursor.Epoch == response.NextCursor.Epoch,
            "Page scope or epoch mismatch; bootstrap may be required.");
        Require(response.Changes.Count <= request.MaxChanges, "Page exceeds requested item limit.");
        Require(SinkJson.Serialize(response).Length <= request.MaxBytes, "Page exceeds requested byte limit.");
        Require(response.Changes.Count == 0
                ? response.NextCursor == request.Cursor
                : response.Changes[0].Sequence > request.Cursor.Sequence,
            "Page must advance without skipping unapplied changes.");
    }

    public static void ValidateResults(PushRequest request, PushResponse response)
    {
        Validate(request);
        Validate(response);
        Require(request.Scope == response.Scope, "Push scope mismatch.");
        Require(request.Operations.Select(o => o.OperationId).ToHashSet()
            .SetEquals(response.Results.Select(r => r.OperationId)), "Every operation requires exactly one result.");
        foreach (var result in response.Results.Where(r => r.Current is not null))
            Require(
                result.Current!.Aggregate ==
                request.Operations.Single(o => o.OperationId == result.OperationId).Aggregate,
                "Conflict result aggregate mismatch.");
    }

    private static void State(int schema, bool deleted, ReadOnlyMemory<byte> payload,
        IReadOnlyList<BlobReference> blobs)
    {
        Require(payload.Length <= 1024 * 1024, "Payloads must not exceed 1 MiB; use blobs for larger content.");
        ArgumentNullException.ThrowIfNull(blobs);
        Require(blobs.Count <= 1024, "Too many blob references.");
        Require(schema > 0, "Payload schema version must be positive.");
        Items(blobs);
        Require(deleted ? payload.IsEmpty && blobs.Count == 0 : !payload.IsEmpty,
            "Live states need a payload; tombstones must have neither payload nor blobs.");
        Require(blobs.Select(b => b.Hash).Distinct().Count() == blobs.Count, "Duplicate blob references.");
    }

    private static void Schemas(IReadOnlyList<PayloadDescriptor> schemas)
    {
        Items(schemas);
        Require(schemas.Select(s => s.AggregateType).Distinct().Count() == schemas.Count,
            "Duplicate aggregate schemas.");
    }

    private static void Capabilities(IReadOnlyList<string> capabilities)
    {
        ArgumentNullException.ThrowIfNull(capabilities);
        foreach (var capability in capabilities) Text(capability);
        Require(capabilities.Distinct().Count() == capabilities.Count, "Duplicate capabilities.");
    }

    private static void Items<T>(IReadOnlyList<T> items)
    {
        ArgumentNullException.ThrowIfNull(items);
        foreach (var item in items) Validate(item!);
    }

    private static void Hash(string hash)
    {
        Require(hash is { Length: 64 }
                && hash.All(c => c is >= '0' and <= '9' or >= 'a' and <= 'f'), "Expected a lowercase SHA-256 hash.");
    }

    private static void Text(string? text)
    {
        Require(text is { Length: <= 1024 } && !string.IsNullOrWhiteSpace(text), "A non-empty value is required.");
    }

    private static void Require(bool condition, string message)
    {
        if (!condition) throw new ArgumentException(message);
    }
}