using Npgsql;
using ZachMatcham.Sink.Abstractions;
using ZachMatcham.Sink.Algorithms;
using ZachMatcham.Sink.Contracts;
using ZachMatcham.Sink.Protocol;
using ZachMatcham.Sink.Server;

namespace ZachMatcham.Sink.Postgres;

// One transactional scope row serialises publication, so cursors cannot skip late commits.
public sealed class PostgresStore(
    NpgsqlDataSource dataSource,
    IEnumerable<IServerOperationHandler> handlers,
    IReadOnlyList<PayloadDescriptor> schemas,
    Func<string, IBlobStore>? blobStores = null,
    PayloadUpcaster? upcaster = null) : ISinkServer
{
    private readonly Dictionary<string, IServerOperationHandler>
        _handlers = handlers.ToDictionary(h => h.AggregateType);

    public async Task<HandshakeResponse> HandshakeAsync(HandshakeRequest request, CancellationToken ct = default)
    {
        ProtocolValidation.Validate(request);
        await using var c = await dataSource.OpenConnectionAsync(ct);
        await using var t = await c.BeginTransactionAsync(ct);
        var state = await Lock(c, t, request.Scope, ct);
        return HandshakeNegotiator.Negotiate(request, request.Scope, state.Cursor, state.Oldest, schemas,
            ["blob-ranges"]);
    }

    public async Task<PushResponse> PushAsync(PushRequest request, CancellationToken ct = default)
    {
        ProtocolValidation.Validate(request);
        var sorted = DependencySorter.Sort(request.Operations);
        var results = new List<OperationResult>();
        foreach (var operation in sorted)
        {
            ct.ThrowIfCancellationRequested();
            await using var c = await dataSource.OpenConnectionAsync(ct);
            await using var t = await c.BeginTransactionAsync(ct);
            var state = await Lock(c, t, request.Scope, ct);
            var digest = PayloadHasher.Hash(SinkJson.Serialize(operation));
            await using (var cmd = Command(c, t,
                             "SELECT digest,body FROM sink_operation_inbox WHERE scope=$1 AND id=$2", request.Scope,
                             operation.OperationId))
            await using (var reader = await cmd.ExecuteReaderAsync(ct))
            {
                if (await reader.ReadAsync(ct))
                {
                    if (reader.GetString(0) != digest)
                        throw new ArgumentException("Operation ID reused with a different request.");
                    results.Add(SinkJson.Deserialize<OperationResult>((byte[])reader[1]));
                    continue;
                }
            }

            var current = await Current(c, t, request.Scope, operation.Aggregate);
            OperationResult? result = null;
            foreach (var dependency in operation.Dependencies)
                if (!Equals(
                        await Scalar(c, t, "SELECT accepted FROM sink_operation_inbox WHERE scope=$1 AND id=$2",
                            request.Scope, dependency), true))
                    result = new OperationResult(operation.OperationId, OperationOutcome.Blocked,
                        ErrorCode: "dependency-unavailable");
            if (result is null && (operation.Kind == SinkOperationKind.Create
                    ? current is not null
                    : current is null || current.IsDeleted || current.Version != operation.BaseVersion))
                result = new OperationResult(operation.OperationId, OperationOutcome.Conflict,
                    ErrorCode: "stale-version", Current: current);
            var schema = schemas.SingleOrDefault(s => s.AggregateType == operation.Aggregate.Type);
            if (result is null && (schema is null || operation.PayloadSchemaVersion > schema.MaxVersion ||
                                   !_handlers.ContainsKey(operation.Aggregate.Type)))
                result = new OperationResult(operation.OperationId, OperationOutcome.Rejected,
                    ErrorCode: "unsupported-schema");
            if (result is null)
                foreach (var blob in operation.RequiredBlobs)
                    if (blobStores is null || !await blobStores(request.Scope).ContainsAsync(blob, ct))
                        result = new OperationResult(operation.OperationId, OperationOutcome.TransientFailure,
                            ErrorCode: "required-blob-unavailable");
            if (result is null)
            {
                await t.SaveAsync("business", ct);
                try
                {
                    var proposed = operation;
                    if (operation.PayloadSchemaVersion < schema!.MaxVersion)
                    {
                        if (upcaster is null) throw new OperationRejectedException("unsupported-schema");
                        var upgraded = upcaster.Upcast(new AggregateEnvelope(operation.Aggregate, current?.Version ?? 1,
                                operation.PayloadSchemaVersion,
                                operation.Kind == SinkOperationKind.Delete, operation.Payload, operation.RequiredBlobs),
                            schema.MaxVersion);
                        proposed = operation with
                        {
                            Payload = upgraded.Payload,
                            PayloadSchemaVersion = upgraded.PayloadSchemaVersion,
                            PayloadHash = PayloadHasher.Hash(upgraded.Payload.Span)
                        };
                    }

                    var canonical = await _handlers[operation.Aggregate.Type]
                        .ApplyAsync(request.Scope, proposed, current, c, t, ct);
                    canonical = canonical with { Version = checked((current?.Version ?? 0) + 1) };
                    ProtocolValidation.Validate(canonical);
                    if (canonical.Aggregate != operation.Aggregate || canonical.IsDeleted !=
                                                                   (operation.Kind == SinkOperationKind.Delete)
                                                                   || canonical.PayloadSchemaVersion !=
                                                                   schema.MaxVersion)
                        throw new InvalidOperationException("Invalid canonical handler result.");
                    foreach (var blob in canonical.Blobs)
                        if (blobStores is null || !await blobStores(request.Scope).ContainsAsync(blob, ct))
                            throw new OperationRejectedException("invalid-canonical-blob");
                    var sequence = checked(state.Cursor.Sequence + 1);
                    var change = new SinkChange(sequence, operation.OperationId, canonical.Aggregate, canonical.Version,
                        canonical.PayloadSchemaVersion, canonical.IsDeleted, canonical.Payload, canonical.Blobs);
                    await Execute(c, t,
                        "INSERT INTO sink_aggregate_current VALUES($1,$2,$3,$4) ON CONFLICT(scope,type,id) DO UPDATE SET body=excluded.body",
                        request.Scope, canonical.Aggregate.Type, canonical.Aggregate.Id, SinkJson.Serialize(canonical));
                    await Execute(c, t, "INSERT INTO sink_changes VALUES($1,$2,$3)", request.Scope, sequence,
                        SinkJson.Serialize(change));
                    await Execute(c, t, "UPDATE sink_scopes SET sequence=$1 WHERE scope=$2", sequence, request.Scope);
                    result = new OperationResult(operation.OperationId, OperationOutcome.Accepted, canonical.Version,
                        sequence);
                }
                catch (OperationRejectedException ex)
                {
                    await t.RollbackAsync("business", ct);
                    result = new OperationResult(operation.OperationId, OperationOutcome.Rejected,
                        ErrorCode: ex.Message);
                }
                catch (NotSupportedException)
                {
                    await t.RollbackAsync("business", ct);
                    result = new OperationResult(operation.OperationId, OperationOutcome.Rejected,
                        ErrorCode: "unsupported-schema");
                }
            }

            if (result.Outcome != OperationOutcome.TransientFailure)
                await Execute(c, t, "INSERT INTO sink_operation_inbox VALUES($1,$2,$3,$4,$5)", request.Scope,
                    operation.OperationId, digest, SinkJson.Serialize(result),
                    result.Outcome == OperationOutcome.Accepted);
            await t.CommitAsync(ct);
            results.Add(result);
        }

        return new PushResponse(request.Scope, results);
    }

    public async Task<PullResponse> PullAsync(PullRequest request, CancellationToken ct = default)
    {
        ProtocolValidation.Validate(request);
        await using var c = await dataSource.OpenConnectionAsync(ct);
        await using var t = await c.BeginTransactionAsync(ct);
        var state = await Lock(c, t, request.Scope, ct);
        if (request.Cursor.Epoch != state.Cursor.Epoch || request.Cursor.Sequence < state.Oldest - 1 ||
            request.Cursor.Sequence > state.Cursor.Sequence)
            throw new CursorExpiredException();
        var changes = new List<SinkChange>();
        await using var cmd = Command(c, t,
            "SELECT body FROM sink_changes WHERE scope=$1 AND sequence>$2 ORDER BY sequence LIMIT $3", request.Scope,
            request.Cursor.Sequence, Math.Min(request.MaxChanges, 1000) + 1);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        var more = false;
        while (await reader.ReadAsync(ct))
        {
            if (changes.Count >= Math.Min(request.MaxChanges, 1000))
            {
                more = true;
                break;
            }

            var change = SinkJson.Deserialize<SinkChange>((byte[])reader[0]);
            changes.Add(change);
            if (SinkJson.Serialize(new PullResponse(request.Scope, changes,
                    new SinkCursor(state.Cursor.Epoch, change.Sequence), false)).Length > request.MaxBytes)
            {
                changes.RemoveAt(changes.Count - 1);
                more = true;
                if (changes.Count == 0) throw new ArgumentException("A change exceeds the requested byte limit.");
                break;
            }
        }

        return new PullResponse(request.Scope, changes,
            changes.Count == 0 ? request.Cursor : new SinkCursor(state.Cursor.Epoch, changes[^1].Sequence), more);
    }

    public async Task<ReplicaSnapshot> ExportSnapshotAsync(string scope, CancellationToken ct = default)
    {
        await using var c = await dataSource.OpenConnectionAsync(ct);
        await using var t = await c.BeginTransactionAsync(ct);
        var state = await Lock(c, t, scope, ct);
        var aggregates = new List<AggregateEnvelope>();
        var accepted = new List<Guid>();
        await using (var cmd = Command(c, t, "SELECT body FROM sink_aggregate_current WHERE scope=$1 ORDER BY type,id",
                         scope))
        await using (var reader = await cmd.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
                aggregates.Add(SinkJson.Deserialize<AggregateEnvelope>((byte[])reader[0]));
        }

        await using (var cmd = Command(c, t,
                         "SELECT id FROM sink_operation_inbox WHERE scope=$1 AND accepted ORDER BY id", scope))
        await using (var reader = await cmd.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct)) accepted.Add(reader.GetGuid(0));
        }

        return new ReplicaSnapshot(scope, state.Cursor, aggregates, accepted);
    }

    private static NpgsqlCommand Command(NpgsqlConnection c, NpgsqlTransaction t, string sql, params object?[] values)
    {
        var cmd = new NpgsqlCommand(sql, c, t);
        foreach (var value in values) cmd.Parameters.Add(new NpgsqlParameter { Value = value ?? DBNull.Value });
        return cmd;
    }

    private static async Task Execute(NpgsqlConnection c, NpgsqlTransaction t, string sql, params object?[] values)
    {
        await using var cmd = Command(c, t, sql, values);
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task<object?> Scalar(NpgsqlConnection c, NpgsqlTransaction t, string sql,
        params object?[] values)
    {
        await using var cmd = Command(c, t, sql, values);
        return await cmd.ExecuteScalarAsync();
    }

    public async Task InitialiseAsync(string scope, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(scope);
        await using var c = await dataSource.OpenConnectionAsync(ct);
        await using var t = await c.BeginTransactionAsync(ct);
        await Execute(c, t, """
                            CREATE TABLE IF NOT EXISTS sink_scopes(scope text PRIMARY KEY, epoch uuid NOT NULL, sequence bigint NOT NULL DEFAULT 0, oldest bigint NOT NULL DEFAULT 1);
                            CREATE TABLE IF NOT EXISTS sink_aggregate_current(scope text NOT NULL REFERENCES sink_scopes, type text NOT NULL, id uuid NOT NULL, body bytea NOT NULL, PRIMARY KEY(scope,type,id));
                            CREATE TABLE IF NOT EXISTS sink_changes(scope text NOT NULL REFERENCES sink_scopes, sequence bigint NOT NULL, body bytea NOT NULL, PRIMARY KEY(scope,sequence));
                            CREATE TABLE IF NOT EXISTS sink_operation_inbox(scope text NOT NULL REFERENCES sink_scopes, id uuid NOT NULL, digest text NOT NULL, body bytea NOT NULL, accepted boolean NOT NULL, PRIMARY KEY(scope,id));
                            """);
        await Execute(c, t, "INSERT INTO sink_scopes(scope,epoch) VALUES($1,$2) ON CONFLICT DO NOTHING", scope,
            Guid.NewGuid());
        await t.CommitAsync(ct);
    }

    private static async Task<(SinkCursor Cursor, long Oldest)> Lock(NpgsqlConnection c, NpgsqlTransaction t,
        string scope, CancellationToken ct)
    {
        await using var cmd = Command(c, t, "SELECT epoch,sequence,oldest FROM sink_scopes WHERE scope=$1 FOR UPDATE",
            scope);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct)) throw new UnauthorizedAccessException("Unknown scope.");
        return (new SinkCursor(reader.GetGuid(0), reader.GetInt64(1)), reader.GetInt64(2));
    }

    private static async Task<AggregateEnvelope?> Current(NpgsqlConnection c, NpgsqlTransaction t, string scope,
        AggregateKey key)
    {
        var bytes = await Scalar(c, t, "SELECT body FROM sink_aggregate_current WHERE scope=$1 AND type=$2 AND id=$3",
            scope, key.Type, key.Id);
        return bytes is byte[] body ? SinkJson.Deserialize<AggregateEnvelope>(body) : null;
    }

    public async Task CompactAsync(string scope, long throughSequence, CancellationToken ct = default)
    {
        await using var c = await dataSource.OpenConnectionAsync(ct);
        await using var t = await c.BeginTransactionAsync(ct);
        var state = await Lock(c, t, scope, ct);
        if (throughSequence < state.Oldest - 1 || throughSequence > state.Cursor.Sequence)
            throw new ArgumentOutOfRangeException(nameof(throughSequence));
        await Execute(c, t, "DELETE FROM sink_changes WHERE scope=$1 AND sequence<=$2", scope, throughSequence);
        await Execute(c, t, "UPDATE sink_scopes SET oldest=$1 WHERE scope=$2", checked(throughSequence + 1), scope);
        await t.CommitAsync(ct);
    }
}