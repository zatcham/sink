using Microsoft.Data.Sqlite;
using SQLitePCL;
using ZachMatcham.Sink.Abstractions;
using ZachMatcham.Sink.Algorithms;
using ZachMatcham.Sink.Contracts;
using ZachMatcham.Sink.Protocol;

namespace ZachMatcham.Sink.Sqlite;

public sealed class SqliteReplica : ILocalReplica, IReplicaDiagnostics
{
    private readonly IBlobStore? _blobs;
    private readonly string _connectionString;
    private readonly Dictionary<string, IAggregateProjector> _projectors;

    public SqliteReplica(string connectionString, string scope, IEnumerable<IAggregateProjector>? projectors = null,
        IBlobStore? blobs = null, bool initialiseNativeProvider = true)
    {
        if (initialiseNativeProvider) Batteries_V2.Init();
        ArgumentException.ThrowIfNullOrWhiteSpace(scope);
        _connectionString = connectionString;
        Scope = scope;
        _projectors = (projectors ?? []).ToDictionary(p => p.AggregateType);
        _blobs = blobs;
    }

    public string Scope { get; }

    public async Task<IReadOnlyList<SinkOperation>> GetPendingAsync(int limit, CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);
        await using var u = await BeginUnitOfWorkAsync(ct);
        var rows = await Rows(u);
        var byId = rows.ToDictionary(r => r.Operation.OperationId);
        var selected = new List<SinkOperation>();
        var aggregates = new HashSet<AggregateKey>();
        foreach (var row in rows)
        {
            if (row.State is not (OperationState.Pending or OperationState.InFlight)) continue;
            if (!row.Operation.Dependencies.All(id =>
                    byId.TryGetValue(id, out var d) && d.State == OperationState.Reconciled)) continue;
            if (!aggregates.Add(row.Operation.Aggregate)) continue;
            var op = row.Operation;
            if (row.State == OperationState.Pending &&
                op.Dependencies.Any(id => byId[id].Operation.Aggregate == op.Aggregate))
            {
                var shadow = await Shadow(u, op.Aggregate) ??
                             throw new InvalidOperationException("Missing predecessor echo.");
                op = op with
                {
                    BaseVersion = shadow.Version,
                    Kind = op.Kind == SinkOperationKind.Delete ? op.Kind : SinkOperationKind.Replace
                };
            }

            await u.Execute("UPDATE sink_outbox SET body=$0,state=$1 WHERE id=$2", SinkJson.Serialize(op),
                (int)OperationState.InFlight, op.OperationId.ToString());
            selected.Add(op);
            if (selected.Count == limit) break;
        }

        await u.CommitAsync(ct);
        return selected;
    }

    public async Task<SinkCursor> GetCursorAsync(CancellationToken ct = default)
    {
        await using var u = await BeginUnitOfWorkAsync(ct);
        return await Cursor(u);
    }

    public async Task AcknowledgeAsync(PushResponse push, CancellationToken ct = default)
    {
        ProtocolValidation.Validate(push);
        if (push.Scope != Scope) throw new UnauthorizedAccessException();
        await using var u = await BeginUnitOfWorkAsync(ct);
        var rows = await Rows(u);
        foreach (var result in push.Results)
        {
            var row = rows.SingleOrDefault(r => r.Operation.OperationId == result.OperationId) ??
                      throw new ArgumentException("Unknown acknowledgement.");
            if (row.State == OperationState.Reconciled) continue;
            if (row.State is not (OperationState.InFlight or OperationState.AcceptedAwaitingEcho))
                throw new ArgumentException("Operation was not transmitted.");
            if (result.Outcome == OperationOutcome.Accepted)
                await u.Execute("UPDATE sink_outbox SET state=$0 WHERE id=$1", (int)OperationState.AcceptedAwaitingEcho,
                    result.OperationId.ToString());
            else if (result.Outcome != OperationOutcome.TransientFailure)
                await Reject(u, row,
                    result.Outcome == OperationOutcome.Conflict ? OperationState.Conflict : OperationState.Rejected,
                    result.ErrorCode!, ct);
            // Transient failures retain the frozen operation for identical retry.
        }

        await u.CommitAsync(ct);
    }

    public async Task ApplyAndCheckpointAsync(PullResponse pull, CancellationToken ct = default)
    {
        await using var u = await BeginUnitOfWorkAsync(ct);
        ProtocolValidation.ValidatePage(new PullRequest(Scope, await Cursor(u), int.MaxValue, int.MaxValue), pull);
        foreach (var change in pull.Changes)
        {
            var old = await Shadow(u, change.Aggregate);
            if (old is not null && old.Version >= change.AggregateVersion)
                throw new ArgumentException("Aggregate version regressed.");
            var state = new AggregateEnvelope(change.Aggregate, change.AggregateVersion, change.PayloadSchemaVersion,
                change.IsDeleted, change.PostImage, change.Blobs);
            await SaveShadow(u, state, ct);
            var rows = await Rows(u);
            var echo = rows.SingleOrDefault(r => r.Operation.OperationId == change.OperationId);
            if (echo is not null)
            {
                if (echo.Operation.Aggregate != change.Aggregate || echo.State is not (OperationState.InFlight
                        or OperationState.AcceptedAwaitingEcho or OperationState.Reconciled))
                    throw new ArgumentException("Unexpected operation echo.");
                await u.Execute("UPDATE sink_outbox SET state=$0 WHERE id=$1", (int)OperationState.Reconciled,
                    change.OperationId.ToString());
                var successor = rows.FirstOrDefault(r => r.State == OperationState.Pending
                                                         && r.Operation.Aggregate == change.Aggregate &&
                                                         r.Operation.Dependencies.Contains(change.OperationId));
                if (successor is not null && (!echo.Operation.Payload.Span.SequenceEqual(change.PostImage.Span)
                                              || echo.Operation.PayloadSchemaVersion != change.PayloadSchemaVersion
                                              || !echo.Operation.RequiredBlobs.SequenceEqual(change.Blobs)))
                    await Reject(u, successor, OperationState.Conflict, "canonical-state-changed", ct);
            }
            else
            {
                var pending = rows.FirstOrDefault(r =>
                    r.Operation.Aggregate == change.Aggregate && r.State == OperationState.Pending);
                if (pending is not null) await Reject(u, pending, OperationState.Conflict, "remote-change", ct);
                // In-flight operations must be retried to determine whether the server committed them.
            }

            await Rebuild(u, change.Aggregate, ct);
            if (!(await Rows(u)).Any(r =>
                    r.Operation.Aggregate == change.Aggregate && r.State != OperationState.Reconciled))
                await u.Execute("DELETE FROM sink_pending_bases WHERE type=$0 AND id=$1", change.Aggregate.Type,
                    Id(change.Aggregate));
        }

        await u.Execute("UPDATE sink_replica_state SET epoch=$0,sequence=$1", pull.NextCursor.Epoch.ToString(),
            pull.NextCursor.Sequence);
        await u.CommitAsync(ct);
    }

    public async Task InstallSnapshotAsync(ReplicaSnapshot snapshot, CancellationToken ct = default)
    {
        if (snapshot.Scope != Scope) throw new UnauthorizedAccessException();
        ProtocolValidation.Validate(snapshot.Cursor);
        if (snapshot.Aggregates.Select(a => a.Aggregate).Distinct().Count() != snapshot.Aggregates.Count)
            throw new ArgumentException("Duplicate snapshot aggregate.");
        foreach (var aggregate in snapshot.Aggregates) ProtocolValidation.Validate(aggregate);
        await using var u = await BeginUnitOfWorkAsync(ct);
        var currentCursor = await Cursor(u);
        if (currentCursor.Epoch == snapshot.Cursor.Epoch && currentCursor.Sequence > snapshot.Cursor.Sequence)
            throw new ArgumentException("Snapshot would move the replica backwards.");
        var keys = new HashSet<AggregateKey>(snapshot.Aggregates.Select(a => a.Aggregate));
        using (var cmd = u.Command("SELECT body FROM sink_aggregate_shadows"))
        using (var reader = await cmd.ExecuteReaderAsync())
        {
            while (await reader.ReadAsync())
                keys.Add(SinkJson.Deserialize<AggregateEnvelope>((byte[])reader[0]).Aggregate);
        }

        await u.Execute("DELETE FROM sink_aggregate_shadows; DELETE FROM sink_blob_references;");
        foreach (var aggregate in snapshot.Aggregates) await SaveShadow(u, aggregate, ct);
        foreach (var row in await Rows(u))
        {
            keys.Add(row.Operation.Aggregate);
            if (snapshot.AcceptedOperationIds.Contains(row.Operation.OperationId))
                await u.Execute("UPDATE sink_outbox SET state=$0 WHERE id=$1", (int)OperationState.Reconciled,
                    row.Operation.OperationId.ToString());
            else if (row.State == OperationState.AcceptedAwaitingEcho)
                await Reject(u, row, OperationState.Conflict, "accepted-operation-missing-from-snapshot", ct);
            else if (row.State == OperationState.Pending &&
                     (await Shadow(u, row.Operation.Aggregate))?.Version != row.Operation.BaseVersion)
                await Reject(u, row, OperationState.Conflict, "bootstrap-base-changed", ct);
        }

        foreach (var key in keys)
        {
            await Rebuild(u, key, ct);
            if (!(await Rows(u)).Any(r => r.Operation.Aggregate == key && r.State != OperationState.Reconciled))
                await u.Execute("DELETE FROM sink_pending_bases WHERE type=$0 AND id=$1", key.Type, Id(key));
        }
        await u.Execute("UPDATE sink_replica_state SET epoch=$0,sequence=$1", snapshot.Cursor.Epoch.ToString(),
            snapshot.Cursor.Sequence);
        await u.CommitAsync(ct);
    }

    public async Task<int> GetUnresolvedCountAsync(CancellationToken ct = default)
    {
        await using var u = await BeginUnitOfWorkAsync(ct);
        return Convert.ToInt32(await u.Scalar("SELECT COUNT(*) FROM sink_outbox WHERE state IN ($0,$1,$2)",
            (int)OperationState.Conflict, (int)OperationState.Rejected, (int)OperationState.Blocked));
    }

    public async Task<IAsyncDisposable> AcquireSyncLeaseAsync(CancellationToken ct = default)
    {
        var dataSource = new SqliteConnectionStringBuilder(_connectionString).DataSource;
        if (string.IsNullOrWhiteSpace(dataSource) || dataSource == ":memory:")
            throw new NotSupportedException("Replication requires a durable database file.");
        var lockPath = Path.GetFullPath(dataSource) + ".sync-lock";
        while (true)
        {
            ct.ThrowIfCancellationRequested();
            try
            {
                return new FileStream(lockPath, FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None);
            }
            catch (IOException)
            {
                await Task.Delay(100, ct);
            }
        }
    }

    public async Task InitialiseAsync(CancellationToken ct = default)
    {
        await using var u = await BeginUnitOfWorkAsync(ct);
        await u.Execute("""
                        CREATE TABLE IF NOT EXISTS sink_replica_state(id INTEGER PRIMARY KEY CHECK(id=1), scope TEXT NOT NULL, epoch TEXT NOT NULL, sequence INTEGER NOT NULL, schema_version INTEGER NOT NULL);
                        CREATE TABLE IF NOT EXISTS sink_aggregate_shadows(type TEXT NOT NULL, id BLOB NOT NULL, body BLOB NOT NULL, PRIMARY KEY(type,id));
                        CREATE TABLE IF NOT EXISTS sink_pending_bases(type TEXT NOT NULL, id BLOB NOT NULL, body BLOB, PRIMARY KEY(type,id));
                        CREATE TABLE IF NOT EXISTS sink_outbox(ordinal INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT UNIQUE NOT NULL, type TEXT NOT NULL, aggregate_id BLOB NOT NULL, body BLOB NOT NULL, state INTEGER NOT NULL, reason TEXT);
                        CREATE TABLE IF NOT EXISTS sink_conflicts(id TEXT PRIMARY KEY, body BLOB NOT NULL);
                        CREATE TABLE IF NOT EXISTS sink_blob_references(type TEXT NOT NULL, id BLOB NOT NULL, hash TEXT NOT NULL, PRIMARY KEY(type,id,hash));
                        """);
        await u.Execute("INSERT OR IGNORE INTO sink_replica_state VALUES(1,$0,$1,0,1)", Scope,
            Guid.NewGuid().ToString());
        if ((string?)await u.Scalar("SELECT scope FROM sink_replica_state") != Scope)
            throw new UnauthorizedAccessException("Replica scope mismatch.");
        var schemaVersion = Convert.ToInt32(await u.Scalar("SELECT schema_version FROM sink_replica_state"));
        if (schemaVersion is < 1 or > 2) throw new NotSupportedException("Unknown replica schema.");
        if (schemaVersion == 1)
        {
            await u.Execute("ALTER TABLE sink_outbox ADD COLUMN created_utc INTEGER NOT NULL DEFAULT 0");
            await u.Execute("UPDATE sink_replica_state SET schema_version=2");
        }
        await u.CommitAsync(ct);
    }

    public async Task<SqliteUnitOfWork> BeginUnitOfWorkAsync(CancellationToken ct = default)
    {
        var connection = new SqliteConnection(_connectionString);
        try
        {
            await connection.OpenAsync(ct);
            return new SqliteUnitOfWork(this, connection);
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }
    }

    private static byte[] Id(AggregateKey key)
    {
        return key.Id.ToByteArray(true);
    }

    private static async Task<AggregateEnvelope?> Shadow(SqliteUnitOfWork u, AggregateKey key)
    {
        var body = await u.Scalar("SELECT body FROM sink_aggregate_shadows WHERE type=$0 AND id=$1", key.Type, Id(key));
        return body is byte[] bytes ? SinkJson.Deserialize<AggregateEnvelope>(bytes) : null;
    }

    private static async Task<List<LocalOperation>> Rows(SqliteUnitOfWork u)
    {
        using var command = u.Command("SELECT body,state,reason FROM sink_outbox ORDER BY ordinal");
        using var reader = await command.ExecuteReaderAsync();
        var result = new List<LocalOperation>();
        while (await reader.ReadAsync())
            result.Add(new LocalOperation(SinkJson.Deserialize<SinkOperation>((byte[])reader[0]),
                (OperationState)reader.GetInt32(1), reader.IsDBNull(2) ? null : reader.GetString(2)));
        return result;
    }

    public async Task<IReadOnlyList<LocalOperation>> GetOperationsAsync(CancellationToken ct = default)
    {
        await using var u = await BeginUnitOfWorkAsync(ct);
        return await Rows(u);
    }

    public async Task<AggregateEnvelope?> GetShadowAsync(AggregateKey key, CancellationToken ct = default)
    {
        await using var u = await BeginUnitOfWorkAsync(ct);
        return await Shadow(u, key);
    }

    public async Task<SinkConflict?> GetConflictAsync(Guid operationId, CancellationToken ct = default)
    {
        await using var u = await BeginUnitOfWorkAsync(ct);
        return await u.Scalar("SELECT body FROM sink_conflicts WHERE id=$0", operationId.ToString()) is byte[] bytes
            ? SinkJson.Deserialize<SinkConflict>(bytes)
            : null;
    }

    internal async Task EnqueueAsync(SqliteUnitOfWork u, SinkOperation operation, CancellationToken ct)
    {
        ProtocolValidation.Validate(operation);
        ct.ThrowIfCancellationRequested();
        foreach (var blob in operation.RequiredBlobs)
            if (_blobs is null || !await _blobs.ContainsAsync(blob, ct))
                throw new InvalidOperationException("Required local blob is unavailable.");
        var rows = await Rows(u);
        if (rows.Any(r => r.Operation.OperationId == operation.OperationId))
            throw new ArgumentException("Operation ID already exists.");
        foreach (var dependency in operation.Dependencies)
            if (!rows.Any(r => r.Operation.OperationId == dependency && r.State is not (OperationState.Conflict or OperationState.Rejected or OperationState.Blocked)))
                throw new ArgumentException("Unknown or failed local dependency.");
        var active = rows
            .Where(r => r.Operation.Aggregate == operation.Aggregate && r.State != OperationState.Reconciled).ToList();
        if (active.Any(r => r.State is OperationState.Conflict or OperationState.Rejected or OperationState.Blocked))
            throw new InvalidOperationException("Resolve the existing draft before editing this aggregate.");
        var shadow = await Shadow(u, operation.Aggregate);
        if (active.Count == 0)
        {
            if (operation.BaseVersion != shadow?.Version ||
                (operation.Kind == SinkOperationKind.Create && shadow is not null))
                throw new ArgumentException("Operation base does not match the local shadow.");
            await u.Execute("INSERT OR IGNORE INTO sink_pending_bases VALUES($0,$1,$2)", operation.Aggregate.Type,
                Id(operation.Aggregate),
                shadow is null ? null : SinkJson.Serialize(shadow));
        }
        else
        {
            var predecessor = active[^1].Operation;
            operation = operation with
            {
                Dependencies = operation.Dependencies.Append(predecessor.OperationId).Distinct().ToArray()
            };
        }

        await u.Execute("INSERT INTO sink_outbox(id,type,aggregate_id,body,state,created_utc) VALUES($0,$1,$2,$3,$4,unixepoch())",
            operation.OperationId.ToString(), operation.Aggregate.Type, Id(operation.Aggregate),
            SinkJson.Serialize(operation), (int)OperationState.Pending);
        DependencySorter.Sort((await Rows(u)).Select(r => r.Operation).ToArray());
    }

    private static async Task<SinkCursor> Cursor(SqliteUnitOfWork u)
    {
        using var cmd = u.Command("SELECT epoch,sequence FROM sink_replica_state WHERE id=1");
        using var reader = await cmd.ExecuteReaderAsync();
        if (!await reader.ReadAsync()) throw new InvalidOperationException("Initialise the replica first.");
        return new SinkCursor(Guid.Parse(reader.GetString(0)), reader.GetInt64(1));
    }

    private async Task Project(SqliteUnitOfWork u, AggregateEnvelope envelope, CancellationToken ct)
    {
        if (_projectors.TryGetValue(envelope.Aggregate.Type, out var projector))
            await projector.ApplyAsync(envelope, u.Connection, u.Transaction, ct);
    }

    private async Task Rebuild(SqliteUnitOfWork u, AggregateKey key, CancellationToken ct)
    {
        var shadow = await Shadow(u, key);
        var latest = (await Rows(u)).LastOrDefault(r =>
            r.Operation.Aggregate == key && r.State is OperationState.Pending or OperationState.InFlight
                or OperationState.AcceptedAwaitingEcho);
        var envelope = latest is null
            ? shadow
            : new AggregateEnvelope(key, shadow?.Version ?? 1, latest.Operation.PayloadSchemaVersion,
                latest.Operation.Kind == SinkOperationKind.Delete, latest.Operation.Payload,
                latest.Operation.RequiredBlobs);
        await Project(u, envelope ?? new AggregateEnvelope(key, 1, 1, true, ReadOnlyMemory<byte>.Empty, []), ct);
    }

    private async Task Reject(SqliteUnitOfWork u, LocalOperation failed, OperationState state, string reason,
        CancellationToken ct)
    {
        var rows = await Rows(u);
        var affected = new HashSet<Guid> { failed.Operation.OperationId };
        bool changed;
        do
        {
            changed = false;
            foreach (var row in rows)
                if (row.State != OperationState.Reconciled && row.Operation.Dependencies.Any(affected.Contains))
                    changed |= affected.Add(row.Operation.OperationId);
        } while (changed);

        foreach (var row in rows.Where(r => affected.Contains(r.Operation.OperationId)))
        {
            var originalBytes = await u.Scalar("SELECT body FROM sink_pending_bases WHERE type=$0 AND id=$1",
                row.Operation.Aggregate.Type, Id(row.Operation.Aggregate));
            var conflict = new SinkConflict(row.Operation,
                originalBytes is byte[] bytes ? SinkJson.Deserialize<AggregateEnvelope>(bytes) : null,
                await Shadow(u, row.Operation.Aggregate), reason);
            await u.Execute("INSERT OR REPLACE INTO sink_conflicts VALUES($0,$1)", row.Operation.OperationId.ToString(),
                SinkJson.Serialize(conflict));
            await u.Execute("UPDATE sink_outbox SET state=$0,reason=$1 WHERE id=$2",
                (int)(row.Operation.OperationId == failed.Operation.OperationId ? state : OperationState.Blocked),
                reason, row.Operation.OperationId.ToString());
        }

        foreach (var key in rows.Where(r => affected.Contains(r.Operation.OperationId))
                     .Select(r => r.Operation.Aggregate).Distinct()) await Rebuild(u, key, ct);
    }

    private async Task SaveShadow(SqliteUnitOfWork u, AggregateEnvelope state, CancellationToken ct)
    {
        foreach (var blob in state.Blobs)
            if (_blobs is null || !await _blobs.ContainsAsync(blob, ct))
                throw new InvalidDataException("Required incoming blob is unavailable.");
        await u.Execute("INSERT OR REPLACE INTO sink_aggregate_shadows VALUES($0,$1,$2)", state.Aggregate.Type,
            Id(state.Aggregate), SinkJson.Serialize(state));
        await u.Execute("DELETE FROM sink_blob_references WHERE type=$0 AND id=$1", state.Aggregate.Type,
            Id(state.Aggregate));
        foreach (var blob in state.Blobs)
            await u.Execute("INSERT INTO sink_blob_references VALUES($0,$1,$2)", state.Aggregate.Type,
                Id(state.Aggregate), blob.Hash);
    }

    public async Task ResolveAsync(Guid failedId, SinkOperation replacement, CancellationToken ct = default)
    {
        ProtocolValidation.Validate(replacement);
        await using var u = await BeginUnitOfWorkAsync(ct);
        var rows = await Rows(u);
        var failed = rows.Single(r => r.Operation.OperationId == failedId);
        if (failed.State is not (OperationState.Conflict or OperationState.Rejected or OperationState.Blocked) ||
            failed.Operation.Aggregate != replacement.Aggregate)
            throw new ArgumentException("Not a matching unresolved draft.");
        if (rows.Any(r =>
                r.Operation.Aggregate == replacement.Aggregate && r.Operation.OperationId != failedId &&
                r.State != OperationState.Reconciled))
            throw new InvalidOperationException("Resolve or discard dependent drafts first.");
        // Keep the rejected proposal in sink_conflicts as history, but retire its outbox entry.
        await u.Execute("DELETE FROM sink_outbox WHERE id=$0", failedId.ToString());
        await u.Execute("DELETE FROM sink_pending_bases WHERE type=$0 AND id=$1", replacement.Aggregate.Type,
            Id(replacement.Aggregate));
        await EnqueueAsync(u, replacement, ct);
        foreach (var row in rows.Where(r => r.Operation.Dependencies.Contains(failedId)))
        {
            var op = row.Operation with
            {
                Dependencies = row.Operation.Dependencies
                    .Select(id => id == failedId ? replacement.OperationId : id).ToArray()
            };
            await u.Execute("UPDATE sink_outbox SET body=$0 WHERE id=$1", SinkJson.Serialize(op),
                op.OperationId.ToString());
        }

        await Rebuild(u, replacement.Aggregate, ct);
        await u.CommitAsync(ct);
    }

    public async Task DiscardDraftAsync(Guid operationId, CancellationToken ct = default)
    {
        await using var u = await BeginUnitOfWorkAsync(ct);
        var rows = await Rows(u);
        var row = rows.Single(r => r.Operation.OperationId == operationId);
        if (row.State is not (OperationState.Conflict or OperationState.Rejected or OperationState.Blocked))
            throw new InvalidOperationException("Only unresolved drafts can be discarded.");
        if (rows.Any(r => r.Operation.Dependencies.Contains(operationId)))
            throw new InvalidOperationException("Discard dependent drafts first.");
        await u.Execute("DELETE FROM sink_outbox WHERE id=$0", operationId.ToString());
        if (!rows.Any(r =>
                r.Operation.OperationId != operationId && r.Operation.Aggregate == row.Operation.Aggregate &&
                r.State != OperationState.Reconciled))
            await u.Execute("DELETE FROM sink_pending_bases WHERE type=$0 AND id=$1", row.Operation.Aggregate.Type,
                Id(row.Operation.Aggregate));
        await Rebuild(u, row.Operation.Aggregate, ct);
        await u.CommitAsync(ct);
    }

    public async Task MigrateApplicationAsync(int version, Func<SqliteUnitOfWork, CancellationToken, Task> migrate,
        CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(version);
        await using var u = await BeginUnitOfWorkAsync(ct);
        await u.Execute("CREATE TABLE IF NOT EXISTS sink_application_migrations(version INTEGER PRIMARY KEY)");
        var current =
            Convert.ToInt32(await u.Scalar("SELECT COALESCE(MAX(version),0) FROM sink_application_migrations"));
        if (version <= current) return;
        if (version != current + 1) throw new ArgumentException("Application migrations must be consecutive.");
        await migrate(u, ct);
        await u.Execute("INSERT INTO sink_application_migrations VALUES($0)", version);
        await u.CommitAsync(ct);
    }

    public async Task<bool> ResolveWithAsync(Guid operationId, IAggregateMergeStrategy strategy,
        CancellationToken ct = default)
    {
        var conflict = await GetConflictAsync(operationId, ct) ?? throw new ArgumentException("Unknown conflict.");
        var remote = await GetShadowAsync(conflict.Proposal.Aggregate, ct);
        if (strategy.AggregateType != conflict.Proposal.Aggregate.Type)
            throw new ArgumentException("Merge strategy type mismatch.");
        var proposal = conflict.Proposal;
        var local = new AggregateEnvelope(proposal.Aggregate, proposal.BaseVersion ?? 1, proposal.PayloadSchemaVersion,
            proposal.Kind == SinkOperationKind.Delete, proposal.Payload, proposal.RequiredBlobs);
        var merged = await strategy.MergeAsync(conflict.Original, local, remote, ct);
        if (merged.Proposal is not { } resolved) return false;
        if (resolved.Aggregate != proposal.Aggregate) throw new ArgumentException("Merge changed aggregate identity.");
        var replacement = new SinkOperation(Guid.NewGuid(), proposal.Aggregate,
            resolved.IsDeleted ? SinkOperationKind.Delete :
            remote is null ? SinkOperationKind.Create : SinkOperationKind.Replace,
            remote?.Version, resolved.PayloadSchemaVersion, resolved.Payload, PayloadHasher.Hash(resolved.Payload.Span),
            [], resolved.Blobs);
        await ResolveAsync(operationId, replacement, ct);
        return true;
    }
    public async Task<ReplicaDiagnostics> GetDiagnosticsAsync(CancellationToken ct = default)
    {
        await using var u = await BeginUnitOfWorkAsync(ct);
        var pending = Convert.ToInt32(await u.Scalar("SELECT COUNT(*) FROM sink_outbox WHERE state<>$0", (int)OperationState.Reconciled));
        var oldest = await u.Scalar("SELECT MIN(created_utc) FROM sink_outbox WHERE state<>$0", (int)OperationState.Reconciled);
        var unresolved = Convert.ToInt32(await u.Scalar("SELECT COUNT(*) FROM sink_outbox WHERE state IN ($0,$1,$2)",
            (int)OperationState.Conflict, (int)OperationState.Rejected, (int)OperationState.Blocked));
        return new(pending, oldest is long seconds && seconds > 0 ? DateTimeOffset.FromUnixTimeSeconds(seconds) : null,
            unresolved, await Cursor(u));
    }

}