using System.Data.Common;
using System.Text;
using Microsoft.Data.Sqlite;
using ZachMatcham.Sink.Abstractions;
using ZachMatcham.Sink.Algorithms;
using ZachMatcham.Sink.Contracts;

namespace ZachMatcham.Sink.Sqlite.Tests;

public sealed class ReplicaTests
{
    private readonly Guid epoch = Guid.NewGuid();
    private string path = null!;
    private SqliteReplica replica = null!;

    [SetUp]
    public async Task Setup()
    {
        path = Path.Combine(Path.GetTempPath(), Guid.NewGuid() + ".db");
        replica = new SqliteReplica("Data Source=" + path, "test", [new Projector()]);
        await replica.InitialiseAsync();
        await replica.InstallSnapshotAsync(new ReplicaSnapshot("test", new SinkCursor(epoch, 0), [], []));
    }

    [TearDown]
    public void Cleanup()
    {
        SqliteConnection.ClearAllPools();
        File.Delete(path);
    }

    private static SinkOperation Op(AggregateKey? key = null, long? version = null, string value = "ok")
    {
        var bytes = Encoding.UTF8.GetBytes(value);
        return new SinkOperation(Guid.NewGuid(), key ?? new AggregateKey("Item", Guid.CreateVersion7()),
            version is null ? SinkOperationKind.Create : SinkOperationKind.Replace, version, 1, bytes,
            PayloadHasher.Hash(bytes), [], []);
    }

    private async Task Edit(SinkOperation op, bool commit = true)
    {
        await using var u = await replica.BeginUnitOfWorkAsync();
        await new Projector().ApplyAsync(new AggregateEnvelope(op.Aggregate, 1, 1, false, op.Payload, []), u.Connection,
            u.Transaction);
        await u.EnqueueAsync(op);
        if (commit) await u.CommitAsync();
    }

    private async Task<string?> Projection(AggregateKey key)
    {
        await using var u = await replica.BeginUnitOfWorkAsync();
        using var cmd = u.Connection.CreateCommand();
        cmd.Transaction = u.Transaction;
        cmd.CommandText = "SELECT value FROM items WHERE id=$id";
        cmd.Parameters.AddWithValue("$id", key.Id.ToString());
        return await cmd.ExecuteScalarAsync() as string;
    }

    [Test]
    public async Task LocalEditAndOutboxRollbackTogether()
    {
        var op = Op();
        await Edit(op, false);
        Assert.That(await replica.GetOperationsAsync(), Is.Empty);
        await Edit(op);
        Assert.That(await Projection(op.Aggregate), Is.EqualTo("ok"));
        var reopened = new SqliteReplica("Data Source=" + path, "test");
        await reopened.InitialiseAsync();
        Assert.That(await reopened.GetOperationsAsync(), Has.Count.EqualTo(1));
    }

    [Test]
    public async Task FailedProjectionRollsBackShadowAndCursor()
    {
        var op = Op(value: "fail");
        var page = new PullResponse("test",
            [new SinkChange(1, op.OperationId, op.Aggregate, 1, 1, false, op.Payload, [])], new SinkCursor(epoch, 1),
            false);
        Assert.ThrowsAsync<InvalidOperationException>(() => replica.ApplyAndCheckpointAsync(page));
        Assert.That((await replica.GetCursorAsync()).Sequence, Is.Zero);
        Assert.That(await replica.GetShadowAsync(op.Aggregate), Is.Null);
    }

    [Test]
    public async Task RejectionPreservesDraftAndBlocksDependentsOnly()
    {
        var a = Op();
        var b = Op() with { Dependencies = [a.OperationId] };
        var c = Op();
        await Edit(a);
        await Edit(b);
        await Edit(c);
        Assert.That(await replica.GetPendingAsync(10), Has.Count.EqualTo(2));
        await replica.AcknowledgeAsync(new PushResponse("test",
            [new OperationResult(a.OperationId, OperationOutcome.Rejected, ErrorCode: "invalid")]));
        var rows = await replica.GetOperationsAsync();
        Assert.That(rows.Single(r => r.Operation.OperationId == b.OperationId).State,
            Is.EqualTo(OperationState.Blocked));
        Assert.That(await Projection(a.Aggregate), Is.Null);
        Assert.That(await Projection(b.Aggregate), Is.Null);
        Assert.That(await Projection(c.Aggregate), Is.EqualTo("ok"));
        Assert.That((await replica.GetConflictAsync(a.OperationId))!.Proposal.Payload.ToArray(),
            Is.EqualTo(a.Payload.ToArray()));
    }

    [Test]
    public async Task LostAcknowledgementRetriesIdenticallyAndEchoUnlocksNextEdit()
    {
        var a = Op();
        await Edit(a);
        var first = (await replica.GetPendingAsync(10)).Single();
        var b = Op(a.Aggregate, value: "later");
        await Edit(b);
        Assert.That((await replica.GetPendingAsync(10)).Single().OperationId, Is.EqualTo(first.OperationId));
        await replica.ApplyAndCheckpointAsync(new PullResponse("test",
            [new SinkChange(1, a.OperationId, a.Aggregate, 1, 1, false, a.Payload, [])], new SinkCursor(epoch, 1),
            false));
        var next = (await replica.GetPendingAsync(10)).Single();
        Assert.That(next.OperationId, Is.EqualTo(b.OperationId));
        Assert.That(next.BaseVersion, Is.EqualTo(1));
        Assert.That(next.Kind, Is.EqualTo(SinkOperationKind.Replace));
        Assert.That(await Projection(a.Aggregate), Is.EqualTo("later"));
    }

    [Test]
    public async Task IncomingChangePreservesOriginalAndDraft()
    {
        var initial = Op();
        await replica.ApplyAndCheckpointAsync(new PullResponse("test",
            [new SinkChange(1, initial.OperationId, initial.Aggregate, 1, 1, false, initial.Payload, [])],
            new SinkCursor(epoch, 1), false));
        var edit = Op(initial.Aggregate, 1, "local");
        await Edit(edit);
        await replica.ApplyAndCheckpointAsync(new PullResponse("test",
            [new SinkChange(2, Guid.NewGuid(), initial.Aggregate, 2, 1, false, "remote"u8.ToArray(), [])],
            new SinkCursor(epoch, 2), false));
        var conflict = await replica.GetConflictAsync(edit.OperationId);
        Assert.That(conflict!.Original!.Version, Is.EqualTo(1));
        Assert.That(conflict.Remote!.Version, Is.EqualTo(2));
        Assert.That(await Projection(initial.Aggregate), Is.EqualTo("remote"));
        await replica.ResolveAsync(edit.OperationId, Op(initial.Aggregate, 2, "merged"));
        Assert.That(await Projection(initial.Aggregate), Is.EqualTo("merged"));
    }

    [Test]
    public async Task StaleBootstrapPreservesUncertainOperationAndOriginalBase()
    {
        var op = Op();
        await Edit(op);
        await replica.GetPendingAsync(10);
        await replica.InstallSnapshotAsync(new ReplicaSnapshot("test", new SinkCursor(Guid.NewGuid(), 10), [], []));
        Assert.That((await replica.GetPendingAsync(10)).Single().OperationId, Is.EqualTo(op.OperationId));
        Assert.That(await Projection(op.Aggregate), Is.EqualTo("ok"));
    }

    [Test]
    public async Task FailedMigrationRollsBackAndRetryPreservesOutbox()
    {
        var op = Op();
        await Edit(op);
        Assert.ThrowsAsync<InvalidOperationException>(() => replica.MigrateApplicationAsync(1, async (u, ct) =>
        {
            using var cmd = u.Connection.CreateCommand();
            cmd.Transaction = u.Transaction;
            cmd.CommandText = "CREATE TABLE migration_probe(id INTEGER)";
            await cmd.ExecuteNonQueryAsync(ct);
            throw new InvalidOperationException("Injected migration failure.");
        }));
        var calls = 0;
        await replica.MigrateApplicationAsync(1, (u, ct) =>
        {
            calls++;
            return Task.CompletedTask;
        });
        await replica.MigrateApplicationAsync(1, (u, ct) =>
        {
            calls++;
            return Task.CompletedTask;
        });
        Assert.That(calls, Is.EqualTo(1));
        Assert.That(await replica.GetOperationsAsync(), Has.Count.EqualTo(1));
    }

    [Test]
    public async Task FailedBootstrapLeavesOriginalProjectionCursorAndOutbox()
    {
        var op = Op();
        await Edit(op);
        var snapshot = new ReplicaSnapshot("test", new SinkCursor(epoch, 10),
        [
            new AggregateEnvelope(new AggregateKey("Item", Guid.CreateVersion7()), 1, 1, false, "fail"u8.ToArray(), [])
        ], []);
        Assert.ThrowsAsync<InvalidOperationException>(() => replica.InstallSnapshotAsync(snapshot));
        Assert.That((await replica.GetCursorAsync()).Sequence, Is.Zero);
        Assert.That(await replica.GetOperationsAsync(), Has.Count.EqualTo(1));
        Assert.That(await Projection(op.Aggregate), Is.EqualTo("ok"));
    }

    [Test]
    public async Task CanonicalTransformationDoesNotSilentlyOverwriteDependentEdit()
    {
        var op = Op();
        await Edit(op);
        await replica.GetPendingAsync(10);
        var dependent = Op(op.Aggregate, value: "later");
        await Edit(dependent);
        await replica.ApplyAndCheckpointAsync(new PullResponse("test",
            [new SinkChange(1, op.OperationId, op.Aggregate, 1, 1, false, "normalised"u8.ToArray(), [])],
            new SinkCursor(epoch, 1), false));
        Assert.That(
            (await replica.GetOperationsAsync()).Single(r => r.Operation.OperationId == dependent.OperationId).State,
            Is.EqualTo(OperationState.Conflict));
        Assert.That(await Projection(op.Aggregate), Is.EqualTo("normalised"));
        Assert.That(await replica.GetConflictAsync(dependent.OperationId), Is.Not.Null);
    }


    [Test] public async Task InternalMigrationPreservesFrozenOperationAndDiagnostics()
    {
        var op = Op(); await Edit(op); var frozen = (await replica.GetPendingAsync(10)).Single();
        await using(var u = await replica.BeginUnitOfWorkAsync())
        {
            using var command = u.Connection.CreateCommand(); command.Transaction = u.Transaction;
            command.CommandText = "ALTER TABLE sink_outbox DROP COLUMN created_utc; UPDATE sink_replica_state SET schema_version=1";
            await command.ExecuteNonQueryAsync(); await u.CommitAsync();
        }
        await replica.InitialiseAsync();
        var after = (await replica.GetPendingAsync(10)).Single();
        Assert.That(ZachMatcham.Sink.Protocol.SinkJson.Serialize(after), Is.EqualTo(ZachMatcham.Sink.Protocol.SinkJson.Serialize(frozen)));
        var diagnostics = await replica.GetDiagnosticsAsync(); Assert.That(diagnostics.PendingCount, Is.EqualTo(1));
        Assert.That(diagnostics.OldestPendingAt, Is.Null);
    }

    private sealed class Projector : IAggregateProjector
    {
        public string AggregateType => "Item";

        public async ValueTask ApplyAsync(AggregateEnvelope state, DbConnection connection, DbTransaction transaction,
            CancellationToken ct = default)
        {
            using var cmd = connection.CreateCommand();
            cmd.Transaction = transaction;
            cmd.CommandText = "CREATE TABLE IF NOT EXISTS items(id TEXT PRIMARY KEY,value TEXT NOT NULL)";
            await cmd.ExecuteNonQueryAsync(ct);
            cmd.CommandText = state.IsDeleted
                ? "DELETE FROM items WHERE id=@id"
                : "INSERT OR REPLACE INTO items VALUES(@id,@value)";
            var id = cmd.CreateParameter();
            id.ParameterName = "@id";
            id.Value = state.Aggregate.Id.ToString();
            cmd.Parameters.Add(id);
            var value = cmd.CreateParameter();
            value.ParameterName = "@value";
            value.Value = Encoding.UTF8.GetString(state.Payload.Span);
            cmd.Parameters.Add(value);
            await cmd.ExecuteNonQueryAsync(ct);
            if ((string)value.Value == "fail") throw new InvalidOperationException("Injected projector failure.");
        }
    }
}