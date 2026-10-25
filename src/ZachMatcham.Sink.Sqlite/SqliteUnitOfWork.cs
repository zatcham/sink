using Microsoft.Data.Sqlite;
using ZachMatcham.Sink.Contracts;

namespace ZachMatcham.Sink.Sqlite;

public sealed class SqliteUnitOfWork : IAsyncDisposable
{
    private readonly SqliteReplica _replica;

    internal SqliteUnitOfWork(SqliteReplica replica, SqliteConnection connection)
    {
        _replica = replica;
        Connection = connection;
        Transaction = connection.BeginTransaction(false);
    }

    public SqliteConnection Connection { get; }
    public SqliteTransaction Transaction { get; }

    public async ValueTask DisposeAsync()
    {
        await Transaction.DisposeAsync();
        await Connection.DisposeAsync();
    }

    public Task EnqueueAsync(SinkOperation operation, CancellationToken ct = default)
    {
        return _replica.EnqueueAsync(this, operation, ct);
    }

    public Task CommitAsync(CancellationToken ct = default)
    {
        return Transaction.CommitAsync(ct);
    }

    internal SqliteCommand Command(string sql, params object?[] values)
    {
        var command = Connection.CreateCommand();
        command.Transaction = Transaction;
        command.CommandText = sql;
        for (var i = 0; i < values.Length; i++) command.Parameters.AddWithValue("$" + i, values[i] ?? DBNull.Value);
        return command;
    }

    internal async Task Execute(string sql, params object?[] values)
    {
        using var cmd = Command(sql, values);
        await cmd.ExecuteNonQueryAsync();
    }

    internal async Task<object?> Scalar(string sql, params object?[] values)
    {
        using var cmd = Command(sql, values);
        return await cmd.ExecuteScalarAsync();
    }
}