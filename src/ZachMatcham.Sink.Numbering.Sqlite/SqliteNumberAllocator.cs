using Microsoft.Data.Sqlite;
using ZachMatcham.Sink.Sqlite;

namespace ZachMatcham.Sink.Numbering.Sqlite;

public sealed class SqliteNumberAllocator(Guid deviceId, string scope)
{
    private static SqliteCommand Command(SqliteUnitOfWork u, string sql, params object[] values)
    {
        var cmd = u.Connection.CreateCommand();
        cmd.Transaction = u.Transaction;
        cmd.CommandText = sql;
        for (var i = 0; i < values.Length; i++) cmd.Parameters.AddWithValue("$" + i, values[i]);
        return cmd;
    }

    public async Task InitialiseAsync(SqliteUnitOfWork u, CancellationToken ct = default)
    {
        if (deviceId == Guid.Empty || string.IsNullOrWhiteSpace(scope))
            throw new ArgumentException("Device and scope are required.");
        using (var cmd = Command(u, """
                                    CREATE TABLE IF NOT EXISTS sink_number_device(scope TEXT PRIMARY KEY,device TEXT NOT NULL);
                                    CREATE TABLE IF NOT EXISTS sink_number_blocks(id TEXT PRIMARY KEY,scope TEXT NOT NULL,series TEXT NOT NULL,device TEXT NOT NULL,first INTEGER NOT NULL,last INTEGER NOT NULL,next INTEGER NOT NULL);
                                    CREATE TABLE IF NOT EXISTS sink_number_allocations(id TEXT PRIMARY KEY,scope TEXT NOT NULL,series TEXT NOT NULL,number INTEGER NOT NULL,grant_id TEXT NOT NULL,UNIQUE(scope,series,number));
                                    """))
        {
            await cmd.ExecuteNonQueryAsync(ct);
        }

        using (var cmd = Command(u, "INSERT OR IGNORE INTO sink_number_device VALUES($0,$1)", scope,
                   deviceId.ToString()))
        {
            await cmd.ExecuteNonQueryAsync(ct);
        }

        using (var cmd = Command(u, "SELECT device FROM sink_number_device WHERE scope=$0", scope))
        {
            if ((string?)await cmd.ExecuteScalarAsync(ct) != deviceId.ToString())
                throw new UnauthorizedAccessException(
                    "Device state was copied or re-registered. Provision fresh grants.");
        }
    }

    public async Task ImportAsync(SqliteUnitOfWork u, NumberBlock block, CancellationToken ct = default)
    {
        await InitialiseAsync(u, ct);
        if (block.DeviceId != deviceId || block.Scope != scope || block.GrantId == Guid.Empty || block.First < 0 ||
            block.Last < block.First ||
            block.Last == long.MaxValue) throw new ArgumentException("Invalid grant ownership or range.");
        using (var cmd = Command(u,
                   "SELECT COUNT(*) FROM sink_number_blocks WHERE scope=$0 AND series=$1 AND first<=$2 AND last>=$3 AND id<>$4",
                   scope, block.SeriesId, block.Last, block.First, block.GrantId.ToString()))
        {
            if (Convert.ToInt64(await cmd.ExecuteScalarAsync(ct)) > 0)
                throw new ArgumentException("Overlapping grant.");
        }

        using (var cmd = Command(u, "SELECT first,last,device,series,scope FROM sink_number_blocks WHERE id=$0",
                   block.GrantId.ToString()))
        using (var reader = await cmd.ExecuteReaderAsync(ct))
        {
            if (await reader.ReadAsync(ct))
            {
                if (reader.GetInt64(0) != block.First || reader.GetInt64(1) != block.Last ||
                    reader.GetString(2) != deviceId.ToString() || reader.GetString(3) != block.SeriesId ||
                    reader.GetString(4) != scope) throw new ArgumentException("Grant ID reused.");
                return;
            }
        }

        using (var cmd = Command(u, "INSERT INTO sink_number_blocks VALUES($0,$1,$2,$3,$4,$5,$4)",
                   block.GrantId.ToString(), scope, block.SeriesId, deviceId.ToString(), block.First, block.Last))
        {
            await cmd.ExecuteNonQueryAsync(ct);
        }
    }

    public async Task<NumberAllocation> AllocateAsync(SqliteUnitOfWork u, string series, Guid allocationId,
        CancellationToken ct = default)
    {
        await InitialiseAsync(u, ct);
        if (allocationId == Guid.Empty) throw new ArgumentException("Allocation ID is required.");
        using (var cmd = Command(u, "SELECT scope,series,number,grant_id FROM sink_number_allocations WHERE id=$0",
                   allocationId.ToString()))
        using (var reader = await cmd.ExecuteReaderAsync(ct))
        {
            if (await reader.ReadAsync(ct))
            {
                if (reader.GetString(0) != scope || reader.GetString(1) != series)
                    throw new ArgumentException("Allocation ID reused.");
                return new NumberAllocation(allocationId, scope, series, reader.GetInt64(2),
                    Guid.Parse(reader.GetString(3)));
            }
        }

        string grant;
        long next;
        using (var cmd = Command(u,
                   "SELECT id,next FROM sink_number_blocks WHERE scope=$0 AND series=$1 AND device=$2 AND next<=last ORDER BY first LIMIT 1",
                   scope, series, deviceId.ToString()))
        using (var reader = await cmd.ExecuteReaderAsync(ct))
        {
            if (!await reader.ReadAsync(ct))
                throw new InvalidOperationException("No offline numbers remain. Save a provisional draft.");
            grant = reader.GetString(0);
            next = reader.GetInt64(1);
        }

        using (var cmd = Command(u, "UPDATE sink_number_blocks SET next=next+1 WHERE id=$0", grant))
        {
            await cmd.ExecuteNonQueryAsync(ct);
        }

        using (var cmd = Command(u, "INSERT INTO sink_number_allocations VALUES($0,$1,$2,$3,$4)",
                   allocationId.ToString(), scope, series, next, grant))
        {
            await cmd.ExecuteNonQueryAsync(ct);
        }

        return new NumberAllocation(allocationId, scope, series, next, Guid.Parse(grant));
    }

    public async Task<long> RemainingAsync(SqliteUnitOfWork u, string series, CancellationToken ct = default)
    {
        await InitialiseAsync(u, ct);
        using var cmd = Command(u,
            "SELECT COALESCE(SUM(last-next+1),0) FROM sink_number_blocks WHERE scope=$0 AND series=$1 AND device=$2 AND next<=last",
            scope, series, deviceId.ToString());
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct));
    }
}