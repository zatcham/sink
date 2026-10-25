using ZachMatcham.Sink.Sqlite;

namespace ZachMatcham.Sink.Numbering.Sqlite;

public sealed class NumberReplenisher(
    SqliteReplica replica,
    SqliteNumberAllocator allocator,
    INumberBlockIssuer issuer,
    Guid deviceId,
    NumberingOptions options)
{
    public async Task ReplenishAsync(string series, CancellationToken ct = default)
    {
        if (options.PreferredBlockSize <= 0 || options.ReplenishBelow < 0)
            throw new ArgumentException("Invalid replenishment options.");
        Guid request;
        await using (var u = await replica.BeginUnitOfWorkAsync(ct))
        {
            using var cmd = u.Connection.CreateCommand();
            cmd.Transaction = u.Transaction;
            cmd.CommandText =
                "CREATE TABLE IF NOT EXISTS sink_number_requests(series TEXT PRIMARY KEY,id TEXT NOT NULL,count INTEGER NOT NULL)";
            await cmd.ExecuteNonQueryAsync(ct);
            cmd.CommandText = "SELECT id,count FROM sink_number_requests WHERE series=$series";
            cmd.Parameters.AddWithValue("$series", series);
            using (var reader = await cmd.ExecuteReaderAsync(ct))
            {
                if (await reader.ReadAsync(ct))
                {
                    if (reader.GetInt32(1) != options.PreferredBlockSize)
                        throw new InvalidOperationException("Finish the pending grant before changing its size.");
                    request = Guid.Parse(reader.GetString(0));
                }
                else
                {
                    request = Guid.Empty;
                }
            }

            if (request == Guid.Empty)
            {
                if (await allocator.RemainingAsync(u, series, ct) >= options.ReplenishBelow) return;
                request = Guid.NewGuid();
                cmd.CommandText = "INSERT INTO sink_number_requests VALUES($series,$id,$count)";
                cmd.Parameters.AddWithValue("$id", request.ToString());
                cmd.Parameters.AddWithValue("$count", options.PreferredBlockSize);
                await cmd.ExecuteNonQueryAsync(ct);
            }

            await u.CommitAsync(ct);
        }

        var block = await issuer.IssueAsync(replica.Scope, series, deviceId, request, options.PreferredBlockSize, ct);
        await using (var u = await replica.BeginUnitOfWorkAsync(ct))
        {
            await allocator.ImportAsync(u, block, ct);
            using var cmd = u.Connection.CreateCommand();
            cmd.Transaction = u.Transaction;
            cmd.CommandText = "DELETE FROM sink_number_requests WHERE series=$series AND id=$id";
            cmd.Parameters.AddWithValue("$series", series);
            cmd.Parameters.AddWithValue("$id", request.ToString());
            await cmd.ExecuteNonQueryAsync(ct);
            await u.CommitAsync(ct);
        }
    }
}