using System.Text.Json;
using Npgsql;

namespace ZachMatcham.Sink.Numbering.Postgres;

public sealed class PostgresNumberBlockIssuer(NpgsqlDataSource dataSource) : INumberBlockIssuer
{
    public async Task<NumberBlock> IssueAsync(string scope, string series, Guid deviceId, Guid requestId, int count,
        CancellationToken ct = default)
    {
        if (string.IsNullOrWhiteSpace(scope) || string.IsNullOrWhiteSpace(series) || deviceId == Guid.Empty ||
            requestId == Guid.Empty || count <= 0) throw new ArgumentException("Invalid allocation request.");
        await using var c = await dataSource.OpenConnectionAsync(ct);
        await using var t = await c.BeginTransactionAsync(ct);
        long first, maximum;
        await using (var cmd = Command(c, t,
                         "SELECT next,maximum FROM sink_number_series WHERE scope=$1 AND series=$2 FOR UPDATE", scope,
                         series))
        await using (var reader = await cmd.ExecuteReaderAsync(ct))
        {
            if (!await reader.ReadAsync(ct)) throw new ArgumentException("Unknown series.");
            first = reader.GetInt64(0);
            maximum = reader.GetInt64(1);
        }

        await using (var cmd = Command(c, t, "SELECT body FROM sink_number_grants WHERE scope=$1 AND request=$2", scope,
                         requestId))
        {
            if (await cmd.ExecuteScalarAsync(ct) is byte[] bytes)
            {
                var old = JsonSerializer.Deserialize<NumberBlock>(bytes)!;
                if (old.DeviceId != deviceId || old.SeriesId != series || old.Last - old.First + 1 != count)
                    throw new ArgumentException("Allocation request ID reused.");
                return old;
            }
        }

        if (count - 1 > maximum - first) throw new InvalidOperationException("Number series exhausted.");
        var block = new NumberBlock(Guid.NewGuid(), scope, series, deviceId, first, checked(first + count - 1),
            requestId);
        await using (var cmd = Command(c, t, "UPDATE sink_number_series SET next=$1 WHERE scope=$2 AND series=$3",
                         block.Last + 1, scope, series))
        {
            await cmd.ExecuteNonQueryAsync(ct);
        }

        await using (var cmd = Command(c, t, "INSERT INTO sink_number_grants VALUES($1,$2,$3)", scope, requestId,
                         JsonSerializer.SerializeToUtf8Bytes(block)))
        {
            await cmd.ExecuteNonQueryAsync(ct);
        }

        await t.CommitAsync(ct);
        return block;
    }

    private static NpgsqlCommand Command(NpgsqlConnection c, NpgsqlTransaction t, string sql, params object[] values)
    {
        var cmd = new NpgsqlCommand(sql, c, t);
        foreach (var value in values) cmd.Parameters.Add(new NpgsqlParameter { Value = value });
        return cmd;
    }

    public async Task InitialiseAsync(NumberSeries series, CancellationToken ct = default)
    {
        if (string.IsNullOrWhiteSpace(series.Scope) || string.IsNullOrWhiteSpace(series.SeriesId) ||
            series.Minimum < 0 || series.Maximum < series.Minimum || series.Maximum == long.MaxValue ||
            series.DefaultBlockSize <= 0)
            throw new ArgumentException("Invalid series.");
        await using var c = await dataSource.OpenConnectionAsync(ct);
        await using var t = await c.BeginTransactionAsync(ct);
        await using (var cmd = Command(c, t, """
                                             CREATE TABLE IF NOT EXISTS sink_number_series(scope text NOT NULL,series text NOT NULL,next bigint NOT NULL,maximum bigint NOT NULL,PRIMARY KEY(scope,series));
                                             CREATE TABLE IF NOT EXISTS sink_number_grants(scope text NOT NULL,request uuid NOT NULL,body bytea NOT NULL,PRIMARY KEY(scope,request));
                                             """))
        {
            await cmd.ExecuteNonQueryAsync(ct);
        }

        await using (var cmd = Command(c, t,
                         "INSERT INTO sink_number_series VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING", series.Scope,
                         series.SeriesId, series.Minimum, series.Maximum))
        {
            await cmd.ExecuteNonQueryAsync(ct);
        }

        await t.CommitAsync(ct);
    }
}