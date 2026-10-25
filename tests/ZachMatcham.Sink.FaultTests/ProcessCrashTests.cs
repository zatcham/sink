using System.Diagnostics;
using Microsoft.Data.Sqlite;
using ZachMatcham.Sink.Sqlite;

namespace ZachMatcham.Sink.FaultTests;

public sealed class ProcessCrashTests
{
    [TestCase("before", 0)]
    [TestCase("after", 1)]
    public async Task KilledProcessNeverSeparatesBusinessWriteAndOutbox(string point, int expected)
    {
        var path = Path.Combine(Path.GetTempPath(), Guid.NewGuid() + ".db");
        try
        {
            var replica = new SqliteReplica("Data Source=" + path, "fault");
            await replica.InitialiseAsync();
            await using (var u = await replica.BeginUnitOfWorkAsync())
            {
                using var cmd = u.Connection.CreateCommand();
                cmd.Transaction = u.Transaction;
                cmd.CommandText = "CREATE TABLE business(id INTEGER PRIMARY KEY,value TEXT)";
                await cmd.ExecuteNonQueryAsync();
                await u.CommitAsync();
            }

            var root = new DirectoryInfo(TestContext.CurrentContext.TestDirectory);
            while (root is not null && !File.Exists(Path.Combine(root.FullName, "ZachMatcham.Sink.sln")))
                root = root.Parent;
            Assert.That(root, Is.Not.Null);
            var configuration = new DirectoryInfo(TestContext.CurrentContext.TestDirectory).Parent!.Name;
            var worker = Path.Combine(root!.FullName, "tests", "ZachMatcham.Sink.FaultWorker", "bin", configuration,
                "net10.0", "ZachMatcham.Sink.FaultWorker.dll");
            using var process = Process.Start(new ProcessStartInfo("dotnet")
            {
                ArgumentList = { worker, path, point },
                RedirectStandardOutput = true,
                RedirectStandardError = true
            })!;
            try
            {
                Assert.That(await process.StandardOutput.ReadLineAsync().WaitAsync(TimeSpan.FromSeconds(20)),
                    Is.EqualTo("checkpoint"));
            }
            finally
            {
                if (!process.HasExited) process.Kill(true);
                await process.WaitForExitAsync();
            }

            Assert.That(await replica.GetOperationsAsync(), Has.Count.EqualTo(expected));
            await using var check = await replica.BeginUnitOfWorkAsync();
            using var query = check.Connection.CreateCommand();
            query.Transaction = check.Transaction;
            query.CommandText = "SELECT COUNT(*) FROM business";
            Assert.That(Convert.ToInt32(await query.ExecuteScalarAsync()), Is.EqualTo(expected));
        }
        finally
        {
            SqliteConnection.ClearAllPools();
            File.Delete(path);
        }
    }
}