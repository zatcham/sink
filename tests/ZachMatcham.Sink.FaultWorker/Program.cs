using ZachMatcham.Sink.Algorithms;
using ZachMatcham.Sink.Contracts;
using ZachMatcham.Sink.Sqlite;

var replica = new SqliteReplica("Data Source=" + args[0], "fault");
await replica.InitialiseAsync();
await using var u = await replica.BeginUnitOfWorkAsync();
using var command = u.Connection.CreateCommand();
command.Transaction = u.Transaction;
command.CommandText = "INSERT INTO business VALUES(1,'committed')";
await command.ExecuteNonQueryAsync();
var operation = new SinkOperation(Guid.NewGuid(), new AggregateKey("Item", Guid.CreateVersion7()),
    SinkOperationKind.Create, null, 1, "{}"u8.ToArray(), PayloadHasher.Hash("{}"u8), [], []);
await u.EnqueueAsync(operation);
if (args[1] == "after") await u.CommitAsync();
Console.WriteLine("checkpoint");
Console.Out.Flush();
await Task.Delay(Timeout.Infinite);