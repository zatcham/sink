using System.Data.Common;
using ZachMatcham.Sink.Contracts;

namespace ZachMatcham.Sink.Server;

// Runs after authorisation, dependency, blob and version checks, inside the server transaction.
public interface IServerOperationHandler
{
    string AggregateType { get; }

    ValueTask<AggregateEnvelope> ApplyAsync(string scope, SinkOperation operation, AggregateEnvelope? current,
        DbConnection connection, DbTransaction transaction, CancellationToken ct = default);
}