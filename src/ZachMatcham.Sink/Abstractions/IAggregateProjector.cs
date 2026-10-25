using System.Data.Common;
using ZachMatcham.Sink.Contracts;

namespace ZachMatcham.Sink.Abstractions;

// Both arguments belong to the same caller-owned transaction; implementations must not commit it.
public interface IAggregateProjector
{
    string AggregateType { get; }

    ValueTask ApplyAsync(AggregateEnvelope state, DbConnection connection, DbTransaction transaction,
        CancellationToken ct = default);
}