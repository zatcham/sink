using ZachMatcham.Sink.Contracts;

namespace ZachMatcham.Sink.Abstractions;

public interface IAggregateMergeStrategy
{
    string AggregateType { get; }

    ValueTask<MergeResult> MergeAsync(AggregateEnvelope? original, AggregateEnvelope local, AggregateEnvelope? remote,
        CancellationToken ct = default);
}

public sealed class PreserveLocalMergeStrategy(string aggregateType) : IAggregateMergeStrategy
{
    public string AggregateType { get; } = aggregateType;

    public ValueTask<MergeResult> MergeAsync(AggregateEnvelope? original, AggregateEnvelope local,
        AggregateEnvelope? remote, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        return ValueTask.FromResult(new MergeResult(null,
            "Application resolution is required; preserve the local proposal."));
    }
}