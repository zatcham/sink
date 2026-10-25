namespace ZachMatcham.Sink.Numbering;

public sealed record NumberSeries(string Scope, string SeriesId, long Minimum, long Maximum, int DefaultBlockSize = 20);

public sealed record NumberBlock(
    Guid GrantId,
    string Scope,
    string SeriesId,
    Guid DeviceId,
    long First,
    long Last,
    Guid RequestId);

public sealed record NumberAllocation(Guid AllocationId, string Scope, string SeriesId, long Number, Guid GrantId);

public interface INumberBlockIssuer
{
    Task<NumberBlock> IssueAsync(string scope, string series, Guid deviceId, Guid requestId, int count,
        CancellationToken ct = default);
}

public sealed record NumberingOptions(int PreferredBlockSize = 20, int ReplenishBelow = 5);