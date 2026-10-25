namespace ZachMatcham.Sink.Abstractions;

public interface IReplicationScopeProvider
{
    ValueTask<string> GetScopeAsync(CancellationToken ct = default);
}