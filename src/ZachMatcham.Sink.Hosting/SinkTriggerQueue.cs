using System.Threading.Channels;

namespace ZachMatcham.Sink.Hosting;

public sealed class SinkTriggerQueue
{
    private readonly Channel<bool> _channel = Channel.CreateBounded<bool>(new BoundedChannelOptions(1)
    { FullMode = BoundedChannelFullMode.DropWrite, SingleReader = true });

    public void RequestSync()
    {
        _channel.Writer.TryWrite(true);
    }

    internal ValueTask<bool> WaitAsync(CancellationToken ct)
    {
        return _channel.Reader.ReadAsync(ct);
    }
}