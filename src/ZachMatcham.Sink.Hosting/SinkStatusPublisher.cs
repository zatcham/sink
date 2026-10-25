using ZachMatcham.Sink.Config;
using ZachMatcham.Sink.Engine;

namespace ZachMatcham.Sink.Hosting;

public sealed class SinkStatusPublisher : IDisposable
{
    private readonly SinkEngine _engine;

    public SinkStatusPublisher(SinkEngine engine)
    {
        _engine = engine;
        engine.StatusChanged += Update;
    }

    public SyncStatus Current { get; private set; } = new("Offline", DateTimeOffset.UtcNow);

    public void Dispose()
    {
        _engine.StatusChanged -= Update;
    }

    public event Action<SyncStatus>? Changed;

    private void Update(SyncStatus status)
    {
        Current = status;
        Changed?.Invoke(status);
    }
}