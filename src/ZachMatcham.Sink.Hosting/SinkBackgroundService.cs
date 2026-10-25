using Microsoft.Extensions.Hosting;
using ZachMatcham.Sink.Engine;

namespace ZachMatcham.Sink.Hosting;

public sealed class SinkBackgroundService(SinkEngine engine, SinkTriggerQueue triggers, TimeSpan? interval = null)
    : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(interval ?? TimeSpan.FromMinutes(15));

        async Task Periodic()
        {
            while (timer != null && await timer.WaitForNextTickAsync(stoppingToken)) triggers.RequestSync();
        }

        var periodic = Periodic();
        triggers.RequestSync();
        var failures = 0;
        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                await triggers.WaitAsync(stoppingToken);
                await Task.Delay(TimeSpan.FromMilliseconds(100), stoppingToken);
                try
                {
                    await engine.SyncAsync(stoppingToken);
                    failures = 0;
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    break;
                }
                catch
                {
                    failures = Math.Min(failures + 1, 8);
                    await Task.Delay(
                        TimeSpan.FromSeconds(Math.Min(300, Math.Pow(2, failures)) * (0.5 + Random.Shared.NextDouble())),
                        stoppingToken);
                    triggers.RequestSync();
                }
            }
        }
        finally
        {
            timer.Dispose();
            try
            {
                await periodic;
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
            }
        }
    }
}