using Microsoft.Data.Sqlite;
using ZachMatcham.Sink.Abstractions;
using ZachMatcham.Sink.Contracts;
using ZachMatcham.Sink.Engine;
using ZachMatcham.Sink.Hosting;
using ZachMatcham.Sink.Sqlite;

namespace ZachMatcham.Sink.IntegrationTests;

public sealed class HostingTests
{
    [Test]
    public async Task TriggersCoalesceAndTwoEnginesShareTheReplicaLease()
    {
        var directory = Path.Combine(Path.GetTempPath(), Guid.NewGuid().ToString());
        Directory.CreateDirectory(directory);
        try
        {
            var replica = new SqliteReplica("Data Source=" + Path.Combine(directory, "local.db"), "scope");
            await replica.InitialiseAsync();
            var transport = new Transport(await replica.GetCursorAsync());
            var first = new SinkEngine(replica, transport, []);
            var second = new SinkEngine(replica, transport, []);
            await Task.WhenAll(first.SyncAsync(), second.SyncAsync());
            Assert.That(transport.Maximum, Is.EqualTo(1));
            var triggers = new SinkTriggerQueue();
            for (var i = 0; i < 1000; i++) triggers.RequestSync();
            using var service = new SinkBackgroundService(first, triggers, TimeSpan.FromHours(1));
            var completed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            first.StatusChanged += s =>
            {
                if (s.Phase == "Ready") completed.TrySetResult();
            };
            var before = transport.Passes;
            await service.StartAsync(CancellationToken.None);
            await completed.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await service.StopAsync(CancellationToken.None);
            Assert.That(transport.Passes - before, Is.EqualTo(1));
        }
        finally
        {
            SqliteConnection.ClearAllPools();
            Directory.Delete(directory, true);
        }
    }

    private sealed class Transport(SinkCursor cursor) : ISinkTransport
    {
        private int active;
        public int Maximum { get; private set; }
        public int Passes { get; private set; }

        public async Task<HandshakeResponse> HandshakeAsync(HandshakeRequest request, CancellationToken ct = default)
        {
            var count = Interlocked.Increment(ref active);
            Maximum = Math.Max(Maximum, count);
            Passes++;
            try
            {
                await Task.Delay(30, ct);
                return new HandshakeResponse(request.Scope, 1, cursor, 1, false, [], []);
            }
            finally
            {
                Interlocked.Decrement(ref active);
            }
        }

        public Task<PullResponse> PullAsync(PullRequest request, CancellationToken ct = default)
        {
            return Task.FromResult(new PullResponse(request.Scope, [], request.Cursor, false));
        }

        public Task<PushResponse> PushAsync(PushRequest request, CancellationToken ct = default)
        {
            throw new InvalidOperationException();
        }
    }
}