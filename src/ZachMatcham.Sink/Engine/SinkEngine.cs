using System.Diagnostics;
using System.Diagnostics.Metrics;
using ZachMatcham.Sink.Abstractions;
using ZachMatcham.Sink.Config;
using ZachMatcham.Sink.Contracts;
using ZachMatcham.Sink.Protocol;

namespace ZachMatcham.Sink.Engine;

public sealed class SinkEngine(
    ILocalReplica local,
    ISinkTransport remote,
    IReadOnlyList<PayloadDescriptor> schemas,
    IBootstrapSource? bootstrap = null,
    IBlobTransfer? blobs = null)
{
    public static readonly ActivitySource Activities = new("ZachMatcham.Sink");
    private static readonly Meter Meter = new("ZachMatcham.Sink");
    private static readonly Counter<long> Operations = Meter.CreateCounter<long>("sink.operations.uploaded");
    private static readonly Histogram<double> Duration = Meter.CreateHistogram<double>("sink.sync.duration", "s");
    private static readonly Histogram<long> Pending = Meter.CreateHistogram<long>("sink.replica.pending");
    private static readonly Histogram<double> PendingAge = Meter.CreateHistogram<double>("sink.replica.oldest_pending_age", "s");
    private static readonly Histogram<long> Lag = Meter.CreateHistogram<long>("sink.replica.lag");
    private static readonly Counter<long> Outcomes = Meter.CreateCounter<long>("sink.operations.outcomes");
    private static readonly Counter<long> UploadedBytes = Meter.CreateCounter<long>("sink.blobs.uploaded", "By");
    private static readonly Counter<long> DownloadedBytes = Meter.CreateCounter<long>("sink.blobs.prepared", "By");
    private readonly SemaphoreSlim _gate = new(1, 1);
    public event Action<SyncStatus>? StatusChanged;

    public async Task<SyncResult> SyncAsync(CancellationToken ct = default)
    {
        await _gate.WaitAsync(ct);
        using var activity = Activities.StartActivity("sync");
        var started = Stopwatch.GetTimestamp();
        try
        {
            await using var lease = await local.AcquireSyncLeaseAsync(ct);
            Publish("Synchronising");
            async Task Download(IEnumerable<BlobReference> required)
            {
                var references = required.Distinct().ToArray();
                if (references.Length == 0) return;
                if (blobs is null) throw new InvalidOperationException("A blob transfer is required.");
                await blobs.DownloadManyAsync(references, ct);
                foreach (var blob in references) DownloadedBytes.Add(blob.Length);
            }
            var cursor = await local.GetCursorAsync(ct);
            var handshake =
                await remote.HandshakeAsync(new HandshakeRequest(local.Scope, 1, 1, "1.0.0", 1, schemas, cursor, []),
                    ct);
            ProtocolValidation.Validate(handshake);
            if (handshake.Scope != local.Scope) throw new UnauthorizedAccessException();
            var installed = false;
            if (handshake.RequiresBootstrap)
            {
                if (bootstrap is null) throw new CursorExpiredException();
                Publish("Bootstrapping");
                var snapshot = await bootstrap.GetVerifiedSnapshotAsync(local.Scope, ct);
                foreach (var aggregate in snapshot.Aggregates)
                    ValidateSchema(aggregate.Aggregate.Type, aggregate.PayloadSchemaVersion);
                await Download(snapshot.Aggregates.SelectMany(a => a.Blobs));

                await local.InstallSnapshotAsync(snapshot, ct);
                installed = true;
            }

            int uploaded = 0, downloaded = 0;

            // Pull first so rejected local proposals retain the newest canonical shadow.
            async Task Pull()
            {
                while (true)
                {
                    var request = new PullRequest(local.Scope, await local.GetCursorAsync(ct));
                    var page = await remote.PullAsync(request, ct);
                    ProtocolValidation.ValidatePage(request, page);
                    foreach (var change in page.Changes)
                        ValidateSchema(change.Aggregate.Type, change.PayloadSchemaVersion);
                    await Download(page.Changes.SelectMany(c => c.Blobs));

                    await local.ApplyAndCheckpointAsync(page, ct);
                    downloaded += page.Changes.Count;
                    if (!page.HasMore) break;
                }
            }

            await Pull();
            while (true)
            {
                var pending = await local.GetPendingAsync(250, ct);
                if (pending.Count == 0) break;
                foreach (var blob in pending.SelectMany(o => o.RequiredBlobs).Distinct())
                {
                    if (blobs is null) throw new InvalidOperationException("A blob transfer is required.");
                    await blobs.UploadAsync(blob, ct);
                    UploadedBytes.Add(blob.Length);
                }

                var request = new PushRequest(local.Scope, pending);
                var response = await remote.PushAsync(request, ct);
                ProtocolValidation.ValidateResults(request, response);
                await local.AcknowledgeAsync(response, ct);
                foreach (var outcome in response.Results)
                    Outcomes.Add(1, new KeyValuePair<string, object?>("outcome", outcome.Outcome.ToString()));
                uploaded += response.Results.Count(r => r.Outcome == OperationOutcome.Accepted);

                await Pull();
                if (response.Results.Any(r => r.Outcome == OperationOutcome.TransientFailure)) break;
            }

            var result = new SyncResult(uploaded, downloaded, await local.GetUnresolvedCountAsync(ct), installed);
            if (local is IReplicaDiagnostics diagnostics)
            {
                var state = await diagnostics.GetDiagnosticsAsync(ct);
                Pending.Record(state.PendingCount);
                if (state.OldestPendingAt is { } oldest) PendingAge.Record(Math.Max(0, (DateTimeOffset.UtcNow - oldest).TotalSeconds));
                Lag.Record(Math.Max(0, handshake.HighWatermark.Sequence - state.Cursor.Sequence));
            }
            Operations.Add(uploaded);
            Publish("Ready", result);
            return result;
        }
        catch (Exception ex)
        {
            Publish("Failed", error: ex.GetType().Name);
            throw;
        }
        finally
        {
            Duration.Record(Stopwatch.GetElapsedTime(started).TotalSeconds);
            _gate.Release();
        }
    }

    private void Publish(string phase, SyncResult? result = null, string? error = null)
    {
        // Observers must not turn a committed replication pass into a failed one.
        foreach (var handler in StatusChanged?.GetInvocationList() ?? [])
            try
            {
                ((Action<SyncStatus>)handler)(new SyncStatus(phase, DateTimeOffset.UtcNow, result, error));
            }
            catch
            {
            }
    }

    private void ValidateSchema(string type, int version)
    {
        if (!schemas.Any(s => s.AggregateType == type && version >= s.MinVersion && version <= s.MaxVersion))
            throw new NotSupportedException("Unsupported incoming payload schema.");
    }
}