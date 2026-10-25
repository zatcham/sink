using ZachMatcham.Sink.Contracts;

namespace ZachMatcham.Sink.Abstractions;

public interface IBootstrapSource
{
    // Implementations must authenticate and verify the snapshot before returning it.
    Task<ReplicaSnapshot> GetVerifiedSnapshotAsync(string scope, CancellationToken ct = default);
}

public interface IBlobTransfer
{
    async Task DownloadManyAsync(IReadOnlyList<BlobReference> blobs, CancellationToken ct = default)
    {
        foreach (var blob in blobs.Distinct()) await DownloadAsync(blob, ct);
    }

    Task UploadAsync(BlobReference blob, CancellationToken ct = default);
    Task DownloadAsync(BlobReference blob, CancellationToken ct = default);
}