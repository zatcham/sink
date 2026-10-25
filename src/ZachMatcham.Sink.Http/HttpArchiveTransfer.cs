using System.Net.Http.Headers;
using System.Text.Json;
using ZachMatcham.Sink.Abstractions;
using ZachMatcham.Sink.Algorithms;
using ZachMatcham.Sink.Contracts;
using ZachMatcham.Sink.Files;
using ZachMatcham.Sink.Protocol;

namespace ZachMatcham.Sink.Http;

// One instance per replica. Keep its staging directory across restarts to resume downloads.
public sealed class HttpArchiveTransfer : IBootstrapSource, IBlobTransfer
{
    private readonly HttpClient client;
    private readonly string scope, staging;
    private readonly IBlobStore local;
    private readonly SnapshotVerifier verifier;
    private readonly LocalBlobStore archives;
    private readonly HttpBlobTransport archiveTransfer, direct;
    private readonly SemaphoreSlim gate = new(1, 1);

    public HttpArchiveTransfer(HttpClient client, string scope, IBlobStore local, string stagingDirectory, SnapshotVerifier verifier)
    {
        this.client = client;
        this.scope = scope;
        this.local = local;
        this.verifier = verifier;
        staging = Path.Combine(stagingDirectory, PayloadHasher.Hash(System.Text.Encoding.UTF8.GetBytes(scope)));
        Directory.CreateDirectory(staging);
        archives = new LocalBlobStore(Path.Combine(staging, "archives"));
        archiveTransfer = new HttpBlobTransport(client, scope, archives, Path.Combine(staging, "parts"));
        direct = new HttpBlobTransport(client, scope, local, Path.Combine(staging, "blobs"));
    }

    public Task UploadAsync(BlobReference blob, CancellationToken ct = default) => direct.UploadAsync(blob, ct);
    public Task DownloadAsync(BlobReference blob, CancellationToken ct = default) => direct.DownloadAsync(blob, ct);

    public async Task<ReplicaSnapshot> GetVerifiedSnapshotAsync(string requestedScope, CancellationToken ct = default)
    {
        if (requestedScope != scope) throw new UnauthorizedAccessException();
        await gate.WaitAsync(ct);
        try
        {
            var signed = await Manifest("bootstrap", () => new HttpRequestMessage(HttpMethod.Get,
                $"sink/v1/scopes/{Uri.EscapeDataString(scope)}/bootstrap-archive"), ct);
            var manifest = verifier.VerifyArchive(signed, scope);
            if (manifest.Cursor is null) throw new InvalidDataException("A bootstrap cursor is required.");
            await DownloadParts(manifest, ct);
            var snapshot = await ArchiveBundleReader.ReadAsync(manifest, archives, local, ct);
            verifier.VerifyArchive(signed, scope);
            File.Delete(Path.Combine(staging, "bootstrap.json"));
            return snapshot ?? throw new InvalidDataException();
        }
        finally { gate.Release(); }
    }

    public async Task DownloadManyAsync(IReadOnlyList<BlobReference> blobs, CancellationToken ct = default)
    {
        await gate.WaitAsync(ct);
        try
        {
            var missing = new List<BlobReference>();
            foreach (var blob in blobs.Distinct().OrderBy(b => b.Hash, StringComparer.Ordinal))
            {
                ProtocolValidation.Validate(blob);
                if (!await local.ContainsAsync(blob, ct)) missing.Add(blob);
            }
            if (missing.Count == 1) { await direct.DownloadAsync(missing[0], ct); return; }
            foreach (var batch in Batches(missing))
            {
                var body = JsonSerializer.SerializeToUtf8Bytes(new BlobArchiveRequest(batch));
                var signed = await Manifest("blobs-" + PayloadHasher.Hash(body), () =>
                {
                    var content = new ByteArrayContent(body);
                    content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
                    return new HttpRequestMessage(HttpMethod.Post,
                        $"sink/v1/scopes/{Uri.EscapeDataString(scope)}/blob-archives") { Content = content };
                }, ct);
                var manifest = verifier.VerifyArchive(signed, scope);
                if (manifest.Cursor is not null || !batch.ToHashSet().SetEquals(
                        manifest.Parts.SelectMany(p => p.Members).Select(m => m.Content)))
                    throw new InvalidDataException("Attachment bundle does not match the request.");
                await DownloadParts(manifest, ct);
                await ArchiveBundleReader.ReadAsync(manifest, archives, local, ct);
                verifier.VerifyArchive(signed, scope);
            }
        }
        finally { gate.Release(); }
    }

    private static IEnumerable<BlobReference[]> Batches(IEnumerable<BlobReference> blobs)
    {
        var batch = new List<BlobReference>();
        long bytes = 0;
        foreach (var blob in blobs)
        {
            if (blob.Length > ArchiveValidation.MaxPartBytes)
                throw new InvalidDataException("Attachment exceeds the archive member limit.");
            if (batch.Count > 0 && (batch.Count == 1024 || bytes + blob.Length > ArchiveValidation.MaxBundleBytes))
            {
                yield return batch.ToArray();
                batch.Clear();
                bytes = 0;
            }
            batch.Add(blob);
            bytes += blob.Length;
        }
        if (batch.Count > 0) yield return batch.ToArray();
    }

    private async Task DownloadParts(ArchiveManifest manifest, CancellationToken ct)
    {
        foreach (var part in manifest.Parts)
            if (await ArchiveBundleReader.NeedsPartAsync(part, local, ct))
                await archiveTransfer.DownloadAsync(part.Blob, ct);
    }

    private async Task<SignedArchiveManifest> Manifest(string name, Func<HttpRequestMessage> request, CancellationToken ct)
    {
        var path = Path.Combine(staging, name + ".json");
        const int limit = 12 * 1024 * 1024;
        if (File.Exists(path))
        {
            try
            {
                if (new FileInfo(path).Length > limit) throw new InvalidDataException();
                var saved = JsonSerializer.Deserialize<SignedArchiveManifest>(await File.ReadAllBytesAsync(path, ct))
                            ?? throw new InvalidDataException();
                verifier.VerifyArchive(saved, scope);
                return saved;
            }
            catch (Exception ex) when (ex is InvalidDataException or JsonException or ArgumentException)
            {
                File.Delete(path);
            }
        }
        using var message = request();
        using var response = await client.SendAsync(message, HttpCompletionOption.ResponseHeadersRead, ct);
        response.EnsureSuccessStatusCode();
        var bytes = await HttpBody.ReadAsync(await response.Content.ReadAsStreamAsync(ct), limit, ct);
        var signed = JsonSerializer.Deserialize<SignedArchiveManifest>(bytes) ?? throw new InvalidDataException();
        verifier.VerifyArchive(signed, scope);
        var temporary = path + ".tmp-" + Guid.NewGuid().ToString("N");
        try
        {
            await File.WriteAllBytesAsync(temporary, bytes, ct);
            File.Move(temporary, path, true);
        }
        finally { if (File.Exists(temporary)) File.Delete(temporary); }
        return signed;
    }
}
