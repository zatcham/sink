using System.Net;
using System.Net.Http.Headers;
using ZachMatcham.Sink.Abstractions;
using ZachMatcham.Sink.Contracts;
using ZachMatcham.Sink.Protocol;

namespace ZachMatcham.Sink.Http;

public sealed class HttpBlobTransport(HttpClient client, string scope, IBlobStore local, string stagingDirectory)
    : IBlobTransfer
{
    private readonly SemaphoreSlim _gate = new(1, 1);

    public async Task UploadAsync(BlobReference blob, CancellationToken ct = default)
    {
        await using var stream = await local.OpenReadAsync(blob, ct);
        using var content = new StreamContent(stream);
        content.Headers.ContentLength = blob.Length;
        using var request = new HttpRequestMessage(HttpMethod.Put, Url(blob)) { Content = content };
        using var response = await client.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, ct);
        response.EnsureSuccessStatusCode();
    }

    public async Task DownloadAsync(BlobReference blob, CancellationToken ct = default)
    {
        ProtocolValidation.Validate(blob);
        await _gate.WaitAsync(ct);
        try
        {
            if (await local.ContainsAsync(blob, ct)) return;
            Directory.CreateDirectory(stagingDirectory);
            var path = Path.Combine(stagingDirectory, blob.Hash + ".partial");
            var offset = File.Exists(path) ? new FileInfo(path).Length : 0;
            if (offset >= blob.Length)
            {
                File.Delete(path);
                offset = 0;
            }

            using var request = new HttpRequestMessage(HttpMethod.Get, Url(blob));
            if (offset > 0)
            {
                request.Headers.Range = new RangeHeaderValue(offset, null);
                request.Headers.IfRange = new RangeConditionHeaderValue(new EntityTagHeaderValue("\"" + blob.Hash + "\""));
            }
            using var response = await client.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, ct);
            response.EnsureSuccessStatusCode();
            if (response.StatusCode == HttpStatusCode.PartialContent)
            {
                var range = response.Content.Headers.ContentRange;
                if (range?.From != offset || range.Length != blob.Length || range.To != blob.Length - 1)
                    throw new InvalidDataException("Invalid content range.");
            }
            else
            {
                offset = 0;
            }

            await using (var file = new FileStream(path, offset == 0 ? FileMode.Create : FileMode.Append,
                             FileAccess.Write, FileShare.None, 65536, true))
            await using (var input = await response.Content.ReadAsStreamAsync(ct))
            {
                var buffer = new byte[65536];
                int read;
                while ((read = await input.ReadAsync(buffer, ct)) > 0)
                {
                    offset += read;
                    if (offset > blob.Length) throw new InvalidDataException("Oversized blob.");
                    await file.WriteAsync(buffer.AsMemory(0, read), ct);
                }
            }

            await using (var file = File.OpenRead(path))
            {
                await local.PutAsync(blob, file, ct);
            }

            File.Delete(path);
        }
        finally
        {
            _gate.Release();
        }
    }

    private string Url(BlobReference blob)
    {
        return $"sink/v1/scopes/{Uri.EscapeDataString(scope)}/blobs/{blob.Hash}?length={blob.Length}";
    }
}