using System.Net;
using System.Net.Http.Headers;
using ZachMatcham.Sink.Abstractions;
using ZachMatcham.Sink.Algorithms;
using ZachMatcham.Sink.Contracts;
using ZachMatcham.Sink.Protocol;

namespace ZachMatcham.Sink.Http;

public sealed class HttpSinkTransport(HttpClient client) : ISinkTransport
{
    public Task<HandshakeResponse> HandshakeAsync(HandshakeRequest request, CancellationToken ct = default)
    {
        return Post<HandshakeRequest, HandshakeResponse>("handshake", request, ct);
    }

    public async Task<PushResponse> PushAsync(PushRequest request, CancellationToken ct = default)
    {
        ProtocolValidation.Validate(request);
        var results = new List<OperationResult>();
        var batch = new List<SinkOperation>();
        var emptySize = SinkJson.Serialize(new PushRequest(request.Scope, [])).Length;
        var size = emptySize;
        async Task SendBatch()
        {
            var part = new PushRequest(request.Scope, batch);
            var response = await Post<PushRequest, PushResponse>("push", part, ct);
            ProtocolValidation.ValidateResults(part, response);
            results.AddRange(response.Results);
            batch.Clear();
            size = emptySize;
        }
        // Leave room for a maximum-sized canonical aggregate in every conflict result.
        foreach (var operation in DependencySorter.Sort(request.Operations))
        {
            var bytes = SinkJson.Serialize(operation).Length;
            if (emptySize + bytes > 4 * 1024 * 1024)
                throw new ArgumentException("An operation exceeds the HTTP request limit.");
            if (batch.Count > 0 && (batch.Count == 32 || size + bytes + 1 > 4 * 1024 * 1024))
                await SendBatch();
            size += bytes + (batch.Count > 0 ? 1 : 0);
            batch.Add(operation);
        }
        if (batch.Count > 0) await SendBatch();
        return new PushResponse(request.Scope, results);
    }

    public Task<PullResponse> PullAsync(PullRequest request, CancellationToken ct = default)
    {
        return Post<PullRequest, PullResponse>("changes", request, ct);
    }

    private async Task<TResponse> Post<TRequest, TResponse>(string route, TRequest request, CancellationToken ct)
        where TRequest : notnull where TResponse : notnull
    {
        using var content = new ByteArrayContent(SinkJson.Serialize(request));
        content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        using var message = new HttpRequestMessage(HttpMethod.Post, "sink/v1/" + route) { Content = content };
        using var response = await client.SendAsync(message, HttpCompletionOption.ResponseHeadersRead, ct);
        if (response.StatusCode == HttpStatusCode.Conflict) throw new CursorExpiredException();
        response.EnsureSuccessStatusCode();
        return SinkJson.Deserialize<TResponse>(await HttpBody.ReadAsync(await response.Content.ReadAsStreamAsync(ct),
            64 * 1024 * 1024, ct));
    }
}

public static class HttpBody
{
    public static async Task<byte[]> ReadAsync(Stream stream, int limit, CancellationToken ct)
    {
        using var output = new MemoryStream();
        var buffer = new byte[65536];
        int count;
        while ((count = await stream.ReadAsync(buffer, ct)) > 0)
        {
            if (output.Length + count > limit) throw new InvalidDataException("Response exceeds limit.");
            await output.WriteAsync(buffer.AsMemory(0, count), ct);
        }

        return output.ToArray();
    }
}