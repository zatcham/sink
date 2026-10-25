using System.Text.Json;
using ZachMatcham.Sink.Abstractions;
using ZachMatcham.Sink.Contracts;
using ZachMatcham.Sink.Files;

namespace ZachMatcham.Sink.Http;

public sealed class HttpBootstrapSource(HttpClient client, SnapshotVerifier verifier) : IBootstrapSource
{
    public async Task<ReplicaSnapshot> GetVerifiedSnapshotAsync(string scope, CancellationToken ct = default)
    {
        using var response = await client.GetAsync($"sink/v1/scopes/{Uri.EscapeDataString(scope)}/bootstrap",
            HttpCompletionOption.ResponseHeadersRead, ct);
        response.EnsureSuccessStatusCode();
        var bytes = await HttpBody.ReadAsync(await response.Content.ReadAsStreamAsync(ct), 96 * 1024 * 1024, ct);
        return verifier.Verify(JsonSerializer.Deserialize<SignedSnapshot>(bytes) ?? throw new InvalidDataException(),
            scope);
    }
}