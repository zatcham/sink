using ZachMatcham.Sink.Contracts;

namespace ZachMatcham.Sink.Abstractions;

public interface ISinkTransport
{
    Task<HandshakeResponse> HandshakeAsync(HandshakeRequest request, CancellationToken ct = default);
    Task<PushResponse> PushAsync(PushRequest request, CancellationToken ct = default);
    Task<PullResponse> PullAsync(PullRequest request, CancellationToken ct = default);
}