using ZachMatcham.Sink.Contracts;

namespace ZachMatcham.Sink.Abstractions;

public interface IBlobStore
{
    ValueTask<bool> ContainsAsync(BlobReference blob, CancellationToken ct = default);

    ValueTask<Stream> OpenReadAsync(BlobReference blob, CancellationToken ct = default);

    // Verify length and SHA-256 before atomically publishing; caller owns the input stream.
    ValueTask PutAsync(BlobReference blob, Stream content, CancellationToken ct = default);
}