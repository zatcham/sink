using System.Security.Cryptography;
using ZachMatcham.Sink.Abstractions;
using ZachMatcham.Sink.Algorithms;
using ZachMatcham.Sink.Contracts;
using ZachMatcham.Sink.Protocol;
namespace ZachMatcham.Sink.Files;

// shortcut: authenticated encryption buffers one bounded blob; use chunked authenticated storage for larger encrypted files.
public sealed class EncryptedBlobStore : IBlobStore, IDisposable
{
    private readonly string root; private readonly byte[] key; private readonly int maxBytes; private bool disposed;
    public EncryptedBlobStore(string root, ReadOnlySpan<byte> key, int maxBytes = 32 * 1024 * 1024)
    {
        if (key.Length != 32) throw new ArgumentException("A 256-bit key is required.");
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxBytes);
        this.root = Path.GetFullPath(root); this.key = key.ToArray(); this.maxBytes = maxBytes; Directory.CreateDirectory(this.root);
    }
    private string PathFor(BlobReference blob)
    { ObjectDisposedException.ThrowIf(disposed, this); ProtocolValidation.Validate(blob); if (blob.Length > maxBytes) throw new ArgumentException("Encrypted blob exceeds the configured memory bound."); return Path.Combine(root, blob.Hash); }
    public async ValueTask PutAsync(BlobReference blob, Stream content, CancellationToken ct = default)
    {
        var path = PathFor(blob); var plaintext = new byte[(int)blob.Length]; var encoded = new byte[checked(plaintext.Length + 28)];
        var temporary = Path.Combine(root, ".partial-" + Guid.NewGuid().ToString("N"));
        try
        {
            await content.ReadExactlyAsync(plaintext, ct);
            if (await content.ReadAsync(new byte[1], ct) != 0 || PayloadHasher.Hash(plaintext) != blob.Hash) throw new InvalidDataException("Blob integrity failure.");
            RandomNumberGenerator.Fill(encoded.AsSpan(0, 12));
            using (var aes = new AesGcm(key, 16)) aes.Encrypt(encoded.AsSpan(0, 12), plaintext, encoded.AsSpan(28), encoded.AsSpan(12, 16), Convert.FromHexString(blob.Hash));
            await using (var file = new FileStream(temporary, FileMode.CreateNew, FileAccess.Write, FileShare.None, 65536, FileOptions.WriteThrough))
            { await file.WriteAsync(encoded, ct); file.Flush(true); }
            File.Move(temporary, path, true);
        }
        finally { CryptographicOperations.ZeroMemory(plaintext); if (File.Exists(temporary)) File.Delete(temporary); }
    }
    public async ValueTask<Stream> OpenReadAsync(BlobReference blob, CancellationToken ct = default)
    {
        var path = PathFor(blob); if (new FileInfo(path).Length != blob.Length + 28) throw new InvalidDataException("Encrypted blob length mismatch.");
        var encoded = await File.ReadAllBytesAsync(path, ct); var plaintext = new byte[(int)blob.Length];
        try
        {
            using (var aes = new AesGcm(key, 16)) aes.Decrypt(encoded.AsSpan(0, 12), encoded.AsSpan(28), encoded.AsSpan(12, 16), plaintext, Convert.FromHexString(blob.Hash));
            if (PayloadHasher.Hash(plaintext) != blob.Hash) throw new InvalidDataException("Blob integrity failure.");
            return new SensitiveStream(plaintext);
        }
        catch { CryptographicOperations.ZeroMemory(plaintext); throw; }
    }
    public async ValueTask<bool> ContainsAsync(BlobReference blob, CancellationToken ct = default)
    {
        if (!File.Exists(PathFor(blob))) return false;
        try { await using var stream = await OpenReadAsync(blob, ct); return true; }
        catch (Exception ex) when (ex is InvalidDataException or CryptographicException) { return false; }
    }
    public void Dispose() { disposed = true; CryptographicOperations.ZeroMemory(key); }
    private sealed class SensitiveStream(byte[] data) : MemoryStream(data, 0, data.Length, false, true)
    { protected override void Dispose(bool disposing) { if (TryGetBuffer(out var bytes)) CryptographicOperations.ZeroMemory(bytes.AsSpan()); base.Dispose(disposing); } }
}
