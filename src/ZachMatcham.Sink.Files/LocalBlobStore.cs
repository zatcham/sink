using System.Security.Cryptography;
using ZachMatcham.Sink.Abstractions;
using ZachMatcham.Sink.Contracts;
using ZachMatcham.Sink.Protocol;

namespace ZachMatcham.Sink.Files;

public sealed class LocalBlobStore : IBlobStore
{
    private readonly string _root;

    public LocalBlobStore(string root)
    {
        _root = Path.GetFullPath(root);
        Directory.CreateDirectory(_root);
    }

    public async ValueTask<bool> ContainsAsync(BlobReference blob, CancellationToken ct = default)
    {
        var path = PathFor(blob);
        if (!File.Exists(path)) return false;
        await using var file = File.OpenRead(path);
        return file.Length == blob.Length &&
               Convert.ToHexStringLower(await SHA256.HashDataAsync(file, ct)) == blob.Hash;
    }

    public async ValueTask<Stream> OpenReadAsync(BlobReference blob, CancellationToken ct = default)
    {
        var file = File.OpenRead(PathFor(blob));
        try
        {
            if (file.Length != blob.Length ||
                Convert.ToHexStringLower(await SHA256.HashDataAsync(file, ct)) != blob.Hash)
                throw new InvalidDataException("Blob integrity failure.");
            file.Position = 0;
            return file;
        }
        catch
        {
            await file.DisposeAsync();
            throw;
        }
    }

    public async ValueTask PutAsync(BlobReference blob, Stream content, CancellationToken ct = default)
    {
        var path = PathFor(blob);
        var temporary = Path.Combine(_root, ".partial-" + Guid.NewGuid().ToString("N"));
        try
        {
            await using (var file = new FileStream(temporary, FileMode.CreateNew, FileAccess.Write, FileShare.None,
                             65536, FileOptions.Asynchronous | FileOptions.WriteThrough))
            using (var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256))
            {
                var buffer = new byte[65536];
                long length = 0;
                int read;
                while ((read = await content.ReadAsync(buffer, ct)) != 0)
                {
                    length = checked(length + read);
                    if (length > blob.Length) throw new InvalidDataException("Blob exceeds declared length.");
                    hash.AppendData(buffer, 0, read);
                    await file.WriteAsync(buffer.AsMemory(0, read), ct);
                }

                if (length != blob.Length || Convert.ToHexStringLower(hash.GetHashAndReset()) != blob.Hash)
                    throw new InvalidDataException("Blob integrity failure.");
                file.Flush(true);
            }

            File.Move(temporary, path, true);
        }
        finally
        {
            if (File.Exists(temporary)) File.Delete(temporary);
        }
    }

    private string PathFor(BlobReference blob)
    {
        ProtocolValidation.Validate(blob);
        return Path.Combine(_root, blob.Hash);
    }

    // The host must exclude concurrent publication/reference commits while collecting.
    public int CollectUnreferenced(IReadOnlySet<string> referencedHashes, DateTimeOffset olderThan)
    {
        var deleted = 0;
        foreach (var path in Directory.EnumerateFiles(_root))
        {
            var name = Path.GetFileName(path);
            if (name.Length != 64 || name.Any(c => !char.IsAsciiHexDigit(c)) ||
                referencedHashes.Contains(name)) continue;
            if (File.GetLastWriteTimeUtc(path) >= olderThan.UtcDateTime) continue;
            File.Delete(path);
            deleted++;
        }

        return deleted;
    }
}