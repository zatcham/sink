using System.Security.Cryptography;
using System.Text.Json;
using ZachMatcham.Sink.Contracts;
using ZachMatcham.Sink.Protocol;

namespace ZachMatcham.Sink.Files;

public sealed class SnapshotSigner(string keyId, RSA key, TimeProvider? clock = null) : ISnapshotSigner
{
    public SignedArchiveManifest SignArchive(ArchiveManifest manifest)
    {
        manifest = manifest with { ExpiresAt = (clock ?? TimeProvider.System).GetUtcNow().AddDays(1) };
        ArchiveValidation.Validate(manifest);
        var content = JsonSerializer.SerializeToUtf8Bytes(manifest);
        if (content.Length > ArchiveValidation.MaxManifestBytes) throw new InvalidDataException("Archive manifest too large.");
        return new(keyId, content, key.SignData(content, HashAlgorithmName.SHA256, RSASignaturePadding.Pss));
    }

    public SignedSnapshot Sign(ReplicaSnapshot snapshot)
    {
        var content = JsonSerializer.SerializeToUtf8Bytes(new SnapshotDocument(snapshot.Scope,
            (clock ?? TimeProvider.System).GetUtcNow().AddMinutes(15), snapshot));
        return new SignedSnapshot(keyId, content,
            key.SignData(content, HashAlgorithmName.SHA256, RSASignaturePadding.Pss));
    }
}

public sealed class SnapshotVerifier(IReadOnlyDictionary<string, RSA> trustedKeys, TimeProvider? clock = null)
{
    public ArchiveManifest VerifyArchive(SignedArchiveManifest signed, string scope)
    {
        if (signed.Content is null || signed.Content.Length > ArchiveValidation.MaxManifestBytes
            || signed.Signature is null || signed.KeyId is null || !trustedKeys.TryGetValue(signed.KeyId, out var key)
            || !key.VerifyData(signed.Content, signed.Signature, HashAlgorithmName.SHA256, RSASignaturePadding.Pss))
            throw new InvalidDataException("Untrusted archive manifest.");
        var manifest = JsonSerializer.Deserialize<ArchiveManifest>(signed.Content) ?? throw new InvalidDataException();
        ArchiveValidation.Validate(manifest);
        if (manifest.Scope != scope || manifest.ExpiresAt <= (clock ?? TimeProvider.System).GetUtcNow())
            throw new InvalidDataException("Expired or wrong-scope archive manifest.");
        return manifest;
    }

    public ReplicaSnapshot Verify(SignedSnapshot signed, string scope, int maxBytes = 64 * 1024 * 1024)
    {
        if (signed.Content is null
            || signed.Content.Length > maxBytes
            || signed.Signature is null
            || signed.KeyId is null
            || !trustedKeys.TryGetValue(signed.KeyId, out var key)
            || !key.VerifyData(signed.Content, signed.Signature, HashAlgorithmName.SHA256, RSASignaturePadding.Pss))
            throw new InvalidDataException("Untrusted snapshot.");
        var document = JsonSerializer.Deserialize<SnapshotDocument>(signed.Content) ?? throw new InvalidDataException();
        if (document.Scope != scope || document.Snapshot is null || document.Snapshot.Scope != scope
            || document.ExpiresAt <= (clock ?? TimeProvider.System).GetUtcNow())
            throw new InvalidDataException("Expired or wrong-scope snapshot.");
        ProtocolValidation.Validate(document.Snapshot.Cursor);
        if (document.Snapshot.Aggregates is null || document.Snapshot.AcceptedOperationIds is null)
            throw new InvalidDataException();
        foreach (var aggregate in document.Snapshot.Aggregates) ProtocolValidation.Validate(aggregate);
        if (document.Snapshot.Aggregates.Select(a => a.Aggregate).Distinct().Count() !=
            document.Snapshot.Aggregates.Count)
            throw new InvalidDataException("Duplicate snapshot aggregate.");
        return document.Snapshot;
    }
}