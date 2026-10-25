using ZachMatcham.Sink.Contracts;
using ZachMatcham.Sink.Protocol;

namespace ZachMatcham.Sink.Files;

public static class ArchiveValidation
{
    public const int MaxManifestBytes = 8 * 1024 * 1024;
    public const int MaxRecordBytes = 16 * 1024 * 1024;
    public const long MaxPartBytes = 256L * 1024 * 1024;
    public const long MaxBundleBytes = 16L * 1024 * 1024 * 1024;
    public const long MaxMetadataBytes = 256L * 1024 * 1024;

    public static void Validate(ArchiveManifest manifest)
    {
        if (manifest.Version != 1 || string.IsNullOrWhiteSpace(manifest.Scope) || manifest.Scope.Length > 1024
            || manifest.Parts is null || manifest.Parts.Count > 4096)
            throw new InvalidDataException("Invalid archive manifest.");
        if (manifest.Cursor is not null) ProtocolValidation.Validate(manifest.Cursor);
        var names = new HashSet<string>(StringComparer.Ordinal);
        var parts = new HashSet<string>(StringComparer.Ordinal);
        long total = 0, metadata = 0;
        foreach (var part in manifest.Parts)
        {
            if (part is null || part.Members is null || part.Members.Count is < 1 or > 1024)
                throw new InvalidDataException("Invalid archive part.");
            ProtocolValidation.Validate(part.Blob);
            if (!parts.Add(part.Blob.Hash) || part.Blob.Length > MaxPartBytes + 1024 * 1024)
                throw new InvalidDataException("Duplicate or oversized archive part.");
            long size = 0;
            foreach (var member in part.Members)
            {
                if (member is null) throw new InvalidDataException();
                ProtocolValidation.Validate(member.Content);
                var record = member.Name == "records/" + member.Content.Hash + ".json";
                if ((!record && member.Name != "blobs/" + member.Content.Hash) || !names.Add(member.Name)
                    || member.Content.Length > (record ? MaxRecordBytes : MaxPartBytes)
                    || (record && manifest.Cursor is null))
                    throw new InvalidDataException("Invalid or duplicate archive member.");
                size += member.Content.Length;
                if (record) metadata += member.Content.Length;
            }
            if (size > MaxPartBytes) throw new InvalidDataException("Expanded archive exceeds limit.");
            total += size;
        }
        if (total > MaxBundleBytes || metadata > MaxMetadataBytes)
            throw new InvalidDataException("Bundle exceeds preview limits.");
    }
}
