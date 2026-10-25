namespace ZachMatcham.Sink.Contracts;

public sealed record SignedSnapshot(string KeyId, byte[] Content, byte[] Signature);

public sealed record SnapshotDocument(string Scope, DateTimeOffset ExpiresAt, ReplicaSnapshot Snapshot);

public interface ISnapshotSigner
{
    SignedSnapshot Sign(ReplicaSnapshot snapshot);
}