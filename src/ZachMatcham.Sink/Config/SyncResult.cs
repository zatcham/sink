namespace ZachMatcham.Sink.Config;

public sealed record SyncResult(int Uploaded, int Downloaded, int Conflicts, bool Bootstrapped);