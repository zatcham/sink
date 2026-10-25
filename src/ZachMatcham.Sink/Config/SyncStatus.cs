namespace ZachMatcham.Sink.Config;

public sealed record SyncStatus(string Phase, DateTimeOffset At, SyncResult? Result = null, string? Error = null);