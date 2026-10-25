namespace ZachMatcham.Sink.Contracts;

public readonly record struct SinkCursor(Guid Epoch, long Sequence);