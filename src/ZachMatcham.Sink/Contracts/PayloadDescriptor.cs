namespace ZachMatcham.Sink.Contracts;

public sealed record PayloadDescriptor(string AggregateType, int MinVersion, int MaxVersion);