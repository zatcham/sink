namespace ZachMatcham.Sink.Contracts;

// A null proposal preserves the conflict for application resolution.
public sealed record MergeResult(AggregateEnvelope? Proposal, string? Reason = null);