namespace ZachMatcham.Sink.Contracts;

public sealed record SinkConflict(
    SinkOperation Proposal,
    AggregateEnvelope? Original,
    AggregateEnvelope? Remote,
    string Reason);