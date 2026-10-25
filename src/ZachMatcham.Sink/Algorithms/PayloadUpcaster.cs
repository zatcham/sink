using ZachMatcham.Sink.Abstractions;
using ZachMatcham.Sink.Contracts;

namespace ZachMatcham.Sink.Algorithms;

public sealed class PayloadUpcaster(IEnumerable<IAggregateUpcaster> upcasters)
{
    private readonly Dictionary<(string, int), IAggregateUpcaster> _steps =
        upcasters.ToDictionary(x => (x.AggregateType, x.FromVersion));

    public AggregateEnvelope Upcast(AggregateEnvelope envelope, int target)
    {
        if (target < envelope.PayloadSchemaVersion)
            throw new NotSupportedException("Payload downcasting is not supported.");
        while (envelope.PayloadSchemaVersion < target)
        {
            if (!_steps.TryGetValue((envelope.Aggregate.Type, envelope.PayloadSchemaVersion), out var step)
                || step.ToVersion <= step.FromVersion || step.ToVersion > target)
                throw new NotSupportedException("No compatible upcast chain.");
            envelope = envelope with
            {
                PayloadSchemaVersion = step.ToVersion,
                Payload = envelope.IsDeleted ? ReadOnlyMemory<byte>.Empty : step.Upcast(envelope.Payload)
            };
        }

        return envelope;
    }
}