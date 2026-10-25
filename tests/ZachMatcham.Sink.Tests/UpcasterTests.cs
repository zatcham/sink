using System.Text.Json;
using ZachMatcham.Sink.Abstractions;
using ZachMatcham.Sink.Algorithms;
using ZachMatcham.Sink.Contracts;

namespace ZachMatcham.Sink.Tests;

public sealed class UpcasterTests
{
    [Test]
    public void HistoricalPayloadUpcastsDeterministicallyAndUnsupportedPathsFail()
    {
        var original = new AggregateEnvelope(new AggregateKey("Customer", Guid.CreateVersion7()), 1, 1, false,
            "{\"name\":\"Ada\"}"u8.ToArray(), []);
        var upcaster = new PayloadUpcaster([new CustomerUpcast()]);
        var first = upcaster.Upcast(original, 2);
        var second = upcaster.Upcast(original, 2);
        Assert.That(first.Payload.ToArray(), Is.EqualTo("{\"displayName\":\"Ada\"}"u8.ToArray()));
        Assert.That(first.Payload.ToArray(), Is.EqualTo(second.Payload.ToArray()));
        Assert.Throws<NotSupportedException>(() => upcaster.Upcast(first, 1));
        Assert.Throws<NotSupportedException>(() => upcaster.Upcast(first, 3));
    }

    [Test]
    public void DependenciesAreOrderedAndCyclesRejected()
    {
        SinkOperation Op(Guid id, Guid[] dependencies)
        {
            return new SinkOperation(id, new AggregateKey("Item", Guid.CreateVersion7()), SinkOperationKind.Create,
                null, 1, "{}"u8.ToArray(),
                PayloadHasher.Hash("{}"u8), dependencies, []);
        }

        var a = Guid.NewGuid();
        var b = Guid.NewGuid();
        Assert.That(DependencySorter.Sort([Op(b, [a]), Op(a, [])]).Select(o => o.OperationId),
            Is.EqualTo(new[] { a, b }));
        Assert.Throws<ArgumentException>(() => DependencySorter.Sort([Op(a, [b]), Op(b, [a])]));
    }

    private sealed class CustomerUpcast : IAggregateUpcaster
    {
        public string AggregateType => "Customer";
        public int FromVersion => 1;
        public int ToVersion => 2;

        public ReadOnlyMemory<byte> Upcast(ReadOnlyMemory<byte> payload)
        {
            using var json = JsonDocument.Parse(payload);
            return JsonSerializer.SerializeToUtf8Bytes(new
            { displayName = json.RootElement.GetProperty("name").GetString() });
        }
    }
}