using System.Text;
using System.Text.Json;
using ZachMatcham.Sink.Abstractions;
using ZachMatcham.Sink.Algorithms;
using ZachMatcham.Sink.Contracts;
using ZachMatcham.Sink.Protocol;

namespace ZachMatcham.Sink.Tests;

public class ProtocolTests
{
    private static readonly Guid Id = Guid.Parse("019a51f2-1234-7000-8000-000000000001");
    private static readonly Guid Epoch = Guid.Parse("00000000-0000-4000-8000-000000000001");
    private static readonly AggregateKey Key = new("InventoryItem", Id);
    private static readonly PayloadDescriptor[] Schemas = [new("InventoryItem", 1, 2)];

    private static SinkOperation Operation()
    {
        return new SinkOperation(Id, Key, SinkOperationKind.Create, null, 1,
            "{}"u8.ToArray(), PayloadHasher.Hash("{}"u8), [], []);
    }

    private static HandshakeRequest Handshake(SinkCursor? cursor = null)
    {
        return new HandshakeRequest("inventory", 1, 1, "1.0.0", 1, Schemas, cursor, ["blob-ranges"]);
    }

    private static HandshakeResponse Negotiate(HandshakeRequest request)
    {
        return HandshakeNegotiator.Negotiate(request, "inventory", new SinkCursor(Epoch, 10), 5, Schemas,
            ["blob-ranges", "compression"]);
    }

    [Test]
    public void OperationHasStableWireRepresentation()
    {
        var operation = Operation();
        var json = Encoding.UTF8.GetString(SinkJson.Serialize(operation));
        Assert.That(json,
            Is.EqualTo(
                "{\"operationId\":\"019a51f2-1234-7000-8000-000000000001\",\"aggregate\":{\"type\":\"InventoryItem\",\"id\":\"019a51f2-1234-7000-8000-000000000001\"},\"kind\":\"Create\",\"baseVersion\":null,\"payloadSchemaVersion\":1,\"payload\":\"e30=\",\"payloadHash\":\"44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a\",\"dependencies\":[],\"requiredBlobs\":[]}"));
        var decoded = SinkJson.Deserialize<SinkOperation>(Encoding.UTF8.GetBytes(json));
        Assert.That(SinkJson.Serialize(decoded), Is.EqualTo(SinkJson.Serialize(operation)));
        Assert.That(decoded.Payload.ToArray(), Is.EqualTo("{}"u8.ToArray()));
    }

    [Test]
    public void UuidUsesCanonicalBigEndianStorage()
    {
        var bytes = Id.ToByteArray(true);
        Assert.That(Convert.ToHexStringLower(bytes), Is.EqualTo("019a51f2123470008000000000000001"));
        Assert.That(new Guid(bytes, true), Is.EqualTo(Id));
        Assert.That(SinkJson.Deserialize<AggregateKey>(SinkJson.Serialize(Key)), Is.EqualTo(Key));
    }

    private static IEnumerable<SinkOperation> InvalidOperations()
    {
        var op = Operation();
        yield return op with { OperationId = Guid.Empty };
        yield return op with { Aggregate = Key with { Type = " " } };
        yield return op with { Aggregate = Key with { Id = Epoch } };
        yield return op with { BaseVersion = 1 };
        yield return op with { Kind = SinkOperationKind.Replace };
        yield return op with { Kind = SinkOperationKind.Delete, BaseVersion = 1 };
        yield return op with { Kind = (SinkOperationKind)99 };
        yield return op with { PayloadSchemaVersion = 0 };
        yield return op with { Payload = ReadOnlyMemory<byte>.Empty };
        yield return op with { PayloadHash = new string('a', 64) };
        yield return op with { PayloadHash = op.PayloadHash.ToUpperInvariant() };
        yield return op with { Dependencies = [Id] };
        yield return op with { Dependencies = [Guid.Empty] };
        yield return op with { Dependencies = [Epoch, Epoch] };
        yield return op with { Dependencies = null! };
        yield return op with { RequiredBlobs = [new BlobReference("../file", 10)] };
        yield return op with { RequiredBlobs = [new BlobReference(op.PayloadHash, -1)] };
        yield return op with
        {
            RequiredBlobs = [new BlobReference(op.PayloadHash, 2), new BlobReference(op.PayloadHash, 2)]
        };
        yield return op with { RequiredBlobs = [null!] };
    }

    [TestCaseSource(nameof(InvalidOperations))]
    public void RejectsInvalidOperations(SinkOperation operation)
    {
        Assert.That(() => SinkJson.Serialize(operation), Throws.InstanceOf<ArgumentException>());
    }

    [Test]
    public void ReplacementAndTombstoneAreValid()
    {
        Assert.DoesNotThrow(() =>
            SinkJson.Serialize(Operation() with { Kind = SinkOperationKind.Replace, BaseVersion = 3 }));
        var deletion = Operation() with
        {
            Kind = SinkOperationKind.Delete,
            BaseVersion = 3,
            Payload = ReadOnlyMemory<byte>.Empty,
            PayloadHash = PayloadHasher.Hash([])
        };
        Assert.DoesNotThrow(() => SinkJson.Serialize(deletion));
        Assert.That(
            () => SinkJson.Serialize(deletion with { RequiredBlobs = [new BlobReference(deletion.PayloadHash, 0)] }),
            Throws.ArgumentException);
    }

    [TestCase("null")]
    [TestCase("{}")]
    public void MissingWireDataIsRejected(string json)
    {
        Assert.That(() => SinkJson.Deserialize<SinkOperation>(Encoding.UTF8.GetBytes(json)),
            Throws.InstanceOf<JsonException>());
    }

    [Test]
    public void UnknownFieldsAreAllowedButUnknownEnumsAndCorruptionAreRejected()
    {
        var json = Encoding.UTF8.GetString(SinkJson.Serialize(Operation()));
        Assert.DoesNotThrow(() =>
            SinkJson.Deserialize<SinkOperation>(Encoding.UTF8.GetBytes(json[..^1] + ",\"future\":true}")));
        foreach (var kind in new[] { "42", "\"Update\"" })
            Assert.That(
                () => SinkJson.Deserialize<SinkOperation>(Encoding.UTF8.GetBytes(json.Replace("\"Create\"", kind))),
                Throws.InstanceOf<JsonException>());
        Assert.That(() => SinkJson.Deserialize<SinkOperation>(Encoding.UTF8.GetBytes(json.Replace("e30=", "e10="))),
            Throws.ArgumentException);
    }

    [TestCase(0, true)]
    [TestCase(3, true)]
    [TestCase(4, false)]
    [TestCase(10, false)]
    [TestCase(11, true)]
    public void RetentionBoundaryDeterminesBootstrap(long sequence, bool bootstrap)
    {
        Assert.That(Negotiate(Handshake(new SinkCursor(Epoch, sequence))).RequiresBootstrap, Is.EqualTo(bootstrap));
    }

    [Test]
    public void NewAndDifferentEpochReplicasRequireBootstrap()
    {
        Assert.That(Negotiate(Handshake()).RequiresBootstrap, Is.True);
        Assert.That(Negotiate(Handshake(new SinkCursor(Id, 10))).RequiresBootstrap, Is.True);
        var response = Negotiate(Handshake());
        Assert.That(response.Capabilities, Is.EqualTo(new[] { "blob-ranges" }));
        Assert.That(SinkJson.Serialize(SinkJson.Deserialize<HandshakeResponse>(SinkJson.Serialize(response))),
            Is.EqualTo(SinkJson.Serialize(response)));
    }

    [Test]
    public void IncompatibleHandshakesFailSafely()
    {
        Assert.That(() => Negotiate(Handshake() with { Scope = "other" }),
            Throws.TypeOf<UnauthorizedAccessException>());
        Assert.That(() => Negotiate(Handshake() with { MinProtocolVersion = 2, MaxProtocolVersion = 3 }),
            Throws.TypeOf<NotSupportedException>());
        Assert.That(
            () => Negotiate(Handshake() with { PayloadSchemas = [new PayloadDescriptor("InventoryItem", 1, 1)] }),
            Throws.TypeOf<NotSupportedException>());
        Assert.That(() => Negotiate(Handshake() with { PayloadSchemas = [] }), Throws.TypeOf<NotSupportedException>());
        Assert.That(() => Negotiate(Handshake() with { PayloadSchemas = [Schemas[0], Schemas[0]] }),
            Throws.ArgumentException);
    }

    [Test]
    public void PullPageCannotAdvancePastAppliedChanges()
    {
        var request = new PullRequest("inventory", new SinkCursor(Epoch, 4));
        var change = new SinkChange(5, Id, Key, 1, 1, false, "{}"u8.ToArray(), []);
        var page = new PullResponse("inventory", [change], new SinkCursor(Epoch, 5), false);
        Assert.DoesNotThrow(() => ProtocolValidation.ValidatePage(request, page));
        foreach (var invalid in new[]
                 {
                     page with { Scope = "other" }, page with { NextCursor = new SinkCursor(Id, 5) },
                     page with { NextCursor = new SinkCursor(Epoch, 6) }, page with { Changes = [] },
                     page with { Changes = [change, change] },
                     page with { Changes = [change with { Sequence = 4 }], NextCursor = new SinkCursor(Epoch, 4) }
                 })
            Assert.That(() => ProtocolValidation.ValidatePage(request, invalid), Throws.ArgumentException);
        Assert.DoesNotThrow(() =>
            ProtocolValidation.ValidatePage(request, new PullResponse("inventory", [], request.Cursor, false)));
        Assert.That(SinkJson.Serialize(SinkJson.Deserialize<PullResponse>(SinkJson.Serialize(page))),
            Is.EqualTo(SinkJson.Serialize(page)));
    }

    [Test]
    public void ResultsSeparateAcceptanceFromFailure()
    {
        var accepted = new OperationResult(Id, OperationOutcome.Accepted, 1, 5);
        Assert.DoesNotThrow(() => SinkJson.Serialize(new PushResponse("inventory", [accepted])));
        Assert.That(() => SinkJson.Serialize(accepted with { ChangeSequence = null }), Throws.ArgumentException);
        Assert.That(
            () => SinkJson.Serialize(accepted with { Outcome = OperationOutcome.Rejected, ErrorCode = "invalid" }),
            Throws.ArgumentException);
        Assert.DoesNotThrow(() =>
            SinkJson.Serialize(new OperationResult(Id, OperationOutcome.Rejected, ErrorCode: "invalid")));
        Assert.That(() => SinkJson.Serialize(new PushRequest("inventory", [Operation(), Operation()])),
            Throws.ArgumentException);
        Assert.That(() => SinkJson.Serialize(new PushResponse("inventory", [accepted, accepted])),
            Throws.ArgumentException);
    }

    [Test]
    public void PushResultsMustMatchRequest()
    {
        var request = new PushRequest("inventory", [Operation()]);
        var accepted = new OperationResult(Id, OperationOutcome.Accepted, 1, 5);
        var response = new PushResponse("inventory", [accepted]);
        Assert.DoesNotThrow(() => ProtocolValidation.ValidateResults(request, response));
        foreach (var invalid in new[]
                 {
                     response with { Scope = "other" }, response with { Results = [] },
                     response with { Results = [accepted with { OperationId = Epoch }] }
                 })
            Assert.That(() => ProtocolValidation.ValidateResults(request, invalid), Throws.ArgumentException);
    }

    [Test]
    public void PageByteAndItemLimitsAreEnforced()
    {
        var request = new PullRequest("inventory", new SinkCursor(Epoch, 0), 1, 1);
        var change = new SinkChange(1, Id, Key, 1, 1, false, "{}"u8.ToArray(), []);
        var page = new PullResponse("inventory", [change], new SinkCursor(Epoch, 1), false);
        Assert.That(() => ProtocolValidation.ValidatePage(request, page), Throws.ArgumentException);
        Assert.DoesNotThrow(() =>
            ProtocolValidation.ValidatePage(request with { MaxBytes = SinkJson.Serialize(page).Length }, page));
        Assert.That(() => ProtocolValidation.ValidatePage(request with { MaxBytes = 4096 },
                page with { Changes = [change, change with { Sequence = 2 }], NextCursor = new SinkCursor(Epoch, 2) }),
            Throws.ArgumentException);
    }

    [Test]
    public void ConflictRoundTripPreservesAllThreeStates()
    {
        var original = new AggregateEnvelope(Key, 1, 1, false, "{}"u8.ToArray(), []);
        var conflict = new SinkConflict(Operation() with { Kind = SinkOperationKind.Replace, BaseVersion = 1 },
            original, original with { Version = 2 }, "stale-version");
        Assert.That(SinkJson.Serialize(SinkJson.Deserialize<SinkConflict>(SinkJson.Serialize(conflict))),
            Is.EqualTo(SinkJson.Serialize(conflict)));
        Assert.That(
            () => SinkJson.Serialize(conflict with
            {
                Remote = original with { Aggregate = new AggregateKey("Other", Id) }
            }),
            Throws.ArgumentException);
    }

    [TestCase("019a51f2-1234-7000-8000-000000000001", true)]
    [TestCase("019a51f2-1234-7000-b000-000000000001", true)]
    [TestCase("019a51f2-1234-7000-c000-000000000001", false)]
    [TestCase("019a51f2-1234-7000-0000-000000000001", false)]
    public void AggregateIdentityChecksUuidVariant(string id, bool valid)
    {
        var key = new AggregateKey("InventoryItem", Guid.Parse(id));
        if (valid) Assert.DoesNotThrow(() => ProtocolValidation.Validate(key));
        else Assert.That(() => ProtocolValidation.Validate(key), Throws.ArgumentException);
    }

    [Test]
    public async Task DefaultMergeRequiresResolution()
    {
        var local = new AggregateEnvelope(Key, 1, 1, false, "{}"u8.ToArray(), []);
        var strategy = new PreserveLocalMergeStrategy(Key.Type);
        var result = await strategy.MergeAsync(null, local, null);
        Assert.That(result.Proposal, Is.Null);
        Assert.That(result.Reason, Is.Not.Empty);
        Assert.That(local.Payload.ToArray(), Is.EqualTo("{}"u8.ToArray()));
    }
}