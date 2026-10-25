using System.Net;
using System.Security.Cryptography;
using System.Text.Json;
using ZachMatcham.Sink.Files;
using ZachMatcham.Sink.Algorithms;
using ZachMatcham.Sink.Contracts;
using ZachMatcham.Sink.Http;
using ZachMatcham.Sink.Protocol;

namespace ZachMatcham.Sink.IntegrationTests;

public sealed class HttpLimitsTests
{
    [TestCase(7, 1024 * 1024)]
    [TestCase(65, 1)]
    public async Task LargeBatchesAreSplitAndEveryResultIsCorrelated(int count, int payloadSize)
    {
        var payload = new byte[payloadSize];
        var operations = Enumerable.Range(0, count).Select(_ => new SinkOperation(Guid.NewGuid(),
            new AggregateKey("Item", Guid.CreateVersion7()), SinkOperationKind.Create, null, 1,
            payload, PayloadHasher.Hash(payload), [], [])).ToArray();
        var calls = 0;
        using var client = new HttpClient(new Handler(async message =>
        {
            var bytes = await message.Content!.ReadAsByteArrayAsync();
            Assert.That(bytes.Length, Is.LessThanOrEqualTo(4 * 1024 * 1024));
            var request = SinkJson.Deserialize<PushRequest>(bytes);
            Assert.That(request.Operations.Count, Is.LessThanOrEqualTo(32));
            calls++;
            return new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = new ByteArrayContent(SinkJson.Serialize(new PushResponse(request.Scope,
                    request.Operations.Select(o => new OperationResult(o.OperationId,
                        OperationOutcome.Accepted, 1, calls)).ToArray())))
            };
        })) { BaseAddress = new Uri("https://example.test/") };
        var request = new PushRequest("scope", operations);
        var response = await new HttpSinkTransport(client).PushAsync(request);
        ProtocolValidation.ValidateResults(request, response);
        Assert.That(calls, Is.GreaterThan(1));
    }

    [Test]
    public void OversizedPayloadIsRejectedBeforeItCanEnterAnOutbox()
    {
        var payload = new byte[1024 * 1024 + 1];
        var operation = new SinkOperation(Guid.NewGuid(), new AggregateKey("Item", Guid.CreateVersion7()),
            SinkOperationKind.Create, null, 1, payload, PayloadHasher.Hash(payload), [], []);
        Assert.Throws<ArgumentException>(() => ProtocolValidation.Validate(operation));
    }

    [Test]
    public void ResponseIsReadWithABoundBeforeDeserialisation()
    {
        using var client = new HttpClient(new Handler(_ => Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK)
        {
            Content = new StreamContent(new OversizedStream())
        }))) { BaseAddress = new Uri("https://example.test/") };
        Assert.ThrowsAsync<InvalidDataException>(async () => await new HttpSinkTransport(client)
            .PullAsync(new PullRequest("scope", new SinkCursor(Guid.NewGuid(), 0))));
    }

    [Test]
    public void AttachmentRequestsRespectTheExpandedBundleLimit()
    {
        var root = Path.Combine(Path.GetTempPath(), "sink-size-" + Guid.NewGuid());
        using var key = RSA.Create(2048);
        var observed = 0;
        using var client = new HttpClient(new Handler(async request =>
        {
            var batch = JsonSerializer.Deserialize<BlobArchiveRequest>(await request.Content!.ReadAsByteArrayAsync())!;
            observed = batch.Blobs.Count;
            Assert.That(batch.Blobs.Sum(b => b.Length), Is.LessThanOrEqualTo(ArchiveValidation.MaxBundleBytes));
            throw new IOException("Stop before downloading synthetic large blobs.");
        })) { BaseAddress = new Uri("https://example.test/") };
        try
        {
            var transfer = new HttpArchiveTransfer(client, "scope", new LocalBlobStore(Path.Combine(root, "blobs")),
                Path.Combine(root, "stage"), new SnapshotVerifier(new Dictionary<string, RSA> { ["test"] = key }));
            var blobs = Enumerable.Range(0, 65).Select(i => new BlobReference(PayloadHasher.Hash(BitConverter.GetBytes(i)),
                ArchiveValidation.MaxPartBytes)).ToArray();
            Assert.ThrowsAsync<IOException>(() => transfer.DownloadManyAsync(blobs));
            Assert.That(observed, Is.EqualTo(64));
        }
        finally { Directory.Delete(root, true); }
    }

    private sealed class Handler(Func<HttpRequestMessage, Task<HttpResponseMessage>> send) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
            => send(request);
    }

    private sealed class OversizedStream : Stream
    {
        private long consumed;
        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => consumed; set => throw new NotSupportedException(); }
        public override int Read(byte[] buffer, int offset, int count)
        {
            if (consumed > 65 * 1024 * 1024) throw new InvalidOperationException("Read beyond the bounded response.");
            Array.Fill(buffer, (byte)' ', offset, count);
            consumed += count;
            return count;
        }
        public override void Flush() => throw new NotSupportedException();
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }
}
