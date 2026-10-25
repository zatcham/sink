using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.AspNetCore.Routing;
using ZachMatcham.Sink.Abstractions;
using ZachMatcham.Sink.Contracts;
using ZachMatcham.Sink.Protocol;
using ZachMatcham.Sink.Server;

namespace ZachMatcham.Sink.AspNetCore;

public static class SinkEndpointExtensions
{
    public static IEndpointRouteBuilder MapSink(this IEndpointRouteBuilder endpoints, ISinkServer server,
        IServerScopeAuthorizer authorizer, ISnapshotSigner signer, Func<string, IBlobStore> blobStores,
        IArchivePublisher? archives = null)
    {
        var group = endpoints.MapGroup("/sink/v1").RequireAuthorization();
        group.MapPost("/handshake", (Func<HttpContext, Task<IResult>>)(c => Handle(async () =>
        {
            var request = SinkJson.Deserialize<HandshakeRequest>(await Read(c));
            await authorizer.AuthoriseAsync(c.User, request.Scope, c.RequestAborted);
            return Results.Bytes(SinkJson.Serialize(await server.HandshakeAsync(request, c.RequestAborted)),
                "application/json");
        })));
        group.MapPost("/push", (Func<HttpContext, Task<IResult>>)(c => Handle(async () =>
        {
            var request = SinkJson.Deserialize<PushRequest>(await Read(c));
            await authorizer.AuthoriseAsync(c.User, request.Scope, c.RequestAborted);
            if (request.Operations.Count > 250) throw new ArgumentException("Batch limit exceeded.");
            return Results.Bytes(SinkJson.Serialize(await server.PushAsync(request, c.RequestAborted)),
                "application/json");
        })));
        group.MapPost("/changes", (Func<HttpContext, Task<IResult>>)(c => Handle(async () =>
        {
            var request = SinkJson.Deserialize<PullRequest>(await Read(c));
            await authorizer.AuthoriseAsync(c.User, request.Scope, c.RequestAborted);
            request = request with
            {
                MaxBytes = Math.Min(request.MaxBytes, 4 * 1024 * 1024),
                MaxChanges = Math.Min(request.MaxChanges, 1000)
            };
            return Results.Bytes(SinkJson.Serialize(await server.PullAsync(request, c.RequestAborted)),
                "application/json");
        })));
        if (archives is not null)
        {
            group.MapGet("/scopes/{scope}/bootstrap-archive", (HttpContext c, string scope) => Handle(async () =>
            {
                await authorizer.AuthoriseAsync(c.User, scope, c.RequestAborted);
                var snapshot = await server.ExportSnapshotAsync(scope, c.RequestAborted);
                var manifest = await archives.BootstrapAsync(snapshot, c.RequestAborted);
                c.Response.Headers.CacheControl = "no-store";
                return Results.Bytes(JsonSerializer.SerializeToUtf8Bytes(manifest), "application/json");
            }));
            group.MapPost("/scopes/{scope}/blob-archives", (HttpContext c, string scope) => Handle(async () =>
            {
                await authorizer.AuthoriseAsync(c.User, scope, c.RequestAborted);
                var request = JsonSerializer.Deserialize<BlobArchiveRequest>(await Read(c));
                if (request?.Blobs is null || request.Blobs.Count is < 1 or > 1024)
                    throw new ArgumentException("Invalid bundle request.");
                foreach (var blob in request.Blobs) ProtocolValidation.Validate(blob);
                var manifest = await archives.BlobsAsync(scope, request.Blobs, c.RequestAborted);
                c.Response.Headers.CacheControl = "no-store";
                return Results.Bytes(JsonSerializer.SerializeToUtf8Bytes(manifest), "application/json");
            }));
        }
        group.MapGet("/scopes/{scope}/bootstrap", (HttpContext c, string scope) => Handle(async () =>
        {
            await authorizer.AuthoriseAsync(c.User, scope, c.RequestAborted);
            var signed = signer.Sign(await server.ExportSnapshotAsync(scope, c.RequestAborted));
            c.Response.Headers.CacheControl = "no-store";
            return Results.Bytes(JsonSerializer.SerializeToUtf8Bytes(signed), "application/json");
        }));
        group.MapPut("/scopes/{scope}/blobs/{hash}", (HttpContext c, string scope, string hash, long length) =>
            Handle(async () =>
            {
                await authorizer.AuthoriseAsync(c.User, scope, c.RequestAborted);
                if (length < 0 || length > 256L * 1024 * 1024 || c.Request.ContentLength != length)
                    throw new ArgumentException("Invalid blob length.");
                var bodyLimit = c.Features.Get<IHttpMaxRequestBodySizeFeature>();
                if (bodyLimit is { IsReadOnly: false }) bodyLimit.MaxRequestBodySize = length;
                await blobStores(scope).PutAsync(new BlobReference(hash, length), c.Request.Body, c.RequestAborted);
                return Results.NoContent();
            }));
        group.MapGet("/scopes/{scope}/blobs/{hash}", (HttpContext c, string scope, string hash, long length) =>
            Handle(async () =>
            {
                await authorizer.AuthoriseAsync(c.User, scope, c.RequestAborted);
                var stream = await blobStores(scope).OpenReadAsync(new BlobReference(hash, length), c.RequestAborted);
                return Results.Stream(stream, "application/octet-stream", enableRangeProcessing: true,
                    entityTag: new Microsoft.Net.Http.Headers.EntityTagHeaderValue("\"" + hash + "\""));
            }));
        return endpoints;
    }

    private static async Task<byte[]> Read(HttpContext c)
    {
        const int limit = 4 * 1024 * 1024;
        using var output = new MemoryStream();
        var buffer = new byte[65536];
        int count;
        while ((count = await c.Request.Body.ReadAsync(buffer, c.RequestAborted)) > 0)
        {
            if (output.Length + count > limit) throw new ArgumentException("Request too large.");
            await output.WriteAsync(buffer.AsMemory(0, count), c.RequestAborted);
        }

        return output.ToArray();
    }

    private static async Task<IResult> Handle(Func<Task<IResult>> action)
    {
        try
        {
            return await action();
        }
        catch (UnauthorizedAccessException)
        {
            return Results.StatusCode(403);
        }
        catch (CursorExpiredException)
        {
            return Results.Conflict(new { code = "cursor-expired" });
        }
        catch (FileNotFoundException)
        {
            return Results.NotFound();
        }
        catch (Exception ex) when (ex is ArgumentException or JsonException or InvalidDataException)
        {
            return Results.BadRequest(new { code = "invalid-request" });
        }
        catch (NotSupportedException)
        {
            return Results.StatusCode(426);
        }
    }
}