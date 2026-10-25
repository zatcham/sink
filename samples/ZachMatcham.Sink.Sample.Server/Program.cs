using System.Security.Claims;
using System.Security.Cryptography;
using System.Text;
using System.Text.Encodings.Web;
using Microsoft.AspNetCore.Authentication;
using Microsoft.Extensions.Options;
using Npgsql;
using ZachMatcham.Sink.Abstractions;
using ZachMatcham.Sink.Algorithms;
using ZachMatcham.Sink.AspNetCore;
using ZachMatcham.Sink.Files;
using ZachMatcham.Sink.Postgres;
using ZachMatcham.Sink.Sample.Shared;
using ZachMatcham.Sink.Server;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddAuthentication("sample")
    .AddScheme<AuthenticationSchemeOptions, SampleAuthentication>("sample", _ => { });
builder.Services.AddAuthorization();


var scope = SampleClient.Required("SINK_SCOPE");
await using var source = NpgsqlDataSource.Create(SampleClient.Required("SINK_POSTGRES"));

using var signingKey = RSA.Create();
signingKey.ImportFromPem(File.ReadAllText(SampleClient.Required("SINK_PRIVATE_KEY")));

var blobRoot = SampleClient.Required("SINK_BLOBS");

IBlobStore Blobs(string s)
{
    return new LocalBlobStore(Path.Combine(blobRoot, PayloadHasher.Hash(Encoding.UTF8.GetBytes(s))));
}

var store = new PostgresStore(source, [new DomainHandler("Inventory"), new DomainHandler("Quote")],
    SampleClient.Schemas, Blobs);
await store.InitialiseAsync(scope);

var app = builder.Build();
app.UseAuthentication();
app.UseAuthorization();
var signer = new SnapshotSigner("sample", signingKey);
app.MapSink(store, new ClaimScopeAuthorizer(), signer, Blobs,
    new ArchiveBundlePublisher(Blobs, signer, Path.Combine(blobRoot, "archive-staging")));
await app.RunAsync();

// Demonstration authentication only: production hosts supply their own identity/device provider.
public sealed class SampleAuthentication(
    IOptionsMonitor<AuthenticationSchemeOptions> options,
    ILoggerFactory logger,
    UrlEncoder encoder)
    : AuthenticationHandler<AuthenticationSchemeOptions>(options, logger, encoder)
{
    protected override Task<AuthenticateResult> HandleAuthenticateAsync()
    {
        var expected = SHA256.HashData(Encoding.UTF8.GetBytes("Bearer " + SampleClient.Required("SINK_TOKEN")));
        var provided = SHA256.HashData(Encoding.UTF8.GetBytes(Request.Headers.Authorization.ToString()));
        if (!CryptographicOperations.FixedTimeEquals(expected, provided))
            return Task.FromResult(AuthenticateResult.Fail("Invalid credentials."));
        return Task.FromResult(AuthenticateResult.Success(new AuthenticationTicket(new ClaimsPrincipal(
            new ClaimsIdentity(
                [new Claim("sink_scope", SampleClient.Required("SINK_SCOPE"))], Scheme.Name)), Scheme.Name)));
    }
}