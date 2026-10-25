# Resumable bulk downloads

Bootstrap and attachment catch-up use standard ZIP parts published as immutable,
content-addressed blobs. A bundle can contain multiple aggregate types and many
attachments. Clients fetch one signed manifest followed by the parts they need,
instead of requesting each attachment individually.

## Host and client wiring

On the server, retain the same scoped blob-store function used by the endpoints:

```csharp
var signer = new SnapshotSigner("current-key", signingKey);
var publisher = new ArchiveBundlePublisher(Blobs, signer, archiveStagingDirectory);
app.MapSink(server, authorizer, signer, Blobs, publisher);
```

On the client, use one archive transfer instance for bootstrap and blob transfer:

```csharp
var transfer = new HttpArchiveTransfer(httpClient, scope, localBlobs,
    persistentStagingDirectory, snapshotVerifier);
var engine = new SinkEngine(replica, transport, schemas, transfer, transfer);
```

The samples use this configuration. Existing `IBlobTransfer` implementations keep
working through the default batch-download method; existing signed-JSON bootstrap
clients and endpoints remain available. Uploads still use individual verified blobs.

## Requests and recovery

- `GET /sink/v1/scopes/{scope}/bootstrap-archive` exports a consistent snapshot and
  publishes its parts, then returns the signed manifest.
- `POST /sink/v1/scopes/{scope}/blob-archives` accepts a JSON `BlobArchiveRequest`
  containing up to 1,024 references. The client sends only locally missing blobs.
- Parts use the existing authenticated `/blobs/{hash}?length=...` route. Byte ranges
  return `206 Partial Content`, with a strong content-hash ETag. The client supplies
  `If-Range` when resuming and verifies the complete part before opening the ZIP.

The manifest signs the scope, cursor (bootstrap only), expiry, format version,
part hashes and lengths, member names, and member hashes and lengths. It is valid
for 24 hours. Clients persist it and partial bytes in the staging directory, which
must survive process restarts. Keep that directory private to one replica and use
its sync lease to prevent concurrent sync processes.

Archive bytes are never generated during a ranged GET. Fixed entry ordering and
ZIP timestamps make unchanged bundles reproducible. A rebuilt manifest can have a
new signature/expiry while still referencing the same part hashes. If a manifest
expires, the client requests another and reuses any matching cached parts. A
successfully downloaded bootstrap manifest is consumed; subsequent bootstrap calls
request fresh state. The existing replica installation transaction preserves local
pending work and either installs the complete snapshot and cursor or rolls back.

Normal incremental aggregate pages already mix types. Their missing attachments
are bundled per page, and parts containing only cached blobs are skipped. A single
missing attachment is fetched directly to avoid building an unnecessary archive.

## Bounds, storage and retention

Parts target 64 MiB of expanded data. An individual larger attachment gets its own
part, up to 256 MiB. The hard limits are 256 MiB expanded per part, 257 MiB encoded
per ZIP, 1,024 entries per part, 4,096 parts, 16 GiB expanded per bundle, 8 MiB of
signed manifest content and 256 MiB of aggregate/accepted-operation metadata.
Record entries are limited to 16 MiB. Oversized exports fail explicitly.

The publisher streams attachments through a temporary file, then verifies and
publishes each completed ZIP through the scoped blob store. It serialises builds
per publisher instance. Snapshot metadata is still materialised by the existing
server/export and local-install interfaces; bulk transfer does not make those
interfaces suitable for unbounded datasets. Hosts should rate-limit bundle creation
and monitor disk usage. Larger datasets need partitioned snapshot installation.

Published parts share the scoped blob store. Retain them for at least the manifest
lifetime plus an in-progress-download allowance; exclude those parts and source
attachments from garbage collection while building or serving a live bundle. The
sample does not run automatic garbage collection. Failed builds can leave verified,
unreferenced parts that a host can collect after the retention window.

Client staging holds verified archives as well as partial downloads. It can be
cleared between successful sync sessions, but doing so discards resume/cache state.
It contains plaintext application data, including when the final attachment store
is encrypted; protect it with OS permissions and disk encryption. Signatures provide
integrity and origin, not confidentiality. HTTP credentials and TLS remain required.

ZIP names are never used as extraction paths. Only exact manifest members are read;
unexpected entries, duplicates, symlinks, wrong lengths and hash mismatches fail
before snapshot installation. Required attachments are verified and published before
the snapshot transaction. Failed imports may leave safe, unreferenced cached blobs.
