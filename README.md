# ZachMatcham.Sink

Sink is an offline-first replication library for .NET 10. Each device keeps a local
SQLite copy of its data, carries on working while offline, and syncs its changes
with a PostgreSQL server when it next connects.

Your application stays in charge of its own data: the business rules, the content of
each record and the tables it reads from. Sink takes care of storing pending changes
safely, sending them to the server, fetching changes made elsewhere and recovering
when something fails part-way.

The current version is `1.0.0-preview.1`.

## Packages

| Package | What it does |
|---|---|
| `ZachMatcham.Sink` | Core contracts, validation, payload schema upgrades and the sync engine. Has no package dependencies. |
| `.Sqlite` | Local storage on each device: edits, the queue of outgoing changes, the last known server state, drafts and sync progress. |
| `.Server` | Server-side request handling and scope authorisation, independent of any transport. |
| `.Postgres` | The server's master copy: current state, protection against duplicate requests, the ordered change log and snapshots. |
| `.Http` / `.AspNetCore` | HTTP clients and authenticated ASP.NET Core endpoints. |
| `.Files` | Verified file attachments (blobs), optional encrypted storage and signed snapshots. |
| `.Hosting` | Background sync: combined sync requests, regular syncing, retries and status reporting. |
| `.Numbering` / `.Numbering.Sqlite` / `.Numbering.Postgres` | Optional. Gives devices blocks of reference numbers so they can number records while offline. |

## Key terms

- **Aggregate**: a record that is always synced as one unit, such as a quote with its
  line items. Your application defines it; Sink treats its content as opaque bytes.
- **Scope**: a dataset shared by a group of users. Each local database syncs one scope.
- **Operation**: a proposed create, replace or delete of one aggregate.
- **Outbox**: the local queue of operations waiting to be sent.
- **Shadow**: the device's copy of the latest server version of an aggregate.
- **Cursor**: how far a device has read through the server's change log.
- **Echo**: the server's record of an operation, seen again when the device next pulls.
- **Blob**: a file attachment, stored separately and identified by its SHA-256 hash.

## Build and test

Install the .NET 10 SDK, Python 3, OpenSSL and Docker. The tests use a throwaway PostgreSQL
database; never point `SINK_TEST_POSTGRES` at a production database.

```sh
docker compose -f compose.tests.yml up -d --wait
python3 scripts/release.py
docker compose -f compose.tests.yml down
```

The release script runs every test, packages all eleven libraries, then installs them
into a fresh project to check their dependencies and confirm SQLite storage works from
the packaged build. It writes the packages, symbol files and `SHA256SUMS` to
`artifacts/1.0.0-preview.1/`. The final install step needs access to NuGet. CI runs
the same script and keeps the packages it produces; separate Windows and macOS jobs
run the core, SQLite and process-crash tests.

To install the preview from the locally built packages:

```sh
dotnet add package ZachMatcham.Sink.Sqlite --version 1.0.0-preview.1 --source /absolute/path/to/artifacts/1.0.0-preview.1
```

Keep nuget.org configured as well, so your application can restore third-party
dependencies.

By default the tests connect to localhost on port 55439, with database and user
`postgres` and password `sink-test-only`. Set `SINK_TEST_POSTGRES` to use a different
connection. If PostgreSQL isn't available the tests fail; they don't quietly swap
database tests for mocks.

## Local editing

Create a `SqliteReplica` for one scope. When the application saves a change, it must
write its own tables and queue the full updated aggregate in the same transaction:

```csharp
await using var uow = await replica.BeginUnitOfWorkAsync(ct);
await repository.SaveAsync(item, uow.Connection, uow.Transaction, ct);
await uow.EnqueueAsync(operation, ct);
await uow.CommitAsync(ct);
triggers.RequestSync();
```

If an aggregate already has a change waiting to be sent, a further edit is queued as
a separate operation that depends on the first. A request that has already been sent
is never altered. If the server rejects a change, the local draft is kept, any edits
that depend on it are held back, and the application's tables are returned to the
server's version. Use `GetConflictAsync`, `ResolveAsync`, `ResolveWithAsync` or
`DiscardDraftAsync` to deal with it. Discard dependent drafts before the draft they
depend on.

Each sync pass fetches the latest server state, uploads any new attachments, sends
queued operations and then fetches again to pick up the server's copies of them. Sync
progress is only saved as part of the local transaction that applies incoming
changes. A lock (held both in the process and in a file) stops two sync passes running
against the same replica at once. Local editing can carry on during a pass, because
each database transaction is kept short.

## Run the samples

The sample server and both clients use the same Inventory and Quote handlers. A quote
keeps the price that was agreed at the time; it isn't updated when a product's price
changes. Both the console client and the Avalonia client can create inventory items
and quotes while offline.

Create test signing keys somewhere outside the repository:

```sh
openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:3072 -out /tmp/sink-private.pem
openssl pkey -in /tmp/sink-private.pem -pubout -out /tmp/sink-public.pem
export SINK_SCOPE=demo
export SINK_TOKEN=replace-with-a-long-random-development-token
export SINK_POSTGRES='Host=localhost;Port=55439;Username=postgres;Password=sink-test-only;Database=postgres'
export SINK_PRIVATE_KEY=/tmp/sink-private.pem
export SINK_PUBLIC_KEY=/tmp/sink-public.pem
export SINK_BLOBS=/tmp/sink-server-blobs
export SINK_SERVER=http://localhost:5080/
dotnet run --project samples/ZachMatcham.Sink.Sample.Server --no-launch-profile --urls http://localhost:5080
```

Then, in another terminal with the client environment variables set:

```sh
dotnet run --project samples/ZachMatcham.Sink.Sample.Inventory -- /tmp/sink-device-a --add --offline
dotnet run --project samples/ZachMatcham.Sink.Sample.Inventory -- /tmp/sink-device-a
dotnet run --project samples/ZachMatcham.Sink.Sample.Inventory -- /tmp/sink-device-b --quote
dotnet run --project samples/ZachMatcham.Sink.Sample.Avalonia
```

The sample's single shared token is for development only. In production, the host
application provides its own identity provider, token revocation, TLS and trusted
public keys. Every endpoint requires authentication and checks that the caller may
access the requested scope. Blob storage must be kept separate for each scope, as the
sample server does.

Further reading: [architecture](docs/architecture.md), [protocol](docs/protocol.md),
[failure recovery](docs/failure-recovery.md), [bootstrap security](docs/bootstrap-security.md)
and [implementation and release checks](docs/implementation-status.md).

## Preview limits

- Aggregate payloads are limited to 1 MiB before JSON and base64 encoding. Put larger
  content in blobs.
- Each operation can reference up to 1,024 blobs and 1,024 dependencies.
- Text fields in the protocol are limited to 1,024 characters.
- HTTP push splits requests automatically at 32 operations or 4 MiB. Requests are
  safe to retry if the connection drops between batches.
- Pull pages are limited to 4 MiB, and HTTP responses are limited to 64 MiB before
  they are read.

The samples use signed manifests and resumable ZIP bundles for bootstrap and bulk
attachment downloads. Aggregate types share the same bundle. Catch-up packs up to
1,024 missing attachments per manifest request, also bounded by total bytes; a
single missing attachment uses a direct download. See [bulk downloads](docs/bulk-downloads.md)
for enabling this in other hosts and clients.