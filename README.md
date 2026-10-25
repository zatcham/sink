# ZachMatcham.Sink

Offline-first aggregate replication for .NET 10. Applications own business rules,
payloads and projections; Sink owns durable replication and recovery. The packages
are currently versioned `1.0.0-preview.1`.

## Packages

| Package | Responsibility |
|---|---|
| `ZachMatcham.Sink` | Contracts, validation, schema upcasting and one-pass sync engine; no package dependencies |
| `.Sqlite` | Transactional local edits, frozen outbox, shadows, original bases, drafts and checkpoints |
| `.Server` | Server handler, scope authorisation and transport-independent server interfaces |
| `.Postgres` | Authoritative state, durable idempotency inbox, commit-ordered changes and consistent snapshots |
| `.Http` / `.AspNetCore` | HTTP clients and authenticated endpoint mapping |
| `.Files` | Verified content-addressed blobs, optional encrypted blobs and signed snapshots |
| `.Hosting` | Coalesced triggers, periodic reconciliation, retry and observable status |
| `.Numbering` / `.Numbering.Sqlite` / `.Numbering.Postgres` | Optional idempotent number grants and transactional offline consumption |

## Build and test

Install the .NET 10 SDK, Python 3 and Docker. The tests use a disposable PostgreSQL database;
never point `SINK_TEST_POSTGRES` at production.

```sh
docker compose -f compose.tests.yml up -d --wait
python3 scripts/release.py
docker compose -f compose.tests.yml down
```

The release command runs every test, packages all eleven libraries, and restores them
into a fresh consumer project to check dependencies and native SQLite persistence.
It writes packages, symbols and `SHA256SUMS` to `artifacts/1.0.0-preview.1/`.
NuGet access is required for the clean consumer restore. CI runs the same release
command and retains its packages; separate Windows and macOS jobs exercise the
portable core, SQLite and process-crash tests.

To install the preview from the generated local feed:

```sh
dotnet add package ZachMatcham.Sink.Sqlite --version 1.0.0-preview.1 --source /absolute/path/to/artifacts/1.0.0-preview.1
```

Keep nuget.org configured for third-party dependencies when restoring your application.

The default test connection is localhost port 55439, database/user `postgres`,
password `sink-test-only`. `SINK_TEST_POSTGRES` overrides it. Tests fail if PostgreSQL
is unavailable; they do not silently replace database tests with mocks.

## Local editing

Initialise a `SqliteReplica` for one scope. The application must save its projection
and enqueue the full proposed aggregate within the same unit of work:

```csharp
await using var uow = await replica.BeginUnitOfWorkAsync(ct);
await repository.SaveAsync(item, uow.Connection, uow.Transaction, ct);
await uow.EnqueueAsync(operation, ct);
await uow.CommitAsync(ct);
triggers.RequestSync();
```

A second edit becomes a dependent operation. An in-flight request is never changed.
Rejections retain drafts, block dependants and restore the authoritative projection.
Use `GetConflictAsync`, `ResolveAsync`, `ResolveWithAsync` or `DiscardDraftAsync` for
explicit resolution. Discard dependent drafts before their prerequisite.

The engine pulls canonical state, uploads verified blobs, pushes eligible operations
and pulls their echoes. Only a local apply transaction checkpoints a cursor. A
process-wide and file-backed lease prevents concurrent sync passes for a replica;
ordinary local editing continues between short database transactions.

## Run the samples

The server and both clients use the same Inventory and Quote aggregate handlers.
Quote prices remain agreed historical values. The console client and Avalonia client
can create either domain offline.

Create test signing keys outside source control:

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

In another terminal with the client environment variables set:

```sh
dotnet run --project samples/ZachMatcham.Sink.Sample.Inventory -- /tmp/sink-device-a --add --offline
dotnet run --project samples/ZachMatcham.Sink.Sample.Inventory -- /tmp/sink-device-a
dotnet run --project samples/ZachMatcham.Sink.Sample.Inventory -- /tmp/sink-device-b --quote
dotnet run --project samples/ZachMatcham.Sink.Sample.Avalonia
```

The single-token sample authentication is for development. Production hosts supply
their identity provider, revocation policy, TLS termination and trusted public keys.
All endpoints require authentication and authorise each requested scope. Blob stores
must be partitioned by scope, as demonstrated by the sample server.

See [architecture](docs/architecture.md), [protocol](docs/protocol.md),
[recovery](docs/failure-recovery.md), [bootstrap security](docs/bootstrap-security.md)
and [implementation and release checks](docs/implementation-status.md).

## Preview operating limits

Aggregate payloads are limited to 1 MiB before JSON/base64 encoding. Put larger
content in blobs. Each operation may reference up to 1,024 blobs and dependencies;
protocol text fields are limited to 1,024 characters. HTTP push automatically splits
requests at 250 operations or 4 MiB. Requests remain idempotent if a connection fails
between batches. Pull pages are bounded to 4 MiB, and HTTP responses are read with
a 64 MiB limit before deserialisation.

Snapshots are signed, bounded documents, intended for modest datasets. See the
[release checks](docs/implementation-status.md) for tested platforms and remaining
production qualification work.
