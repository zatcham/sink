# Sink protocol v1

Sink replicates application-defined aggregates as opaque full post-images. The core has no package dependencies.
Storage, authorisation, networking and reconciliation are subsequent implementation phases; these contracts alone do not
provide a working replication system.

## Identity and wire format

`AggregateKey` is an ordinal, case-sensitive type name plus an RFC UUIDv7. Generate
new identities with `Guid.CreateVersion7()`. JSON UUIDs use canonical hyphenated
strings; SQLite BLOB adapters must use `Guid.ToByteArray(bigEndian: true)` and
`new Guid(bytes, bigEndian: true)` for canonical byte order. Operation IDs and scope
epochs must be non-empty UUIDs, but need not be UUIDv7.

Use `SinkJson` at protocol boundaries. It validates before serialisation and after
deserialisation. JSON uses camel-case property names, string enum names, base64
payload bytes and integer versions. Missing required constructor arguments, unknown
enums, invalid state and payload hash mismatches are rejected. Unknown fields are
ignored for additive compatibility. Optional result fields default to null.

Serialisation is deterministic for the same ordered inputs. It is not a general
JSON canonicalisation algorithm: array order is preserved and the payload is never
parsed or normalised. Payload hashes are lowercase SHA-256 over the exact payload
bytes. Future idempotency storage must digest the complete frozen operation,
including dependencies and blob references, rather than only its payload hash.
Callers must not mutate buffers or collections after enqueueing or transmission;
adapters must persist an owned snapshot before reporting a durable enqueue.

## Mutations and authoritative changes

Create has no base version. Replace and Delete require a positive authoritative
base version. Every payload schema version is positive. Live states carry non-empty
payload bytes. Deletes carry an empty payload, its SHA-256 hash and no blob
references. Blob references contain a lowercase SHA-256 digest and byte length.
Dependencies must be unique, non-empty and cannot refer to the operation itself.
Dependency existence and graph cycles are checked by the later processing layer.

A `SinkChange` contains the canonical post-image, authoritative aggregate version,
commit-safe scope sequence and originating operation ID. This ID lets a replica
match a later echo to an acknowledged operation. Tombstones remain versioned states.
An accepted result identifies the committed version and sequence but cannot advance
a pull cursor. Conflicts may include current authoritative state; rejected, blocked
and transient outcomes carry stable error codes without claiming a commit.

## Scopes, cursors and paging

Every request identifies the requested dataset. The server must authenticate and
authorise it against the principal on **every** request, including blobs and
bootstrap. An untrusted scope string is not permission. V1 assumes all authorised
members of a dataset receive the same view. A replica persists its scope alongside
its cursor, and never reuses a cursor in another scope.

A cursor is an epoch plus a non-negative sequence. Epochs change when history is
reset. Pages are strictly ordered, have unique increasing sequences, and end at
`NextCursor`. An empty page retains the request cursor and cannot claim more pages.
Use `ProtocolValidation.ValidatePage` to also check the request scope, epoch,
starting sequence, item limit and serialised byte budget. Use
`ProtocolValidation.ValidateResults` to match push responses to their requests. Sequence gaps are allowed, but the
server must
return every retained committed change after the requested cursor in order.

`MaxBytes` is the response wire-byte budget; the HTTP adapter must enforce it and
reject an oversized individual change explicitly rather than silently skipping it.
Only a successful local transaction applying the entire page may persist its cursor.
Transport receipt and push acknowledgements never checkpoint replication progress.

## Handshake and compatibility

`HandshakeNegotiator` supports protocol version 1. The caller supplies a scope it
has already authorised, a consistent high watermark and retention boundary, payload
schema ranges actually served, and capabilities. Capabilities are intersected and
sorted. There is no implicit downgrade or reverse upcast: the client must support
the entire range of payload schemas the server can send for each aggregate type.
Unsupported protocols or payloads fail with `NotSupportedException` before sync.

`OldestRetainedSequence` is the first available change (high watermark + 1 when the
log is empty). No cursor, a different epoch, a cursor ahead of the server, or one
older than oldest retained minus one requires bootstrap. The bootstrap flag does
not authorise discarding pending edits. Client application and database versions
are metadata for host policy, independent of protocol, payload and aggregate versions.

## Application extension points

Codecs interpret application payloads. Upcasters provide deterministic forward
schema transformations. Projectors receive the same connection and transaction as
the adapter and must not commit independently. Server operation handlers validate
business rules and return a canonical envelope inside the caller's transaction;
the server remains responsible for versions, inbox and change log atomicity.

Merge strategies receive original, local and remote state. The default preserves
the conflict for explicit resolution, including missing or deleted remote state.
Blob stores must verify the hash and length before atomic publication. The host
owns access control and the returned read stream; the caller owns input streams.

PR 002 implements local transactions, outbox, shadows and immutable pending bases.
PR 003 adds rejection recovery and dependency handling before server persistence.

## Preview size limits

Payloads are at most 1 MiB; larger content belongs in blobs. Blob-reference and
dependency lists each contain at most 1,024 entries, and textual protocol fields
at most 1,024 characters. These checks apply before local enqueue and to canonical
server state, so accepted aggregates fit within the default 4 MiB pull page.
HTTP push splits batches at 32 operations or 4 MiB, preserving dependency order
and leaving room for a full canonical aggregate in every conflict result.
Previously committed parts are safe to retry after a later part loses its response.
Blob uploads accept up to 256 MiB; the endpoint adjusts Kestrel's per-request limit.
Reverse proxies must also permit that size. Encrypted blob storage defaults to a
smaller 32 MiB bound because authenticated encryption currently buffers each blob.
