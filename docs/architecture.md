# Sink protocol v1

Sink replicates aggregates defined by your application. Each change carries the
aggregate's complete new content, which Sink treats as opaque bytes. The core package
has no package dependencies and only defines the contracts described here. Storage,
authorisation, networking and reconciliation are provided by the other packages.

## Identity and wire format

An `AggregateKey` is a type name, compared exactly including case, plus a UUIDv7.
Create new IDs with `Guid.CreateVersion7()`. In JSON, UUIDs are written as standard
hyphenated strings. SQLite adapters that store UUIDs as BLOBs must use
`Guid.ToByteArray(bigEndian: true)` and `new Guid(bytes, bigEndian: true)` so the bytes
are in the standard order. Operation IDs and scope epochs must be non-empty UUIDs, but
don't need to be UUIDv7.

Use `SinkJson` wherever data enters or leaves the protocol. It validates data before
writing it and after reading it. The JSON uses camelCase property names, enum names as
strings, base64 for payload bytes and integers for versions. Missing required fields,
unknown enum values, invalid state and payloads whose hash doesn't match are all
rejected. Unknown fields are ignored, so fields can be added without breaking older
clients. Optional result fields default to null.

The same inputs, in the same order, always produce the same output. This is not a
general-purpose way of standardising JSON: array order is kept as given, and the
payload is never parsed or reformatted. Payload hashes are lowercase SHA-256 of the
exact payload bytes. Any future store used to detect duplicate requests must hash the
whole operation, including its dependencies and blob references, not just its payload
hash.

Callers must not change buffers or collections after queuing or sending them.
Adapters must save their own copy before reporting that an operation has been safely
queued.

## Operations and server changes

- A create has no base version. Replace and delete must give the positive server
  version they were based on.
- Payload schema versions are always positive.
- A live (not deleted) aggregate always has a non-empty payload.
- A delete has an empty payload, the SHA-256 hash of that empty payload and no blob
  references.
- A blob reference is a lowercase SHA-256 hash and a length in bytes.
- Dependencies must be unique and non-empty, and an operation can't depend on itself.
  Whether each dependency exists, and whether they form a loop, is checked later, when
  operations are processed.

A `SinkChange` holds the final stored content, the aggregate's server version, its
sequence number in the scope's change log (assigned in commit order) and the ID of the
operation that caused it. That ID lets a device recognise its own change when it comes
back in a later pull. Deletions are kept as versioned records, known as tombstones.

An accepted result gives the committed version and sequence number, but can't be used
to move the device's pull position forward. A conflict may include the current server
state. Rejected, blocked and temporary failures carry fixed error codes and don't
claim that anything was committed.

## Scopes, cursors and paging

Every request names the dataset (the scope) it is for. The server must authenticate
the caller and check they may access that scope on **every** request, including blob
downloads and bootstrap. A scope name sent by a client is not permission in itself.
Version 1 assumes that everyone with access to a dataset sees the same data. A device
stores its scope alongside its cursor, and never uses a cursor from one scope in
another.

A cursor is an epoch plus a sequence number of zero or more. The epoch changes when
the server's history is reset. Within a page, changes are in strict order with unique,
increasing sequence numbers, and the page ends at `NextCursor`. An empty page returns
the cursor it was given and can't say there are more pages to come.

Use `ProtocolValidation.ValidatePage` to check a page against the request's scope,
epoch, starting sequence, item limit and size limit. Use
`ProtocolValidation.ValidateResults` to match push responses to their requests.
Sequence numbers can have gaps, but the server must return every committed change it
still holds after the requested cursor, in order.

`MaxBytes` is the largest response allowed, measured as sent. The HTTP adapter must
enforce it, and must reject a single change that is too large with a clear error
rather than silently skipping it. A device may only save its new cursor in a
successful local transaction that applies the whole page. Simply receiving data, or
getting a reply to a push, never counts as sync progress.

## Handshake and compatibility

`HandshakeNegotiator` supports protocol version 1. The caller supplies:

- a scope it has already authorised
- a consistent high watermark (the latest sequence number) and retention boundary
- the payload schema version ranges it actually serves
- its capabilities.

The agreed capabilities are those both sides support, in sorted order. There is no
automatic fallback to an older version, and payloads are never converted back to an
older schema. For each aggregate type, the client must support every payload schema
version the server may send. If the protocol or payload versions aren't supported, a
`NotSupportedException` is thrown before sync starts.

`OldestRetainedSequence` is the first change still available (the high watermark plus
one if the log is empty). A device must bootstrap again if:

- it has no cursor
- its cursor has a different epoch
- its cursor is ahead of the server
- its cursor is older than the oldest retained sequence minus one.

Needing to bootstrap is never a reason to throw away pending edits. The client
application version and database version are information for the host's own
policies; they are separate from the protocol, payload and aggregate versions.

## Extension points for applications

- **Codecs** read and write application payloads.
- **Upcasters** upgrade payloads from older schema versions in a fixed, predictable
  way.
- **Projectors** update the application's own tables. They receive the adapter's
  connection and transaction, and must not commit separately.
- **Server operation handlers** check business rules and return the final content in
  the standard envelope, inside the caller's transaction. The server remains
  responsible for keeping versions, the inbox and the change log consistent.
- **Merge strategies** receive the original, local and server versions. The default
  leaves the conflict for the application to resolve, including when the server
  version is missing or deleted.
- **Blob stores** must check the hash and length before making a file available. The
  host controls access and owns the read stream it returns; the caller owns any input
  streams it passes in.

## Preview size limits

- Payloads can be up to 1 MiB. Larger content belongs in blobs.
- Each operation can have up to 1,024 blob references and 1,024 dependencies.
- Text fields in the protocol can be up to 1,024 characters.

These limits are checked before a local edit is queued, and on the server's stored
state, so an accepted aggregate always fits within the default 4 MiB pull page.

- HTTP push splits batches at 32 operations or 4 MiB, keeping dependencies in order.
  If a later part of a batch loses its reply, retrying the earlier parts that were
  already committed is safe.
- Blob uploads can be up to 256 MiB. The endpoint raises Kestrel's per-request limit
  to match, and any reverse proxy must allow the same size.
- Encrypted blob storage has a lower default limit of 32 MiB, because it currently
  holds each blob in memory while encrypting it.
Bulk bootstrap and attachment catch-up use [signed, resumable ZIP parts](bulk-downloads.md).
