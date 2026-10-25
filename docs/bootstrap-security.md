# Bootstrap and local security

## Snapshots

A new device, or one that has fallen too far behind, starts from a snapshot. This is
called bootstrapping.

The snapshot is exported while the scope's publication lock is held. It contains the
current aggregates, a cursor and the IDs of accepted operations. The list of IDs lets
a device work out whether an upload it wasn't sure about actually succeeded, even if
the matching change has since been removed from the server's log.

The sample now uses a signed archive manifest. It identifies the authorised scope,
snapshot cursor, immutable ZIP parts, and the SHA-256 hash and length of every part
and member. The manifest signature uses RSA-PSS with SHA-256 and expires after 24
hours. Clients verify it using separately provisioned trusted keys.

Parts contain aggregate records across types, accepted operation IDs, and referenced
attachments. They are published as content-addressed blobs before the manifest is
returned. Authenticated HTTP Range requests read those fixed bytes; strong ETags
identify the content hash. A client saves the manifest and partial files before
installation, so a restarted process resumes the same artifact even when the server
has subsequently changed. A consumed bootstrap manifest is retired so a future
bootstrap gets a current snapshot.

ZIP member names are checked against the signed manifest. The importer never
extracts arbitrary filesystem paths: it reads bounded record entries and publishes
attachment streams through the hash-verifying blob store. Unexpected or duplicate
entries, symlinks, altered content, and oversized expanded data are rejected. No
snapshot state or cursor is installed until all parts and required attachments have
been verified. Part downloads and attachment caching may survive an aborted import.

The legacy signed-JSON bootstrap endpoint and `HttpBootstrapSource` remain available
for existing integrations (96 MiB HTTP / 64 MiB verified-content limits). New hosts
should enable `ArchiveBundlePublisher` and clients should use `HttpArchiveTransfer`.
See [bulk downloads](bulk-downloads.md) for wiring, bounds and retention requirements.

The import runs in a single local transaction. If a projector fails, the previous
sync progress and pending work are kept. A snapshot can't move a device backwards
within the same epoch (an epoch only changes when the server's history is reset).

## Access control

Every HTTP route requires authentication and checks, on each request, that the caller
may access the requested scope. Use TLS for anything other than local development.

The sample keeps blobs separate for each scope and serves snapshots through an
authenticated proxy; it has no public download links. The host is responsible for
enrolling devices and issuing and revoking their credentials. Data already stored on
a device that can't be reached can't be wiped remotely.

## Attachments

`LocalBlobStore` checks the SHA-256 hash as each file is written, and only makes the
file available once it is complete.

`EncryptedBlobStore` can optionally encrypt blobs with AES-256-GCM, using a random
nonce and the blob's hash as authenticated data. Keys must come from the operating
system's credential store, managed by the host, never from the replica database.
Unencrypted content is never written to temporary files. Because each blob is held in
memory while it is encrypted, there is a configurable size limit, 32 MiB by default.
The standard blob store can stream larger files; large encrypted files will need a
provider that encrypts in chunks.

## Encrypting the local database

By default, SQLite uses the bundled provider, which is not encrypted. To use
SQLCipher, the host must install and initialise a compatible native provider before
creating the replica, pass `initialiseNativeProvider: false` and supply a connection
string that includes the key. Checking the provider is compatible and planning for
key recovery are the responsibility of whoever deploys the application. Use operating
system disk encryption where it is needed: signed snapshots don't encrypt data stored
on the device.