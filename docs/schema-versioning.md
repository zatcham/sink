# Schema versions

Sink uses four separate version numbers:

- **Protocol version**: the version of the sync protocol itself.
- **Payload schema version**: the format of an aggregate's content.
- **Application database schema version**: the layout of the application's own local
  tables.
- **Aggregate version**: the number the server assigns to each committed change to an
  aggregate.

Sync won't start unless the client can read every payload version the server might
send. The engine also checks the payload version of each incoming change before
applying it.

## Upgrading payloads

`PayloadUpcaster` applies a fixed, predictable chain of upgrades for one aggregate
type, each step moving to a higher version. The PostgreSQL adapter upgrades older
proposals it accepts to the current schema before passing them to the application's
handler. A missing upgrade step, or an attempt to convert to an older version, fails
safely.

Keep test fixtures of historical payloads and compare them against the exact output
bytes you expect. The customer fixture test shows how.

## Application migrations

`SqliteReplica.MigrateApplicationAsync` runs numbered application migrations in
order, each one once, in the same transaction as the record that it has run. If a
migration throws an exception, both are rolled back. Don't change Sink's own tables
in an application migration.

## Sink's internal schema

The SQLite adapter upgrades its own internal schema from version 1 to version 2
within a transaction. The upgrade adds a timestamp recording when each operation was
queued, for diagnostics; the operations themselves are unchanged. Unknown schema
versions are rejected. For operations queued before the upgrade, their original age
isn't known.

No migration deletes, resets or silently re-queues pending operations.