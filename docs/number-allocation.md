# Offline number allocation

Some records need a readable reference number, such as a quote number, even when they
are created offline. The optional numbering packages handle this by giving each device
its own block of numbers in advance.

## On the server

`PostgresNumberBlockIssuer.InitialiseAsync` sets up a numbered series, with an upper
limit, within a scope. `IssueAsync` locks the series, reserves a block that doesn't
overlap any other, and records the request ID.

Repeating an identical request returns the same block. Repeating it with a different
owner, series or count fails. The issuer runs on the server: check the user, the
scope and the registered device before calling it.

## On the device

Import trusted blocks with `SqliteNumberAllocator.ImportAsync`. Take a number with
`AllocateAsync` inside the **same** `SqliteUnitOfWork` that creates the record and
queues it. A stable allocation ID means a local retry won't use up a second number.
If the transaction rolls back, the number isn't used up either.

When a device runs out of numbers it raises a clear error. The host can keep the
record as a provisional draft without a number.

## Topping up

`NumberReplenisher` saves an allocation request ID before contacting the issuer, then
imports the new block and clears the request in one transaction. After a network
failure or restart, it retries with the same request. The point at which it tops up,
and the block size, can both be configured.

When the allocator runs on a client, supply a remote issuer that uses the host's own
authentication. The numbering packages don't add any routes or credentials to the
sync protocol.

## Limitations

- A device's ownership of its blocks is checked against its locally stored
  registration. If it re-registers with a new identity, it can't use its old blocks.
- While offline, an exact copy of a device's database and credentials can't be told
  apart from the original. Don't clone live replicas, and enforce uniqueness of the
  final business number on the server as well.
- Blocks are never reused.
- Numbers will have gaps, and across devices they won't be in date order.