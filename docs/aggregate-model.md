# Aggregate model

An aggregate is identified by a key made up of a type name (compared exactly,
including case) and a UUIDv7.

A create sends the full content with no base version. A replace or delete includes
the server version it was based on. Sink hashes the exact bytes it is given and never
reformats the content.

## Samples

The inventory items and quotes in `Sample.Shared` both use the same engine.

- An inventory item has a name and a quantity, which can't be negative.
- A quote has a customer, an agreed unit price, a quantity and the ID of the price
  version it was based on.

Changing a product's price doesn't change existing quotes. The host decides whether
to accept a quote created offline using an out-of-date price.

## Choosing what goes in an aggregate

Child records that must stay consistent with their parent belong in the same
aggregate. When a change to one aggregate relies on a change to another, declare a
dependency on that operation.

Sink rejects dependencies on unknown local operations, and dependencies that form a
loop. A dependent operation is only uploaded once the operation it relies on has been
confirmed by the server. If that operation is rejected, the dependent draft stays
blocked.

## Attachments

A blob reference never changes: it is a SHA-256 hash and a length. Store and verify
the blob locally before queuing the aggregate that refers to it. The server checks
that every referenced blob is present before accepting an operation, including any
blob references added by the server handler when it produces the final version.