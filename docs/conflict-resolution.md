# Conflict resolution

## Operation states

`GetOperationsAsync` reports each operation as one of the following:

| State | Meaning |
|---|---|
| Pending | Queued locally, not yet sent |
| InFlight | Sent; the server's reply hasn't arrived |
| AcceptedAwaitingEcho | Accepted by the server; waiting to see it in a pull |
| Reconciled | Confirmed in a pull |
| Conflict | The server's version has moved on and the edit needs resolving |
| Rejected | Refused by the server |
| Blocked | Held back because an operation it depends on hasn't succeeded |

`GetConflictAsync` returns the original version the edit was based on, the local
proposal, the latest known server version and a fixed reason code.

When a change is rejected, or the server changes something that has a pending local
edit, the application's tables are rebuilt within a transaction. An unconfirmed local
change is never left looking as though the server had accepted it.

## Resolving a conflict

By default, the application resolves conflicts itself.

- `ResolveAsync` submits a new operation, with a new operation ID, based on the
  current shadow (the latest server version held locally).
- `ResolveWithAsync` calls your application's three-way merge strategy, checks the
  result is for the same aggregate, and submits it as a replacement. If the merge
  returns null, the draft is left as it was.

If something else changes between the merge being worked out and it being committed,
the local base check fails rather than silently overwriting the newer change.

## Dependent edits

If the server's confirmed version differs from the one a dependent edit was based on
(for example, because the server handler adjusted it), the dependent edit becomes a
conflict rather than silently replacing the server's version. If the confirmed
version is unchanged, a pending dependent edit that hasn't been sent yet is simply
moved onto the newly confirmed version before it is sent.

## Discarding drafts

Resolve or discard dependent drafts on the same aggregate starting with the most
recent. Discarding an unresolved outbox entry keeps its entry in the conflict history.
Drafts that depend on a different aggregate stay blocked until the application
resolves them. An in-flight request can't be discarded, because the server may
already have accepted it.