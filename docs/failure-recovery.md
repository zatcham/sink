# Failure recovery

| Where it fails | What happens |
|---|---|
| Before the local commit | Business edits, any reference number used and the outbox entry all roll back. |
| After the local commit | The queued operation is stored safely and will still be sent after a restart. |
| During a blob upload | The unfinished temporary file is discarded and the upload can start again. |
| During a blob download | The partial file is kept. The download resumes where it stopped, and the finished file's SHA-256 hash is checked. |
| After the server commits, before the reply arrives | Retrying the unchanged request returns the saved result, or the next pull recognises the server's copy of the change. |
| While applying incoming changes or saving progress | The whole local transaction rolls back. |
| After the server's change log has been compacted | The device's cursor is marked as expired and it must reload from a signed snapshot. Pending edits and drafts are kept. |
| While importing a snapshot | The whole import rolls back, leaving the previous local copy as it was. |
| The reply to a number request is lost | The request is stored, so retrying it returns the original block of numbers. |

## How this is tested

The fault tests kill real child processes around local commits. Integration tests
cover duplicate requests arriving at the same time, out-of-date versions, delayed
replies, compaction, scope isolation, partial downloads and devices reconnecting at
random after working offline. These are repeatable regression tests. They don't
prove that Sink survives every possible hardware or operating system failure.

## Triggering a sync

Call `SinkTriggerQueue.RequestSync()` after a local commit, when the network comes
back, when the app resumes and, optionally, when the server sends a notification.
`SinkBackgroundService` also syncs on start-up and at regular intervals.

Server notifications are only a prompt to sync; they don't carry any data. The host
is responsible for listening for network and resume events on each platform.
Cancelling stops any waiting and any HTTP or database work in progress, without
clearing pending operations.

## Monitoring

`SinkEngine.Activities` and the `ZachMatcham.Sink` meter can be connected to the
host's OpenTelemetry pipeline. The metrics include how long each sync pass takes, how
many operations are pending and for how long, how far a device is behind the server,
operation outcomes, and the number of bytes prepared and uploaded for blobs.

The SQLite package also provides `GetDiagnosticsAsync` for status screens. Status
events include the sync phase, result counts and exception type names, but never
business data, tokens or attachment contents.

## Cleaning up unused blobs

When deleting blobs that are no longer needed, the host must not clash with blobs
being published or with commits that add new references. It must also treat every
blob referenced by shadows, outbox entries and kept drafts as still in use. Don't
decide what to delete based only on what the server currently references while
devices still have offline work.

The PostgreSQL inbox is kept for its own retention period, separate from the change
log. This is deliberate.