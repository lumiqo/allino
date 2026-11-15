# Redis stream delivery

Each ServerID has its own consumer group and stable consumer name. FANOUT starts
at the current end when first creating that group; existing groups resume their
position. REPLAY replays the retained startup snapshot on first use by that
consumer, then consumes new entries. REPLAYALL replays the retained startup
snapshot on every start and resets the group to that snapshot's end only after
successful replay. Snapshot replay is bounded by the captured last ID, including
when entries are trimmed while replaying. Replay failures abort startup and do
not advance/reset the group. Successful replay advances progress callbacks;
failed entries do not count as completed. REPLAY creates its new group at the
snapshot end to avoid delivering the same startup snapshot immediately again.

Live deliveries are ACKed only after successful handler execution. System errors,
application errors, malformed inputs and failed version upgrades remain pending.
ACK failures are logged and also leave a pending delivery. Pending entries for
the stable consumer are scanned periodically, advancing past failures so a
poison message cannot hide later entries. New messages are read between scans.
Restart with the same ServerID/group/consumer names recovers that consumer's
pending work. This does not claim entries belonging to a different configured
consumer; changing identity names requires operational recovery of the old PEL.
Retries continue without a retry limit or dead-letter policy.

Cancellation is passed to Runtime.Context(). Cancellation or shutdown before
completion leaves work pending; ACK uses the force-shutdown context. Handlers
that ignore cancellation cannot be forcibly stopped. An ACK failure, a crash
between side effects and ACK, and replay can all cause duplicate execution.
Delivery is not exactly-once; external side effects must tolerate duplicates.
StreamTTL intentionally removes old payloads. Pending entries whose payload was
trimmed are ACKed for PEL cleanup and cannot be executed again. TTL retention
therefore bounds recovery; it is not durable storage for expired messages.

When major/minor input versions differ, OnInputUpgrade must exist and return
true with JSON-encodable input. Otherwise execution fails and no ACK is sent.
Successful upgrade passes the new version to the invoker so it is not upgraded
twice. Patch-only differences use the original input.

WaitForJob waits for the specified job plus rows with that root ID. Passing an
empty ID retains the global wait. Completion means no queued/leased entries
remain, including delayed/requeued children. Persisted error statuses are reflected in the
progress callback rather than returned as execution errors. Storage errors and
context cancellation/deadlines are returned. Progress counts are scoped to the
same target and are reported immediately and on subsequent polls; completion
no longer depends on unrelated workers becoming idle.
