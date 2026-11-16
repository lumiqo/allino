# Persistent sticky sessions

Sticky sessions require SQL. Enable `sql.allow_migrate` once to create
`allino_sessions`, `allino_session_nodes`, and the job session columns. Existing
sticky cookies are incompatible with this version; clients must discard them.

## Contract

A `SessionRef` identifies a logical session, its owning node, its address hint,
and the runtime generation observed by a caller. SQL persists metadata only.
Browser tabs, LLM clients and other Go objects are never serialized or restored.

Set `session.node_id` to a stable, unique machine/worker identity. It defaults to
`ServerID()` and its persistent server ID file. One process may own a node ID.
A 30-second SQL lease, renewed every five seconds, prevents overlapping owners.
After an unclean restart, startup may need to be retried after that lease expires.
Failure to renew cancels the server and prevents subsequent session access.
Handlers must respect cancellation; an object already handed to application code
cannot be forcibly revoked by the framework.

A process restart or idle GC loses the runtime object. The next access increments
the generation atomically and starts with an empty object. Logical identity and
node assignment survive. The object is pinned for the duration of an invocation;
GC does not dispose it while a handler uses it. `Session.Expire <= 0` disables idle
GC. `SessionKeepAliver` may retain an idle object, and `SessionFinalizer` may close
it, but neither can restore an object after a crash. Initializers and finalizers
must not reenter session management while its lock is held.

Different requests/jobs may access the same object concurrently. Use
`WithSession` to serialize operations, or make the object thread safe. Node
placement is independent of job resource concurrency limits.

## Internal functions and jobs

Register a Function without `Path` to keep it off HTTP. Obtain and persist a
reference, bind it to the enqueueing runtime, then call the function:

```go
ref, err := r.NewSession("issue", nil)
if err != nil { return err }
// Save ref alongside the issue's durable state.
if err := r.BindSession(ref); err != nil { return err }
_, err = issueJob.Call(r, IssueInput{ /* stable issue/turn identity */ })
// A dispatch job returns JobPendingError until its result is available.
```

The function declares `SessionOption{Type: "sticky", Name: "issue"}` and a SQL
job mode such as `JOBMODE_DISPATCH`. Session references propagate to child SQL
jobs, retries and dependency wakeups. Dequeue only selects sessions owned by the
local node, leaving jobs for offline nodes queued. Session IDs scope cache and
deduplication keys; generations do not change keys, so a parent can find the same
child result after a reset. `JobOption.DetachedSession` explicitly opts a child
out of inheritance. Redis stream jobs must detach; they do not implement sticky
placement.

Before execution, the framework compares the saved generation with the current
one. The default is `SessionLostError` (matching `ErrSessionLost`), with no handler
execution. To accept a reset, supply:

```go
Session: allino.SessionOption{
    Type: "sticky",
    Name: "issue",
    OnLost: func(r *allino.Runtime, previous allino.SessionRef) error {
        current, _ := r.SessionReference()
        // Inspect durable application state; persist current if accepting.
        // Return an error if an interrupted operation is uncertain.
        _ = current
        return nil
    },
},
```

Acceptance is persisted into the running job under its lease before invoking its
handler. If a crash happens before that write, OnLost can run again: callbacks
must tolerate repeats. Each queued job independently acknowledges loss. A job
already waiting on children still checks its generation when it wakes up. A
closed session produces an explicit error rather than leaving its job unclaimable.

## HTTP routing

The encrypted cookie contains session ID, generation and node/address hints.
The receiving server first proxies to the hinted address. A local cache hit uses
no session metadata query. A cold owner reads SQL, validates ownership and
recreates the object if needed. A wrong destination returns a reserved
`X-Allino-Session-Mismatch` response *before* running the function; only then may
the gateway consult SQL and retry routing once. Successful responses refresh the
cookie with the current generation and address. Forwarded requests never forward
again, and targets must match `ProxyableHosts` or `ProxyableHostsRegex`.

A failed connection establishment also permits SQL lookup and rerouting. Other
transport errors are ambiguous and are never replayed, even for GET. They do not
clear the cookie or relocate the session. An unavailable node stays unavailable
until operators intervene. Incoming `X-Allino-Sticky` and outgoing
`X-Allino-Session-Mismatch` are reserved routing headers.

`OnLost` applies to HTTP too. A loss is not silently accepted or hidden by a new
cookie. Requests must handle the returned error or provide a suitable reset
callback. Expired/invalid tokens require a fresh session; they do not silently
replay an interrupted operation.

## Close and manual relocation

`CloseSession(ref)` explicitly closes a logical session. Active sessions cannot
be closed; successful close prevents future execution and creation of a replacement
under the same ID. Persisted closed sessions remain as tombstones.

There is no automatic relocation or failover. Before changing ownership, stop the
old process and confirm its external operations have stopped. Wait for its node
lease to expire. Update the session's `node_id` and `node_ip`, and update queued
jobs' `session_node` and serialized `session_context` placement fields. Preserve
the generation: cold access on the new node increments it and reports loss. Never
edit running/leased jobs, and ensure a child-waiting graph is quiescent before
moving its jobs. Existing cookies discover the new destination through mismatch
routing; a refused connection also triggers SQL lookup. A timeout after connecting is
ambiguous and is returned without replay. DB changes alone do not
invalidate an old owner's hot cache.

## Worker integration and remaining database work

For lumiqo-worker, use one logical session per issue, spanning all turns. OnLost
must reload issue state and inspect `Uncertain`/phase; it must not clear durable
Git progress or replay uncertain Codex operations. Codex's own on-disk session is
independent and may still be reusable after the allino object is lost.

This change provides the allino lifecycle and SQL job integration. It does not
migrate lumiqo-worker from standalone SQLQueue, nor make the existing job scheduler
PostgreSQL compatible. Session metadata SQL supports SQLite and PostgreSQL-style
placeholders; the scheduler still needs a separate dialect/locking migration
before PostgreSQL distributed deployment. Tests here exercise SQLite metadata and
SQL jobs; PostgreSQL session metadata has not been integration tested.
