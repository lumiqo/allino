# Execution identity and job keys

`Option.RequireAuth` requires an identity for HTTP, MCP, CLI, Job and Cron
invocations, including cache reads. Its zero value keeps anonymous execution
available. ACL requirements remain separate and are checked before submission,
cache reads and execution. Cron and CLI do not acquire credentials simply by
being server-side transports. `Option.CronServiceID` explicitly assigns a trusted
service ID to scheduled invocations; its zero value leaves Cron anonymous.
Trusted application code may use `AssumeUser` or
`AssumeService`; `PrincipalKind()` returns `anonymous`, `user` or `service`.
`AssumeUser` clears claims from any previously assumed identity.

SQL jobs and Redis messages carry a caller snapshot containing ID, display name,
writable flag, identity source/kind and the configured Casbin tenant claim
(default `tenant`). Raw JWTs, bearer tokens and arbitrary claims are never copied.
The existing nullable `user_context` column is reused; no migration is added.
Older jobs without a snapshot execute anonymously. Older snapshots without a
tenant cannot satisfy tenant ACLs. `User()`, `Claim()` and `ClaimUnmarshal()` work
with restored identity and the saved tenant; other original claims are absent.

A snapshot is not current authorization. The function's ACL is evaluated again
against the currently loaded Casbin policy. Applications requiring account
revocation checks, refreshed tenant membership or additional current claims must
configure `Job.Reauthorize func(*Runtime) error`. This runs before each SQL or
Redis execution (including replay), after snapshot restoration, with the
execution context. It can reject execution when current account or tenant membership no longer
matches the saved identity. Scoped SQL jobs also reject identity changes that
would select a different key namespace. SQL uses its existing failure transition; Redis
leaves the message pending. Database/stream write access remains a trust boundary.
Refreshing the Casbin policy itself remains the application's responsibility.

`Job.KeyScope` independently controls idempotency, deduplication and result cache
identity. Unset or `KeyScopeGlobal` preserves existing IDs byte for byte.
`KeyScopeTenant` requires an authenticated identity and a nonempty tenant claim.
`KeyScopeUser` requires a nonempty authenticated ID and includes principal kind,
ID and tenant (if present). Anonymous scoped calls fail before enqueueing. A
service can use a user scope with its explicit service ID. ResourceKey and
ManagedResource locking scopes are unchanged.

Set `KeyScopeUser` for personal results and `KeyScopeTenant` for deliberately
shared tenant results. Authentication or ACL configuration does not implicitly
change key scope. Legacy global keys remain global, so existing applications must
choose scopes explicitly before using a cache for personal data. Changing a
function's scope intentionally selects a new namespace: old global jobs/results
are retained, but are not fallback results for a scoped call. Call, CallRefresh
and CallCache use the same scope; JobResult rejects IDs from another scope and
rechecks configured ACLs using the stored input. Direct administrative JobStore
access remains trusted and is not an end-user authorization API.
