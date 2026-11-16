# Standalone SQLite job queue

`SQLQueue` is the public adapter for applications that own their database and
worker loop and do not need an allino HTTP server, Runtime or handler registry.
It uses the existing SQL scheduler, resource limits, retry accounting and lease
fencing. No separate scheduler implementation or source patch is required.

```go
type Request struct {
    Repository string `json:"repository"`
}

func (r Request) ResourceKey() string { return "repo:" + r.Repository }

// db is a caller-owned *sql.DB using a registered SQLite driver.
queue, err := allino.NewSQLQueue(ctx, db, "implementation", time.Minute, 2)
if err != nil {
    return err
}
_, err = queue.Enqueue(ctx, "unique-job-id", Request{Repository: "owner/repo"},
    allino.JobOption{MaxConcurrentPerResource: 1})
if err != nil {
    return err
}
task, err := queue.Claim(ctx)
if errors.Is(err, allino.ErrJobNotFound) {
    return nil // No eligible work. Schedule the next poll in the caller.
}
if err != nil {
    return err
}
// Run application work and heartbeat before the lease expires.
// err describes application failure; Complete's error describes persistence or
// lease failure. Heartbeats and shutdown cancellation belong to the caller.
return queue.Complete(ctx, task, result, applicationErr)
```

## Contract

- Construction validates the policy and initializes the existing SQLite schema.
  It does not start a server or background worker, and does not close the DB.
- `Enqueue` returns whether it inserted a job. Terminal rows are kept without a
  TTL, so the same key is deduplicated. Keys share the database namespace across
  handlers; use an application/handler prefix where necessary.
- Supported `JobOption` fields are `MinInterval`, `MaxConcurrentPerResource` and
  `Priority`. The input must implement `ResourceRequest` with a nonempty key.
  Concurrency must be positive and the interval nonnegative.
- Other options, including `Resources`, are rejected instead of ignored. Managed
  resource callbacks and Runtime cache/identity policies require their normal
  lifecycle and are not added by this adapter. Callers own input authorization.
- `Claim` performs the scheduler's lease acquisition and task Start operation.
  `ErrJobNotFound` also covers jobs currently excluded by resource limits.
- Use `task.HeartBeat`, `task.Requeue` and the existing task lifecycle as needed.
  Retry and requeue semantics are those of the existing SQL scheduler.
- `Complete` accepts only tasks claimed by that queue instance. It serializes
  output and optional application error and uses the task's fenced completion.
  Permanent output/error records use `executions_results`, as in the existing
  nonvolatile scheduler path; terminal deduplication uses `executions`.
- `Reap` recovers expired leases with the configured retry limit. Lease expiry
  does not prove that an external process or side effect has stopped.
- `Recover` is explicit operator recovery for terminal/queued jobs in this
  handler. It refuses leased rows, including expired rows until Reap fences them.

`Complete` interprets a returned `JobPendingError` (including wrapped errors and
`errors.Join` containing only pending errors) as durable suspension instead of a
terminal application error. All specified children must terminate before the
parent is queued again. Ordinary failures take precedence over pending signals.

`Suspend(ctx, task, children...)` explicitly performs the same transition.
`Dependencies(ctx, key)` reports the current generation and child states.
Suspension releases the lease and execution capacity without consuming a retry.
Children must be durable queued SQL jobs without a TTL in the same database.
Referenced outcomes remain pinned until the parent terminates; refresh, deletion
and administrative recovery of pinned children are rejected. Administrative
operations on a waiting parent are also rejected.

See [job dependencies](JOB_DEPENDENCIES.md) for the complete contract and examples.
Applications still own checkpoints and cross-system reconciliation.

## Verification

`job_queue_test.go` uses the public API from an external Go package and a real
SQLite database. It covers priority, resource capacity, terminal deduplication,
application errors, explicit recovery, foreign-task rejection, unsupported
options, and stale-lease fencing after reaping.

```sh
go test ./... -count=1
go test -race . -run '^TestSQLQueue' -count=1
```
