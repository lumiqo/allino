package allino

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"reflect"
	"time"

	"github.com/wh-kuromai/allino/internal/ema"
	"go.uber.org/zap"
)

// SQLQueue exposes the SQL scheduler without a Server, Runtime, handler registry
// or worker goroutines. The caller owns the SQLite database and task lifetimes.
// A key identifies one job within the scheduler database, not just this handler.
type SQLQueue struct {
	strategy *callSQLStrategy
	handler  string
	lease    time.Duration
}

// NewSQLQueue initializes the existing SQL scheduler schema in a caller-owned
// SQLite database. maxRetry bounds scheduler retries and expired-lease recovery.
func NewSQLQueue(ctx context.Context, db *sql.DB, handler string, lease time.Duration, maxRetry int) (*SQLQueue, error) {
	if db == nil || handler == "" || lease <= 0 || maxRetry < 0 {
		return nil, errors.New("queue requires a database, handler, positive lease and nonnegative retry limit")
	}
	if !isSQLite(db) {
		return nil, errors.New("standalone SQLQueue requires SQLite")
	}
	c := &callSQLStrategy{db: db, maxretry: maxRetry, logger: zap.NewNop()}
	c.lastDequeuedId.Store(-1)
	if err := c.Init(ctx, true); err != nil {
		return nil, err
	}
	return &SQLQueue{strategy: c, handler: handler, lease: lease}, nil
}

// Enqueue inserts a deduplicated job. MinInterval, MaxConcurrentPerResource and
// Priority are supported. Other JobOption fields are rejected explicitly: their
// Runtime/managed-resource lifecycle is not provided by this standalone API.
func (q *SQLQueue) Enqueue(ctx context.Context, key string, input ResourceRequest, opt JobOption) (bool, error) {
	if input == nil {
		return false, errors.New("queue input is required")
	}
	value := reflect.ValueOf(input)
	if value.Kind() == reflect.Pointer && value.IsNil() {
		return false, errors.New("queue input is required")
	}
	if key == "" || input.ResourceKey() == "" || opt.MaxConcurrentPerResource < 1 || opt.MinInterval < 0 {
		return false, errors.New("queue requires identity and valid bounded resource options")
	}
	unsupported := opt
	unsupported.MinInterval = 0
	unsupported.MaxConcurrentPerResource = 0
	unsupported.Priority = 0
	if !reflect.ValueOf(unsupported).IsZero() {
		return false, errors.New("standalone SQLQueue supports only MinInterval, MaxConcurrentPerResource and Priority")
	}
	b, err := json.Marshal(input)
	if err != nil {
		return false, err
	}
	meta := &JobMeta{Version: "1", Status: statusQueued, Priority: opt.Priority, ResourceKey: input.ResourceKey(), resourceMinInterval: opt.MinInterval, resourceMaxConcurrent: opt.MaxConcurrentPerResource}
	return q.strategy.Enqueue(ctx, q.handler, meta, key, b, 0)
}

// Claim leases and starts one runnable job. ErrJobNotFound means no eligible job
// exists. Tasks retain the scheduler's lease fencing for heartbeat and mutation.
func (q *SQLQueue) Claim(ctx context.Context) (JobTask, error) {
	task, err := q.strategy.Dequeue(ctx, []string{q.handler}, q.lease, ema.NewEMACalculator(0.3))
	if err != nil {
		return nil, err
	}
	if err = task.(*sqlJobTask).Start(ctx); err != nil {
		return nil, err
	}
	return task, nil
}

// Reap recovers expired leases using the scheduler's configured retry bound.
func (q *SQLQueue) Reap(ctx context.Context) error { return q.strategy.Reaping(ctx) }

// Complete stores a permanent terminal result for enqueue deduplication. An
// application failure is stored separately from serialization/lease errors.
func (q *SQLQueue) Complete(ctx context.Context, task JobTask, output any, failure error) error {
	owned, ok := task.(*sqlJobTask)
	if !ok || owned == nil || owned.strategy != q.strategy || owned.handler != q.handler {
		return errors.New("task does not belong to this SQLQueue")
	}
	ids, regular := splitJobPending(failure)
	if len(ids) > 0 && regular == nil {
		return owned.suspend(ctx, ids)
	}
	failure = regular
	b, err := json.Marshal(output)
	if err != nil {
		return err
	}
	var eb []byte
	if failure != nil {
		eb, err = json.Marshal(map[string]string{"message": failure.Error()})
		if err != nil {
			return err
		}
	}
	return task.Success(ctx, task.Handler(), task.Meta(), task.Key(), task.Input(), b, eb)
}

// Recover explicitly resets a terminal/queued job after operator inspection. It
// never takes over a leased row; expired leases must first be fenced by Reap.
func (q *SQLQueue) Recover(ctx context.Context, key string) error {
	if key == "" {
		return errors.New("job key is required")
	}
	c := q.strategy
	c.mu.Lock()
	defer c.mu.Unlock()
	tx, err := c.beginDependencyTx(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = checkDependencyMutation(ctx, tx, key); err != nil {
		return err
	}
	err = requireLeaseMutation(tx.ExecContext(ctx, `UPDATE executions SET status=0,run_at=?,retry_count=0,lease_token=NULL,leased_until=NULL,resource_started_at=NULL WHERE key=? AND handler=? AND status IN (0,2,3)`, time.Now(), key, q.handler))
	if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "DELETE FROM executions_results WHERE key=?", key); err != nil {
		return err
	}
	return tx.Commit()
}

// Suspend releases a leased task until all children reach a terminal result.
// Children may belong to another handler in the same scheduler database.
func (q *SQLQueue) Suspend(ctx context.Context, task JobTask, children ...string) error {
	owned, ok := task.(*sqlJobTask)
	if !ok || owned == nil || owned.strategy != q.strategy || owned.handler != q.handler {
		return errors.New("task does not belong to this SQLQueue")
	}
	return owned.suspend(ctx, children)
}

// Dependencies returns the current wait generation and child states.
func (q *SQLQueue) Dependencies(ctx context.Context, key string) (JobWaitInfo, error) {
	return q.strategy.dependencies(ctx, key)
}
