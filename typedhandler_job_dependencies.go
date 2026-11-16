package allino

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

// Dependency errors support errors.Is, including when wrapped with a job ID.
var (
	ErrJobDependencyInvalid = errors.New("invalid job dependency")
	ErrJobDependencyCycle   = errors.New("job dependency cycle")
	ErrJobDependencyPinned  = errors.New("job dependency result is pinned")
	ErrJobWaiting           = errors.New("job is waiting for children")
	ErrJobControlConflict   = errors.New("conflicting job control signals")
)

// JobDependency is one member of the current persistent wait set.
type JobDependency struct {
	JobID  string `json:"jobid"`
	Status string `json:"status"`
}

// JobWaitInfo describes a job and its current wait generation.
type JobWaitInfo struct {
	JobID      string          `json:"jobid"`
	Status     string          `json:"status"`
	Generation int64           `json:"generation"`
	Children   []JobDependency `json:"children"`
}

// splitJobPending walks every error branch. A regular failure wins over pending.
func splitJobPending(err error) ([]string, error) {
	ids := map[string]bool{}
	var walk func(error) (error, bool)
	walk = func(e error) (error, bool) {
		if e == nil {
			return nil, false
		}
		if p, ok := e.(*JobPendingError); ok {
			if p == nil {
				return nil, false
			}
			ids[p.JobID] = true
			return nil, true
		}
		if p, ok := e.(JobPendingError); ok {
			ids[p.JobID] = true
			return nil, true
		}
		if u, ok := e.(interface{ Unwrap() []error }); ok {
			var regular []error
			hadPending := false
			for _, child := range u.Unwrap() {
				n, pending := walk(child)
				hadPending = hadPending || pending
				if n != nil {
					regular = append(regular, n)
				}
			}
			if !hadPending {
				return e, false
			}
			return errors.Join(regular...), true
		}
		if u, ok := e.(interface{ Unwrap() error }); ok {
			child := u.Unwrap()
			if child == nil {
				return e, false
			}
			normal, pending := walk(child)
			if !pending {
				return e, false
			}
			if normal == nil {
				return nil, true
			}
			// Preserve the usual fmt.Errorf context without retaining pending branches.
			if prefix, ok := strings.CutSuffix(e.Error(), child.Error()); ok {
				return fmt.Errorf("%s%w", prefix, normal), true
			}
			return normal, true
		}
		return e, false
	}
	regular, _ := walk(err)
	out := make([]string, 0, len(ids))
	for id := range ids {
		out = append(out, id)
	}
	sort.Strings(out)
	return out, regular
}

type jobDependencyFrame struct {
	task   *sqlJobTask
	mu     sync.Mutex
	called map[string]bool
}

func (f *jobDependencyFrame) record(key string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.called[key] = true
}
func (f *jobDependencyFrame) validate(ids []string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, id := range ids {
		if !f.called[id] {
			return fmt.Errorf("%w: job %q was not called by this execution", ErrJobDependencyInvalid, id)
		}
	}
	return nil
}

func (c *callSQLStrategy) migrateJobDependencies(ctx context.Context, allow bool) error {
	for _, col := range []struct{ name, definition string }{
		{"wait_generation", "INTEGER NOT NULL DEFAULT 0"},
		{"dependency_capable", "INTEGER NOT NULL DEFAULT 0"},
	} {
		exists, err := c.executionColumnExists(ctx, col.name)
		if err != nil {
			return err
		}
		if !exists {
			if !allow {
				return fmt.Errorf("executions.%s is missing: enable sql.allow_migrate", col.name)
			}
			if _, err = c.db.ExecContext(ctx, "ALTER TABLE executions ADD COLUMN "+col.name+" "+col.definition); err != nil {
				if found, check := c.executionColumnExists(ctx, col.name); check != nil || !found {
					return err
				}
			}
			if col.name == "dependency_capable" {
				if _, err = c.db.ExecContext(ctx, "UPDATE executions SET dependency_capable=1 WHERE status=0 OR lease_token IS NOT NULL"); err != nil {
					return err
				}
			}
		}
	}
	if allow {
		_, err := c.db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS job_dependencies (
   parent_key TEXT NOT NULL, wait_generation INTEGER NOT NULL, child_key TEXT NOT NULL,
   PRIMARY KEY(parent_key,wait_generation,child_key));
   CREATE INDEX IF NOT EXISTS idx_job_dependencies_child ON job_dependencies(child_key);
   CREATE TABLE IF NOT EXISTS job_dependency_lock (id INTEGER PRIMARY KEY);
   INSERT OR IGNORE INTO job_dependency_lock(id) VALUES(1);`)
		return err
	}
	for _, query := range []string{"SELECT parent_key,wait_generation,child_key FROM job_dependencies WHERE 1=0", "SELECT id FROM job_dependency_lock WHERE id=1"} {
		rows, err := c.db.QueryContext(ctx, query)
		if err != nil {
			return fmt.Errorf("job dependency schema missing: enable sql.allow_migrate: %w", err)
		}
		rows.Close()
	}
	var id int
	return c.db.QueryRowContext(ctx, "SELECT id FROM job_dependency_lock WHERE id=1").Scan(&id)
}

// The first statement is a write, even on SQLite's deferred transactions. No
// dependency state may be read before this cross-connection serialization point.
func (c *callSQLStrategy) beginDependencyTx(ctx context.Context) (*sql.Tx, error) {
	deadline := time.Now().Add(5 * time.Second)
	for {
		tx, err := c.db.BeginTx(ctx, nil)
		if err != nil {
			return nil, err
		}
		result, err := tx.ExecContext(ctx, "UPDATE job_dependency_lock SET id=id WHERE id=1")
		if err == nil {
			n, e := result.RowsAffected()
			if e == nil && n == 1 {
				return tx, nil
			}
			if e != nil {
				err = e
			} else {
				err = errors.New("job dependency lock row missing")
			}
		}
		tx.Rollback()
		if !c.issqlite || (!strings.Contains(err.Error(), "SQLITE_BUSY") && !strings.Contains(err.Error(), "database is locked")) || time.Now().After(deadline) {
			return nil, err
		}
		if !waitJobContext(ctx, 5*time.Millisecond) {
			return nil, ctx.Err()
		}
	}
}

func checkDependencyMutation(ctx context.Context, tx *sql.Tx, key string) error {
	var n int
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM job_dependencies WHERE child_key=?", key).Scan(&n); err != nil {
		return err
	}
	if n > 0 {
		return fmt.Errorf("%w: %s", ErrJobDependencyPinned, key)
	}
	var status int
	err := tx.QueryRowContext(ctx, "SELECT status FROM executions WHERE key=?", key).Scan(&status)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if status == statusWaiting {
		return fmt.Errorf("%w: %s", ErrJobWaiting, key)
	}
	return nil
}

func (t *sqlJobTask) suspend(ctx context.Context, children []string) error {
	c := t.strategy
	if c.issqlite {
		c.mu.Lock()
		defer c.mu.Unlock()
	}
	if len(children) == 0 {
		return fmt.Errorf("%w: empty child set", ErrJobDependencyInvalid)
	}
	tx, err := c.beginDependencyTx(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	now := time.Now()
	var n int
	if err = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM executions WHERE key=? AND status=1 AND lease_token=? AND leased_until>?`, t.key, t.leaseToken, now).Scan(&n); err != nil {
		return err
	}
	if n != 1 || t.leaseToken == "" {
		return ErrJobLeaseLost
	}
	ids := map[string]bool{}
	for _, id := range children {
		if ids[id] {
			continue
		}
		ids[id] = true
		if id == "" || id == t.key {
			return fmt.Errorf("%w: %q", ErrJobDependencyInvalid, id)
		}
		var capable, status int
		var ttl sql.NullTime
		err = tx.QueryRowContext(ctx, "SELECT dependency_capable,status,ttl FROM executions WHERE key=?", id).Scan(&capable, &status, &ttl)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: unknown job %q", ErrJobDependencyInvalid, id)
		}
		if err != nil {
			return err
		}
		if capable == 0 || ttl.Valid {
			return fmt.Errorf("%w: job %q requires a durable queued SQL execution without TTL", ErrJobDependencyInvalid, id)
		}
		if status == statusDone || status == statusError {
			if err = tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM executions WHERE key=? AND status=? AND (output IS NOT NULL OR error IS NOT NULL)", id, status).Scan(&n); err != nil {
				return err
			}
			if n != 1 {
				return fmt.Errorf("%w: missing result for %q", ErrJobDependencyInvalid, id)
			}
		}
		err = tx.QueryRowContext(ctx, `WITH RECURSIVE reachable(key) AS (
   SELECT ? UNION SELECT d.child_key FROM job_dependencies d JOIN executions p ON p.key=d.parent_key
   JOIN reachable r ON r.key=d.parent_key WHERE p.status=4 AND d.wait_generation=p.wait_generation
  ) SELECT COUNT(*) FROM reachable WHERE key=?`, id, t.key).Scan(&n)
		if err != nil {
			return err
		}
		if n > 0 {
			return fmt.Errorf("%w: %s -> %s", ErrJobDependencyCycle, t.key, id)
		}
	}
	var generation int64
	now = time.Now() // Dependency validation may outlive the original lease.
	if err = tx.QueryRowContext(ctx, `UPDATE executions SET wait_generation=wait_generation+1,status=4,lease_token=NULL,leased_until=NULL,resource_started_at=NULL,updated_at=?
 WHERE key=? AND status=1 AND lease_token=? AND leased_until>? RETURNING wait_generation`, now, t.key, t.leaseToken, now).Scan(&generation); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrJobLeaseLost
		}
		return err
	}
	for id := range ids {
		if _, err = tx.ExecContext(ctx, "INSERT INTO job_dependencies(parent_key,wait_generation,child_key) VALUES(?,?,?)", t.key, generation, id); err != nil {
			return err
		}
	}
	if err = settleJobDependencies(ctx, tx, now); err != nil {
		return err
	}
	return tx.Commit()
}

// Called inside the same transaction as the child's terminal result. Checking
// all waiting parents also covers reaping multiple final failures in one batch.
func settleJobDependencies(ctx context.Context, tx *sql.Tx, now time.Time) error {
	if _, err := tx.ExecContext(ctx, `UPDATE executions SET status=0,run_at=?,updated_at=?
 WHERE status=4 AND NOT EXISTS (
 SELECT 1 FROM job_dependencies d LEFT JOIN executions c ON c.key=d.child_key
 WHERE d.parent_key=executions.key AND d.wait_generation=executions.wait_generation
 AND (c.key IS NULL OR c.status NOT IN (2,3)))`, now, now); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `DELETE FROM job_dependencies WHERE parent_key IN (SELECT key FROM executions WHERE status IN (2,3))`)
	return err
}

func (c *callSQLStrategy) dependencies(ctx context.Context, key string) (JobWaitInfo, error) {
	info := JobWaitInfo{JobID: key, Children: []JobDependency{}}
	tx, err := c.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return info, err
	}
	defer tx.Rollback()
	var status int
	err = tx.QueryRowContext(ctx, "SELECT status,wait_generation FROM executions WHERE key=?", key).Scan(&status, &info.Generation)
	if errors.Is(err, sql.ErrNoRows) {
		return info, ErrJobNotFound
	}
	if err != nil {
		return info, err
	}
	info.Status = jobStatusName(fmt.Sprint(status))
	rows, err := tx.QueryContext(ctx, `SELECT d.child_key,c.status FROM job_dependencies d JOIN executions c ON c.key=d.child_key
 WHERE d.parent_key=? AND d.wait_generation=? ORDER BY d.child_key`, key, info.Generation)
	if err != nil {
		return info, err
	}
	for rows.Next() {
		var d JobDependency
		var s int
		if err = rows.Scan(&d.JobID, &s); err != nil {
			rows.Close()
			return info, err
		}
		d.Status = jobStatusName(fmt.Sprint(s))
		info.Children = append(info.Children, d)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return info, err
	}
	return info, tx.Commit()
}
