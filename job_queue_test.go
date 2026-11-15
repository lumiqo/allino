package allino_test

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"

	allino "github.com/wh-kuromai/allino"
	_ "modernc.org/sqlite"
)

type queueRequest struct {
	Resource string
	Value    string
}

func (r queueRequest) ResourceKey() string { return r.Resource }
func newStandaloneQueue(t *testing.T, handler string) (*allino.SQLQueue, *sql.DB) {
	t.Helper()
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "queue.db"))
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { db.Close() })
	q, err := allino.NewSQLQueue(context.Background(), db, handler, time.Minute, 2)
	if err != nil {
		t.Fatal(err)
	}
	return q, db
}
func enqueueStandalone(t *testing.T, q *allino.SQLQueue, key, resource string, priority int) {
	t.Helper()
	ok, err := q.Enqueue(context.Background(), key, queueRequest{Resource: resource, Value: key}, allino.JobOption{MaxConcurrentPerResource: 1, Priority: priority})
	if err != nil || !ok {
		t.Fatalf("enqueue %s: %v %v", key, ok, err)
	}
}
func TestSQLQueueStandaloneLifecycle(t *testing.T) {
	ctx := context.Background()
	q, db := newStandaloneQueue(t, "standalone")
	enqueueStandalone(t, q, "low", "repo:shared", 1)
	enqueueStandalone(t, q, "high", "repo:shared", 10)
	task, err := q.Claim(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if task.Key() != "high" {
		t.Fatal("priority was ignored")
	}
	if _, err = q.Claim(ctx); !errors.Is(err, allino.ErrJobNotFound) {
		t.Fatalf("resource capacity ignored: %v", err)
	}
	if err = task.HeartBeat(ctx, time.Minute); err != nil {
		t.Fatal(err)
	}
	if err = q.Recover(ctx, "high"); err == nil {
		t.Fatal("recovered leased job")
	}
	if err = q.Complete(ctx, task, map[string]string{"result": "done"}, nil); err != nil {
		t.Fatal(err)
	}
	if err = task.HeartBeat(ctx, time.Minute); !errors.Is(err, allino.ErrJobLeaseLost) {
		t.Fatalf("stale lease accepted: %v", err)
	}
	ok, err := q.Enqueue(ctx, "high", queueRequest{Resource: "repo:shared"}, allino.JobOption{MaxConcurrentPerResource: 1})
	if err != nil || ok {
		t.Fatalf("terminal dedupe failed: %v %v", ok, err)
	}
	next, err := q.Claim(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if next.Key() != "low" {
		t.Fatal(next.Key())
	}
	if err = q.Complete(ctx, next, nil, errors.New("application failure")); err != nil {
		t.Fatal(err)
	}
	var result string
	if err = db.QueryRow("SELECT error FROM executions_results WHERE key='low'").Scan(&result); err != nil {
		t.Fatal(err)
	}
	if result != `{"message":"application failure"}` {
		t.Fatal(result)
	}
	if err = q.Recover(ctx, "high"); err != nil {
		t.Fatal(err)
	}
	again, err := q.Claim(ctx)
	if err != nil || again.Key() != "high" {
		t.Fatalf("recover: %v %v", again, err)
	}
	if err = q.Complete(ctx, again, nil, nil); err != nil {
		t.Fatal(err)
	}
}
func TestSQLQueueRejectsUnsupportedOptionsAndForeignTasks(t *testing.T) {
	ctx := context.Background()
	q, db := newStandaloneQueue(t, "one")
	for _, opt := range []allino.JobOption{
		{MaxConcurrentPerResource: 1, Resources: []*allino.JobResource{{Name: "gpu", Capacity: 1}}},
		{MaxConcurrentPerResource: 1, Async: true},
		{MaxConcurrentPerResource: 1, CacheExpire: time.Second},
		{MaxConcurrentPerResource: 1, MinInterval: -time.Second},
	} {
		if _, err := q.Enqueue(ctx, "invalid", queueRequest{Resource: "r"}, opt); err == nil {
			t.Fatal("unsupported option silently ignored")
		}
	}
	var nilInput *queueRequest
	if _, err := q.Enqueue(ctx, "nil", nilInput, allino.JobOption{MaxConcurrentPerResource: 1}); err == nil {
		t.Fatal("nil input accepted")
	}
	enqueueStandalone(t, q, "owned", "r", 0)
	task, err := q.Claim(ctx)
	if err != nil {
		t.Fatal(err)
	}
	other, err := allino.NewSQLQueue(ctx, db, "two", time.Minute, 2)
	if err != nil {
		t.Fatal(err)
	}
	if err = other.Complete(ctx, task, nil, nil); err == nil {
		t.Fatal("foreign task accepted")
	}
	if err = q.Complete(ctx, task, nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, err = allino.NewSQLQueue(ctx, nil, "nil", time.Minute, 2); err == nil {
		t.Fatal("nil db accepted")
	}
}
func TestSQLQueueReapFencesOldLease(t *testing.T) {
	ctx := context.Background()
	q, db := newStandaloneQueue(t, "reap")
	enqueueStandalone(t, q, "expired", "r", 0)
	old, err := q.Claim(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec("UPDATE executions SET leased_until=? WHERE key='expired'", time.Now().Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err = q.Reap(ctx); err != nil {
		t.Fatal(err)
	}
	if err = q.Complete(ctx, old, nil, nil); !errors.Is(err, allino.ErrJobLeaseLost) {
		t.Fatalf("old task completed: %v", err)
	}
	// Reaping may apply scheduler backoff; make the queued job eligible now.
	if _, err = db.Exec("UPDATE executions SET run_at=? WHERE key='expired'", time.Now().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	next, err := q.Claim(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = q.Complete(ctx, next, nil, nil); err != nil {
		t.Fatal(err)
	}
}
