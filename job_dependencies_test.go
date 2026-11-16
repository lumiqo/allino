package allino

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-playground/validator/v10"
	"github.com/wh-kuromai/allino/internal/ema"
	"go.uber.org/zap"
	_ "modernc.org/sqlite"
)

func dependencyStatus(t *testing.T, c *callSQLStrategy, key string) int {
	t.Helper()
	var s int
	if err := c.db.QueryRow("SELECT status FROM executions WHERE key=?", key).Scan(&s); err != nil {
		t.Fatal(err)
	}
	return s
}
func completeDependency(t *testing.T, task *sqlJobTask, failure error) {
	t.Helper()
	out, errb, err := marshalOutputSet[string, error]("result:"+task.key, failure)
	if err == nil {
		err = task.Success(context.Background(), task.handler, task.meta, task.key, task.input, out, errb)
	}
	if err != nil {
		t.Fatal(err)
	}
}

func TestJobDependenciesQueueLifecycleAndRecovery(t *testing.T) {
	c := newLeaseTestStrategy(t)
	ctx := context.Background()
	q := &SQLQueue{strategy: c, handler: "test", lease: time.Minute}
	enqueueLeaseTest(t, c, "parent")
	parent := dequeueLeaseTest(t, c)
	enqueueLeaseTest(t, c, "a")
	a := dequeueLeaseTest(t, c)
	enqueueLeaseTest(t, c, "b")
	b := dequeueLeaseTest(t, c)
	pending := errors.Join(fmt.Errorf("wrapped: %w", NewJobPendingError("a", "a pending")), NewJobPendingError("b", "b pending"), NewJobPendingError("a", "duplicate"))
	if err := q.Complete(ctx, parent, "discard this", pending); err != nil {
		t.Fatal(err)
	}
	info, err := q.Dependencies(ctx, "parent")
	if err != nil || info.Status != "waiting" || info.Generation != 1 || len(info.Children) != 2 {
		t.Fatalf("%+v %v", info, err)
	}
	if err = parent.HeartBeat(ctx, time.Minute); !errors.Is(err, ErrJobLeaseLost) {
		t.Fatal(err)
	}
	for name, fn := range map[string]func() error{
		"delete":  func() error { return c.Free(ctx, "a") },
		"requeue": func() error { return c.requeue(ctx, "a", 0) },
		"recover": func() error { return q.Recover(ctx, "a") },
		"refresh": func() error {
			_, e := c.Enqueue(ctx, "test", &JobMeta{Version: "1.0.0", Status: statusQueued, refresh: true}, "a", nil, 0)
			return e
		},
		"sync completion": func() error { return c.Done(ctx, "test", a.meta, "a", nil, nil, nil) },
	} {
		if err = fn(); !errors.Is(err, ErrJobDependencyPinned) {
			t.Fatalf("%s: %v", name, err)
		}
	}
	if err = q.Recover(ctx, "parent"); !errors.Is(err, ErrJobWaiting) {
		t.Fatal(err)
	}
	completeDependency(t, a, nil)
	if dependencyStatus(t, c, "parent") != statusWaiting {
		t.Fatal("woke before all children finished")
	}
	completeDependency(t, b, errors.New("child failed"))
	if dependencyStatus(t, c, "parent") != statusQueued {
		t.Fatal("failure did not wake parent")
	}
	// A new queue/connection after the wakeup sees the durable parent and pins.
	db, err := sql.Open("sqlite", c.dbDSNForTest(t))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	reopened, err := NewSQLQueue(ctx, db, "test", time.Minute, 2)
	if err != nil {
		t.Fatal(err)
	}
	resumed, err := reopened.Claim(ctx)
	if err != nil || resumed.Key() != "parent" {
		t.Fatalf("resume %v %v", resumed, err)
	}
	var retries int
	if err = c.db.QueryRow("SELECT COALESCE(retry_count,0) FROM executions WHERE key='parent'").Scan(&retries); err != nil || retries != 0 {
		t.Fatalf("retry count %d %v", retries, err)
	}
	if err = parent.suspend(ctx, []string{"a"}); !errors.Is(err, ErrJobLeaseLost) {
		t.Fatal(err)
	}
	if err = reopened.Complete(ctx, resumed, "finished", nil); err != nil {
		t.Fatal(err)
	}
	if err = q.Recover(ctx, "a"); err != nil {
		t.Fatalf("pin not released: %v", err)
	}
	if _, err = q.Dependencies(ctx, "missing"); !errors.Is(err, ErrJobNotFound) {
		t.Fatal(err)
	}
}

func (c *callSQLStrategy) dbDSNForTest(t *testing.T) string {
	t.Helper()
	var seq int
	var name, file string
	if err := c.db.QueryRow("PRAGMA database_list").Scan(&seq, &name, &file); err != nil {
		t.Fatal(err)
	}
	return file + "?_pragma=busy_timeout(5000)"
}

func TestJobDependenciesRejectInvalidAndCycles(t *testing.T) {
	c := newLeaseTestStrategy(t)
	ctx := context.Background()
	enqueueLeaseTest(t, c, "p")
	p := dequeueLeaseTest(t, c)
	enqueueLeaseTest(t, c, "q")
	q := dequeueLeaseTest(t, c)
	ttl := time.Now().Add(time.Hour)
	if _, err := c.Enqueue(ctx, "test", &JobMeta{Status: statusQueued, TTL: &ttl}, "ttl", nil, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Enqueue(ctx, "test", &JobMeta{Status: statusLeased}, "sync", nil, 0); err != nil {
		t.Fatal(err)
	}
	for _, ids := range [][]string{nil, {""}, {"missing"}, {"p"}, {"ttl"}, {"sync"}, {"q", "missing"}} {
		if err := p.suspend(ctx, ids); !errors.Is(err, ErrJobDependencyInvalid) {
			t.Fatalf("%v: %v", ids, err)
		}
		if dependencyStatus(t, c, "p") != statusLeased {
			t.Fatal("failed registration mutated parent")
		}
	}
	if err := p.suspend(ctx, []string{"q"}); err != nil {
		t.Fatal(err)
	}
	if err := q.suspend(ctx, []string{"p"}); !errors.Is(err, ErrJobDependencyCycle) {
		t.Fatal(err)
	}
	completeDependency(t, q, ErrJobDependencyCycle)
	if dependencyStatus(t, c, "p") != statusQueued {
		t.Fatal("cycle failure did not unblock parent")
	}
}

func TestJobDependenciesReaperAndWaitGeneration(t *testing.T) {
	c := newLeaseTestStrategy(t)
	ctx := context.Background()
	c.maxretry = 1
	enqueueLeaseTest(t, c, "p")
	p := dequeueLeaseTest(t, c)
	enqueueLeaseTest(t, c, "a")
	a := dequeueLeaseTest(t, c)
	if err := p.suspend(ctx, []string{"a"}); err != nil {
		t.Fatal(err)
	}
	expireLeaseTest(t, c, "a")
	if err := c.Reaping(ctx); err != nil {
		t.Fatal(err)
	}
	if dependencyStatus(t, c, "p") != statusWaiting {
		t.Fatal("retry woke parent")
	}
	a = dequeueLeaseTest(t, c)
	expireLeaseTest(t, c, a.key)
	if err := c.Reaping(ctx); err != nil {
		t.Fatal(err)
	}
	if dependencyStatus(t, c, "p") != statusQueued {
		t.Fatal("final failure did not wake parent")
	}
	_, _, failure, err := c.Result(ctx, "a", false)
	if err != nil || !strings.Contains(string(failure), "max retries") {
		t.Fatalf("missing final result: %s %v", failure, err)
	}
	p = dequeueLeaseTest(t, c)
	enqueueLeaseTest(t, c, "b")
	b := dequeueLeaseTest(t, c)
	if err = p.suspend(ctx, []string{"b"}); err != nil {
		t.Fatal(err)
	}
	if err = c.Reaping(ctx); err != nil {
		t.Fatal(err)
	}
	if dependencyStatus(t, c, "p") != statusWaiting {
		t.Fatal("old terminal child woke a new generation")
	}
	info, err := c.dependencies(ctx, "p")
	if err != nil || info.Generation != 2 || len(info.Children) != 1 || info.Children[0].JobID != "b" {
		t.Fatalf("%+v %v", info, err)
	}
	completeDependency(t, b, nil)
	p = dequeueLeaseTest(t, c)
	completeDependency(t, p, nil)
}

func TestJobDependenciesCrossConnectionCompletionRace(t *testing.T) {
	path := filepath.Join(t.TempDir(), "shared.db")
	newStrategy := func() *callSQLStrategy {
		db, err := sql.Open("sqlite", path+"?_pragma=busy_timeout(1000)&_pragma=journal_mode(WAL)")
		if err != nil {
			t.Fatal(err)
		}
		db.SetMaxOpenConns(1)
		t.Cleanup(func() { db.Close() })
		c := &callSQLStrategy{db: db, maxretry: 2, logger: zap.NewNop()}
		if err = c.Init(context.Background(), true); err != nil {
			t.Fatal(err)
		}
		return c
	}
	c, d := newStrategy(), newStrategy()
	ctx := context.Background()
	for i := 0; i < 12; i++ {
		pkey, ckey := fmt.Sprintf("p%d", i), fmt.Sprintf("c%d", i)
		enqueueLeaseTest(t, c, pkey)
		p := dequeueLeaseTest(t, c)
		enqueueLeaseTest(t, c, ckey)
		child := dequeueLeaseTest(t, d)
		gate := make(chan struct{})
		errs := make(chan error, 2)
		go func() { <-gate; errs <- p.suspend(ctx, []string{ckey}) }()
		go func() {
			<-gate
			errs <- child.Success(ctx, child.handler, child.meta, child.key, child.input, []byte(`"done"`), nil)
		}()
		close(gate)
		for n := 0; n < 2; n++ {
			if err := <-errs; err != nil {
				t.Fatal(err)
			}
		}
		if dependencyStatus(t, c, pkey) != statusQueued {
			t.Fatal("lost completion")
		}
		p = dequeueLeaseTest(t, c)
		completeDependency(t, p, nil)
	}
}

func TestJobDependenciesPendingClassification(t *testing.T) {
	ordinary := errors.New("ordinary")
	pending := NewJobPendingError("child", "pending")
	for _, test := range []struct {
		err     error
		ids     int
		regular bool
	}{
		{nil, 0, false}, {pending, 1, false},
		{JobPendingError{JobID: "child"}, 1, false},
		{(*JobPendingError)(nil), 0, false}, {fmt.Errorf("wrapped: %w", pending), 1, false},
		{errors.Join(pending, NewJobPendingError("second", "second"), pending), 2, false},
		{fmt.Errorf("outer: %w", errors.Join(pending, ordinary)), 1, true},
	} {
		ids, err := splitJobPending(test.err)
		if len(ids) != test.ids || (err != nil) != test.regular {
			t.Fatalf("%v => %v %v", test.err, ids, err)
		}
		if test.regular && !errors.Is(err, ordinary) {
			t.Fatal("lost regular error identity")
		}
	}
}

type dependencyTestInput struct{ Value int }

func TestJobDependenciesRuntimeNestedAndAsync(t *testing.T) {
	for _, mode := range []string{JOBMODE_DISPATCH, JOBMODE_ASYNC} {
		t.Run(mode, func(t *testing.T) {
			c := newLeaseTestStrategy(t)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			oldLen := len(FunctionList)
			t.Cleanup(func() {
				for _, f := range FunctionList[oldLen:] {
					delete(handlerMarshalMap, f.Options().Name)
				}
				FunctionList = FunctionList[:oldLen]
			})
			var leafRuns, middleRuns, parentRuns atomic.Int32
			leaf := NewFunction(Option{Name: "dep-leaf-" + mode, Version: "1.0.0", JobMode: mode, RequireAuth: true, Job: JobOption{KeyScope: KeyScopeUser}}, func(r *Runtime, _ dependencyTestInput) (int, error) {
				uid, _, _, err := r.User()
				if err != nil || uid != "alice" {
					return 0, errors.New("child identity not restored")
				}
				leafRuns.Add(1)
				return 7, nil
			})
			middle := NewFunction(Option{Name: "dep-middle-" + mode, Version: "1.0.0", JobMode: mode, RequireAuth: true, Job: JobOption{KeyScope: KeyScopeUser}}, func(r *Runtime, input dependencyTestInput) (int, error) {
				middleRuns.Add(1)
				return leaf.Call(r, input)
			})
			parent := NewFunction(Option{Name: "dep-parent-" + mode, Version: "1.0.0", JobMode: JOBMODE_DISPATCH, RequireAuth: true, Job: JobOption{KeyScope: KeyScopeUser}}, func(r *Runtime, input dependencyTestInput) (int, error) {
				parentRuns.Add(1)
				// A regular internal helper must propagate pending to this job, not become a new job.
				helper := func() (int, error) { return middle.Call(r, input) }
				a, e1 := helper()
				b, e2 := leaf.Call(r, dependencyTestInput{Value: input.Value + 1})
				if err := errors.Join(e1, e2); err != nil {
					return 0, fmt.Errorf("waiting for both: %w", err)
				}
				return a + b, nil
			})
			sv := managerTestServer(ctx, 1, parent.Options())
			sv.SQL = c.db
			sv.Validator = validator.New()
			sv.callSQLStrategy = c
			sv.jobManager = newJobManager()
			sv.Config.JobConfig.IdleInterval = 2 * time.Millisecond
			for _, f := range []Function{leaf, middle, parent} {
				if err := callSQLInit(sv, f.Options()); err != nil {
					t.Fatal(err)
				}
			}
			caller := NewRuntime(sv, nil)
			caller.AssumeUser("alice", "Alice", false)
			_, err := parent.Call(caller, dependencyTestInput{Value: 1})
			var pending *JobPendingError
			if !errors.As(err, &pending) {
				t.Fatal(err)
			}
			// One execution slot for the entire three-level graph. Blocking the parent
			// instead of suspending it would deadlock this test.
			sv.jobManager.WorkerInit(c, sv)
			if err = sv.jobManager.WaitForJob(ctx, c, pending.JobID, nil); err != nil {
				t.Fatal(err)
			}
			_, out, failure, err := c.Result(ctx, pending.JobID, false)
			if err != nil || string(out) != "14" || failure != nil {
				t.Fatalf("result %s failure %s error %v", out, failure, err)
			}
			if leafRuns.Load() != 2 || middleRuns.Load() != 2 || parentRuns.Load() != 2 {
				t.Fatalf("runs leaf=%d middle=%d parent=%d", leafRuns.Load(), middleRuns.Load(), parentRuns.Load())
			}
		})
	}
}

func TestJobDependenciesSharedChildConcurrentFinalChildren(t *testing.T) {
	c := newLeaseTestStrategy(t)
	ctx := context.Background()
	enqueueLeaseTest(t, c, "p1")
	p1 := dequeueLeaseTest(t, c)
	enqueueLeaseTest(t, c, "p2")
	p2 := dequeueLeaseTest(t, c)
	enqueueLeaseTest(t, c, "a")
	a := dequeueLeaseTest(t, c)
	enqueueLeaseTest(t, c, "b")
	b := dequeueLeaseTest(t, c)
	for _, p := range []*sqlJobTask{p1, p2} {
		if err := p.suspend(ctx, []string{"a", "b"}); err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for _, child := range []*sqlJobTask{a, b} {
		wg.Add(1)
		go func(task *sqlJobTask) {
			defer wg.Done()
			errs <- task.Success(ctx, "test", task.meta, task.key, task.input, []byte(`"done"`), nil)
		}(child)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, key := range []string{"p1", "p2"} {
		if dependencyStatus(t, c, key) != statusQueued {
			t.Fatal("shared child failed to wake", key)
		}
	}
	for i := 0; i < 2; i++ {
		p := dequeueLeaseTest(t, c)
		completeDependency(t, p, nil)
	}
	if _, err := c.Dequeue(ctx, []string{"test"}, time.Minute, ema.NewEMACalculator(.3)); !errors.Is(err, ErrJobNotFound) {
		t.Fatal("parent queued twice", err)
	}
}

func TestJobDependenciesAlreadyCompleteAndRollback(t *testing.T) {
	c := newLeaseTestStrategy(t)
	ctx := context.Background()
	enqueueLeaseTest(t, c, "p")
	p := dequeueLeaseTest(t, c)
	enqueueLeaseTest(t, c, "a")
	a := dequeueLeaseTest(t, c)
	completeDependency(t, a, nil)
	if _, err := c.db.Exec(`CREATE TRIGGER fail_dependency BEFORE INSERT ON job_dependencies BEGIN SELECT RAISE(ABORT,'injected dependency write failure'); END`); err != nil {
		t.Fatal(err)
	}
	if err := p.suspend(ctx, []string{"a"}); err == nil {
		t.Fatal("injected failure ignored")
	}
	info, err := c.dependencies(ctx, "p")
	if err != nil || info.Status != "leased" || info.Generation != 0 || len(info.Children) != 0 {
		t.Fatalf("partial wait committed: %+v %v", info, err)
	}
	if _, err = c.db.Exec("DROP TRIGGER fail_dependency"); err != nil {
		t.Fatal(err)
	}
	if err = p.suspend(ctx, []string{"a"}); err != nil {
		t.Fatal(err)
	}
	if dependencyStatus(t, c, "p") != statusQueued {
		t.Fatal("already completed child lost")
	}
	p = dequeueLeaseTest(t, c)
	enqueueLeaseTest(t, c, "b")
	b := dequeueLeaseTest(t, c)
	if err = p.suspend(ctx, []string{"b"}); err != nil {
		t.Fatal(err)
	}
	if _, err = c.db.Exec(`CREATE TRIGGER fail_result BEFORE INSERT ON executions_results WHEN NEW.key='b' BEGIN SELECT RAISE(ABORT,'injected result failure'); END`); err != nil {
		t.Fatal(err)
	}
	if err = b.Success(ctx, b.handler, b.meta, b.key, b.input, []byte(`"done"`), nil); err == nil {
		t.Fatal("injected result failure ignored")
	}
	if dependencyStatus(t, c, "p") != statusWaiting || dependencyStatus(t, c, "b") != statusLeased {
		t.Fatal("completion or wakeup partially committed")
	}
	if _, err = c.db.Exec("DROP TRIGGER fail_result"); err != nil {
		t.Fatal(err)
	}
	completeDependency(t, b, nil)
	if dependencyStatus(t, c, "p") != statusQueued {
		t.Fatal("retry after rollback failed")
	}
}

func TestJobDependenciesRuntimeFailuresAndControl(t *testing.T) {
	for _, scenario := range []string{"child-failure", "refresh-failure", "mixed", "captured", "forged", "conflict", "ttl", "reauthorize"} {
		t.Run(scenario, func(t *testing.T) {
			c := newLeaseTestStrategy(t)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			oldLen := len(FunctionList)
			t.Cleanup(func() {
				for _, f := range FunctionList[oldLen:] {
					delete(handlerMarshalMap, f.Options().Name)
				}
				FunctionList = FunctionList[:oldLen]
			})
			var calls atomic.Int32
			childOpt := Option{Name: "failure-child-" + scenario, Version: "1.0.0", JobMode: JOBMODE_DISPATCH}
			if scenario == "ttl" {
				childOpt.Job.CacheExpire = time.Hour
			}
			child := NewFunction(childOpt, func(*Runtime, dependencyTestInput) (string, error) {
				if scenario == "child-failure" || scenario == "refresh-failure" {
					return "", errors.New("child application failure")
				}
				return "child success", nil
			})
			parentOpt := Option{Name: "failure-parent-" + scenario, Version: "1.0.0", JobMode: JOBMODE_DISPATCH}
			if scenario == "reauthorize" {
				parentOpt.Job.Reauthorize = func(*Runtime) error {
					if calls.Load() > 0 {
						return errors.New("identity revoked")
					}
					return nil
				}
			}
			parent := NewFunction(parentOpt, func(r *Runtime, in dependencyTestInput) (string, error) {
				calls.Add(1)
				var err error
				if scenario == "refresh-failure" && calls.Load() == 1 {
					_, err = child.CallRefresh(r, in)
				} else {
					_, err = child.Call(r, in)
				}
				switch scenario {
				case "captured":
					return "ignored pending intentionally", nil
				case "mixed":
					return "", errors.Join(err, errors.New("ordinary parent failure"))
				case "forged":
					return "", NewJobPendingError("not-called", "forged pending")
				case "conflict":
					r.MarkRequeue()
					return "", err
				case "child-failure", "refresh-failure":
					if err != nil {
						if _, regular := splitJobPending(err); regular != nil {
							return "handled child failure", nil
						}
					}
				}
				return "parent completed", err
			})
			sv := managerTestServer(ctx, 1, parent.Options())
			sv.SQL = c.db
			sv.Validator = validator.New()
			sv.callSQLStrategy = c
			sv.jobManager = newJobManager()
			for _, f := range []Function{child, parent} {
				if err := callSQLInit(sv, f.Options()); err != nil {
					t.Fatal(err)
				}
			}
			if scenario == "refresh-failure" {
				execution := &jobExecutionContext{r: NewRuntime(sv, nil), opt: child.Options(), input: dependencyTestInput{Value: 1}}
				if err := execution.MarshalCheck(); err != nil {
					t.Fatal(err)
				}
				if err := c.Done(ctx, child.Options().Name, execution.JobMeta(statusDone), execution.JobID(), execution.InputJSON(), []byte(`"old success"`), nil); err != nil {
					t.Fatal(err)
				}
			}
			_, err := parent.Call(NewRuntime(sv, nil), dependencyTestInput{Value: 1})
			var pending *JobPendingError
			if !errors.As(err, &pending) {
				t.Fatal(err)
			}
			// Deterministic execution order, no background poller.
			step := func() { sv.jobManager.pollAndRun(c, sv, NewBackoff(time.Millisecond, time.Millisecond)) }
			step()
			step()
			if scenario == "child-failure" || scenario == "refresh-failure" || scenario == "reauthorize" {
				step()
			}
			_, out, failure, err := c.Result(ctx, pending.JobID, false)
			if err != nil {
				t.Fatal(err)
			}
			switch scenario {
			case "child-failure", "refresh-failure":
				if string(out) != `"handled child failure"` || calls.Load() != 2 || failure != nil {
					t.Fatalf("%s %s calls=%d", out, failure, calls.Load())
				}
			case "captured":
				if failure != nil || calls.Load() != 1 {
					t.Fatalf("%s %s calls=%d", out, failure, calls.Load())
				}
			default:
				if len(failure) == 0 || dependencyStatus(t, c, pending.JobID) != statusError {
					t.Fatalf("failure not retained: %s %s", out, failure)
				}
				if scenario == "mixed" && (strings.Contains(string(failure), "job accepted") || !strings.Contains(string(failure), "ordinary parent failure")) {
					t.Fatal(string(failure))
				}
				if scenario == "reauthorize" && !strings.Contains(string(failure), "identity revoked") {
					t.Fatal(string(failure))
				}
				if scenario == "conflict" && !strings.Contains(string(failure), ErrJobControlConflict.Error()) {
					t.Fatal(string(failure))
				}
			}
		})
	}
}

func TestJobDependenciesMigrationAndResourceRelease(t *testing.T) {
	c := newLeaseTestStrategy(t)
	ctx := context.Background()
	if _, err := c.db.Exec("ALTER TABLE executions DROP COLUMN wait_generation"); err != nil {
		t.Fatal(err)
	}
	if err := c.Init(ctx, false); err == nil {
		t.Fatal("missing dependency migration accepted")
	}
	if err := c.Init(ctx, true); err != nil {
		t.Fatal(err)
	}
	if err := c.Init(ctx, false); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"p", "child"} {
		if _, err := c.Enqueue(ctx, "test", &JobMeta{Status: statusQueued, Version: "1.0.0", ResourceKey: "same", resourceMaxConcurrent: 1}, key, nil, 0); err != nil {
			t.Fatal(err)
		}
	}
	p := dequeueLeaseTest(t, c)
	if _, err := c.Dequeue(ctx, []string{"test"}, time.Minute, ema.NewEMACalculator(.3)); !errors.Is(err, ErrJobNotFound) {
		t.Fatal("parent resource capacity not enforced", err)
	}
	if err := p.suspend(ctx, []string{"child"}); err != nil {
		t.Fatal(err)
	}
	child := dequeueLeaseTest(t, c)
	completeDependency(t, child, nil)
	p = dequeueLeaseTest(t, c)
	completeDependency(t, p, nil)
}
