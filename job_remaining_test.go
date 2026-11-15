package allino

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

func TestStreamFailureDoesNotACK(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := managerTestServer(ctx, 1, &Option{})
	s.jobManager = newJobManager()
	s.jobManager.Init(s)
	failure := errors.New("handler failed")
	c := &callRedisStrategy{server: s, streamTypes: map[string]*RedisStreamType{"a": {listener: func(context.Context, string, redis.XMessage) error { return failure }}}}
	acked := false
	if err := c.Received(ctx, "a", redis.XMessage{ID: "1-0"}, func() { acked = true }); !errors.Is(err, failure) {
		t.Fatalf("error = %v", err)
	}
	if acked {
		t.Fatal("failed message acknowledged")
	}
}

func TestMakeStreamsPairs(t *testing.T) {
	types := map[string]*RedisStreamType{"a": {Stream: "a", ids: "11-0"}, "b": {Stream: "b", ids: "22-0"}, "c": {Stream: "c", ids: ">"}}
	for i := 0; i < 100; i++ {
		streams := makeStreams(types)
		for j := 0; j < 3; j++ {
			if streams[j+3] != types[streams[j]].ids {
				t.Fatal(streams)
			}
		}
	}
}

func TestWaitForJobIgnoresUnrelatedJobs(t *testing.T) {
	c := newLeaseTestStrategy(t)
	enqueueLeaseTest(t, c, "unrelated")
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := newJobManager().WaitForJob(ctx, c, "finished", nil); err != nil {
		t.Fatal(err)
	}
}

func TestTypedHandleWithPathCopiesFunction(t *testing.T) {
	fn := NewTypedAPI("/original", func(*Runtime, struct{}) (string, error) { return "ok", nil })
	s := &Server{Config: &Config{}, Fiber: fiber.New(), Logger: zap.NewNop()}
	s.TypedHandleWithPath("/first", fn)
	s.TypedHandleWithPath("/second", fn)
	if fn.Options().Path != "/original" {
		t.Fatal("original mutated")
	}
	if len(s.FunctionCache) != 2 || s.FunctionCache[0].Options().Path != "/first" || s.FunctionCache[1].Options().Path != "/second" {
		t.Fatal("copied paths not registered")
	}
	for _, path := range []string{"/first", "/second"} {
		found := false
		for _, route := range s.Fiber.GetRoutes() {
			if route.Path == path && route.Method == "GET" {
				found = true
			}
		}
		if !found {
			t.Fatalf("missing route %s", path)
		}
	}
}

func TestWaitForJobTreeAndCancellation(t *testing.T) {
	c := newLeaseTestStrategy(t)
	ctx := context.Background()
	for _, entry := range []struct {
		key, root string
		status    int
	}{{"root", "", statusDone}, {"child", "root", statusQueued}, {"other", "", statusQueued}} {
		if ok, err := c.Enqueue(ctx, "test", &JobMeta{Status: entry.status, RootID: entry.root}, entry.key, []byte(`{}`), 0); err != nil || !ok {
			t.Fatalf("enqueue: %v %v", ok, err)
		}
	}
	timeout, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
	defer cancel()
	var observedTotal int
	if err := newJobManager().WaitForJob(timeout, c, "root", func(_, _, total int) { observedTotal = total }); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	if observedTotal != 2 {
		t.Fatalf("total=%d", observedTotal)
	}
	if _, err := c.db.Exec("UPDATE executions SET status=? WHERE key='child'", statusError); err != nil {
		t.Fatal(err)
	}
	if err := newJobManager().WaitForJob(ctx, c, "root", func(done, failed, total int) {
		if done != 1 || failed != 1 || total != 2 {
			t.Errorf("progress=%d %d %d", done, failed, total)
		}
	}); err != nil {
		t.Fatal(err)
	}
	cancelled, stop := context.WithCancel(ctx)
	stop()
	if err := newJobManager().WaitForJob(cancelled, c, "root", nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
