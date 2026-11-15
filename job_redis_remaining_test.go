package allino

import (
	"context"
	"errors"
	"net"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

type streamTestHook struct {
	process func(context.Context, redis.Cmder) error
}

func (h streamTestHook) DialHook(next redis.DialHook) redis.DialHook {
	return func(ctx context.Context, network, addr string) (net.Conn, error) { return next(ctx, network, addr) }
}
func (h streamTestHook) ProcessHook(redis.ProcessHook) redis.ProcessHook { return h.process }
func (h streamTestHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func TestStreamInputUpgrade(t *testing.T) {
	for _, tc := range []struct {
		name, version string
		upgrade       func(string, time.Time, []byte) (bool, any)
		want          string
		fail          bool
	}{
		{name: "same", version: "2.0.0", want: `{"old":true}`},
		{name: "patch", version: "2.0.1", want: `{"old":true}`},
		{name: "missing", version: "1.0.0", fail: true},
		{name: "declined", version: "1.0.0", upgrade: func(string, time.Time, []byte) (bool, any) { return false, nil }, fail: true},
		{name: "marshal error", version: "1.0.0", upgrade: func(string, time.Time, []byte) (bool, any) { return true, make(chan int) }, fail: true},
		{name: "upgraded", version: "1.0.0", upgrade: func(string, time.Time, []byte) (bool, any) { return true, map[string]bool{"new": true} }, want: `{"new":true}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			opt := &Option{Name: "test", Version: "2.0.0", JobMode: JOBMODE_FANOUT, Job: JobOption{OnInputUpgrade: tc.upgrade}}
			called := false
			opt.invoker = func(r *Runtime, _ string, version string, in []byte, _ bool, _ func(any) error) (string, []byte, []byte, error) {
				called = true
				if string(in) != tc.want {
					t.Errorf("input=%s", in)
				}
				if tc.upgrade != nil && version != "2.0.0" {
					t.Errorf("version=%s", version)
				}
				if r.Context() != ctx {
					t.Error("context not propagated")
				}
				return "", nil, nil, nil
			}
			s := managerTestServer(ctx, 1, opt)
			s.Config.Session.serverid = "stream-test"
			s.Redis = redis.NewClient(&redis.Options{Addr: "unused"})
			defer s.Redis.Close()
			if err := callRedisInit(s, opt); err != nil {
				t.Fatal(err)
			}
			err := s.callRedisStrategy.streamTypes["test"].listener(ctx, "1-0", redis.XMessage{Values: map[string]any{"input": `{"old":true}`, "version": tc.version}})
			if (err != nil) != tc.fail || called == tc.fail {
				t.Fatalf("called=%v err=%v", called, err)
			}
		})
	}
}

func TestStreamInvokerErrors(t *testing.T) {
	for _, application := range []bool{false, true} {
		t.Run(map[bool]string{false: "system", true: "application"}[application], func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			failure := errors.New("invoker failed")
			opt := &Option{Name: "test", JobMode: JOBMODE_FANOUT}
			opt.invoker = func(*Runtime, string, string, []byte, bool, func(any) error) (string, []byte, []byte, error) {
				if application {
					return "", nil, []byte(`"failed"`), nil
				}
				return "", nil, nil, failure
			}
			s := managerTestServer(ctx, 1, opt)
			s.Config.Session.serverid = "stream-test"
			s.Redis = redis.NewClient(&redis.Options{Addr: "unused"})
			defer s.Redis.Close()
			if err := callRedisInit(s, opt); err != nil {
				t.Fatal(err)
			}
			err := s.callRedisStrategy.streamTypes["test"].listener(ctx, "id", redis.XMessage{Values: map[string]any{"input": "{}", "version": "0.0.1"}})
			if err == nil || (!application && !errors.Is(err, failure)) {
				t.Fatal(err)
			}
		})
	}
}

func TestStreamPendingRecoveryAndACKFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := managerTestServer(ctx, 1, &Option{})
	s.jobManager = newJobManager()
	s.jobManager.Init(s)
	client := redis.NewClient(&redis.Options{Addr: "unused"})
	defer client.Close()
	s.Redis = client
	var attempts atomic.Int32
	var ackAttempts atomic.Int32
	done := make(chan struct{})
	var once sync.Once
	var pending = true // Simulates a delivery left in the stable consumer's PEL before restart.
	client.AddHook(streamTestHook{process: func(ctx context.Context, cmd redis.Cmder) error {
		switch cmd.Name() {
		case "xinfo":
			if info, ok := cmd.(*redis.XInfoStreamCmd); ok {
				info.SetVal(&redis.XInfoStream{LastGeneratedID: "1-0", Length: 1})
			} else {
				cmd.(*redis.XInfoConsumersCmd).SetVal([]redis.XInfoConsumer{{Name: "stable"}})
			}
		case "xgroup":
			if status, ok := cmd.(*redis.StatusCmd); ok {
				status.SetVal("OK")
			} else {
				cmd.(*redis.IntCmd).SetVal(1)
			}
		case "xreadgroup":
			args := cmd.Args()
			isPending := args[len(args)-1] != ">"
			if isPending && pending && args[len(args)-1] == "0" {
				cmd.(*redis.XStreamSliceCmd).SetVal([]redis.XStream{{Stream: "test", Messages: []redis.XMessage{{ID: "1-0", Values: map[string]any{"input": "{}"}}}}})
			} else {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(5 * time.Millisecond):
				}
				cmd.(*redis.XStreamSliceCmd).SetVal(nil)
			}
		case "xack":
			if ackAttempts.Add(1) == 1 {
				return errors.New("ACK unavailable")
			}
			pending = false
			cmd.(*redis.IntCmd).SetVal(1)
			once.Do(func() { close(done) })
		default:
			return errors.New("unexpected command: " + cmd.Name())
		}
		return nil
	}})

	c := &callRedisStrategy{server: s, group: "group", consumer: "stable", streamTypes: map[string]*RedisStreamType{"test": {Stream: "test", mode: JOBMODE_FANOUT, start: "$", ids: ">", listener: func(context.Context, string, redis.XMessage) error {
		if attempts.Add(1) == 1 {
			return errors.New("handler unavailable")
		}
		return nil
	}}}, streams: []string{"test", ">"}}

	if err := c.StartListen(ctx, ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("pending message not recovered")
	}
	cancel()
	if attempts.Load() != 3 || ackAttempts.Load() != 2 {
		t.Fatalf("attempts=%d ACKs=%d", attempts.Load(), ackAttempts.Load())
	}
}

func TestReplayFailureStopsCheckpoint(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := managerTestServer(ctx, 1, &Option{})
	s.jobManager = newJobManager()
	s.jobManager.Init(s)
	client := redis.NewClient(&redis.Options{Addr: "unused"})
	defer client.Close()
	s.Redis = client
	failure := errors.New("failed")
	client.AddHook(streamTestHook{process: func(_ context.Context, cmd redis.Cmder) error {
		if !reflect.DeepEqual(cmd.Args(), []any{"xrange", "test", "(0", "2-0", "count", int64(100)}) {
			t.Errorf("unexpected snapshot command: %v", cmd.Args())
		}
		cmd.(*redis.XMessageSliceCmd).SetVal([]redis.XMessage{{ID: "1-0"}, {ID: "2-0"}})
		return nil
	}})
	processed := 0
	c := &callRedisStrategy{server: s, streamTypes: map[string]*RedisStreamType{"test": {listener: func(context.Context, string, redis.XMessage) error { return failure }}}}
	if err := c.replayUntilLastID(ctx, "test", "0", "2-0", func() { processed++ }); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	if processed != 0 {
		t.Fatal("failed replay counted as completed")
	}
}

func TestStreamModeStartupSemantics(t *testing.T) {
	for _, mode := range []string{JOBMODE_FANOUT, JOBMODE_REPLAY, JOBMODE_REPLAYALL} {
		for _, existing := range []bool{false, true} {
			name := mode + map[bool]string{false: "/first", true: "/existing"}[existing]
			t.Run(name, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				s := managerTestServer(ctx, 1, &Option{})
				s.jobManager = newJobManager()
				s.jobManager.Init(s)
				client := redis.NewClient(&redis.Options{Addr: "unused"})
				defer client.Close()
				s.Redis = client
				replayed := 0
				position := ""
				destroyed := false
				client.AddHook(streamTestHook{process: func(ctx context.Context, cmd redis.Cmder) error {
					switch cmd.Name() {
					case "xinfo":
						if info, ok := cmd.(*redis.XInfoStreamCmd); ok {
							info.SetVal(&redis.XInfoStream{LastGeneratedID: "2-0", Length: 2})
						} else {
							consumers := []redis.XInfoConsumer{}
							if existing {
								consumers = append(consumers, redis.XInfoConsumer{Name: "stable"})
							}
							cmd.(*redis.XInfoConsumersCmd).SetVal(consumers)
						}
					case "xrange":
						if cmd.Args()[2] == "(0" {
							cmd.(*redis.XMessageSliceCmd).SetVal([]redis.XMessage{{ID: "1-0", Values: map[string]any{"input": "{}"}}, {ID: "2-0", Values: map[string]any{"input": "{}"}}})
						} else {
							cmd.(*redis.XMessageSliceCmd).SetVal(nil)
						}
					case "xgroup":
						if status, ok := cmd.(*redis.StatusCmd); ok {
							position = cmd.Args()[4].(string)
							status.SetVal("OK")
						} else {
							destroyed = true
							cmd.(*redis.IntCmd).SetVal(1)
						}
					case "xreadgroup":
						<-ctx.Done()
						return ctx.Err()
					default:
						return errors.New("unexpected command: " + cmd.Name())
					}
					return nil
				}})
				start := "0"
				if mode == JOBMODE_FANOUT {
					start = "$"
				}
				c := &callRedisStrategy{server: s, group: "g", consumer: "stable", streamTypes: map[string]*RedisStreamType{"test": {Stream: "test", mode: mode, start: start, ids: ">", listener: func(context.Context, string, redis.XMessage) error { replayed++; return nil }}}, streams: []string{"test", ">"}}
				if err := c.StartListen(ctx, ctx); err != nil {
					t.Fatal(err)
				}
				cancel()
				wantReplay := 0
				wantPosition := ""
				if mode == JOBMODE_REPLAYALL || (mode == JOBMODE_REPLAY && !existing) {
					wantReplay = 2
					wantPosition = "2-0"
				}
				if mode == JOBMODE_FANOUT && !existing {
					wantPosition = "$"
				}
				if replayed != wantReplay || position != wantPosition || destroyed != (mode == JOBMODE_REPLAYALL) {
					t.Fatalf("replayed=%d position=%q destroyed=%v", replayed, position, destroyed)
				}
			})
		}
	}
}

func TestStreamShutdownDoesNotACK(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	s := managerTestServer(ctx, 1, &Option{})
	s.jobManager = newJobManager()
	s.jobManager.Init(s)
	started := make(chan struct{})
	finished := make(chan struct{})
	c := &callRedisStrategy{server: s, streamTypes: map[string]*RedisStreamType{"test": {listener: func(ctx context.Context, _ string, _ redis.XMessage) error {
		close(started)
		<-ctx.Done()
		close(finished)
		return nil
	}}}}
	var acked atomic.Bool
	result := make(chan error, 1)
	go func() { result <- c.Received(ctx, "test", redis.XMessage{ID: "1-0"}, func() { acked.Store(true) }) }()
	<-started
	cancel()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	<-finished
	if acked.Load() {
		t.Fatal("shutdown message acknowledged")
	}
}
