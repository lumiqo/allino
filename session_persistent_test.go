package allino

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-playground/validator/v10"
	"github.com/gofiber/fiber/v2"
	"github.com/valyala/fasthttp"
	"github.com/wh-kuromai/allino/internal/ema"
	"go.uber.org/zap"
)

func persistentServer(t *testing.T, c *callSQLStrategy, node string) *Server {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	yes := true
	sv := &Server{Config: &Config{SQL: SQLConfig{Driver: "sqlite", AllowMigrate: &yes}, Session: SessionConfig{NodeID: node, NodeIP: node + ":80", Secret: "test-secret", Expire: time.Hour, StickeyCookie: CookieConfig{Name: "sticky", Path: "/", Expire: time.Hour}}}, SQL: c.db, Logger: zap.NewNop(), appctx: ctx, appcancel: cancel, Validator: validator.New()}
	sv.Config.Log.Silent = true
	sv.TimeWheel = (&TimeWheelConfig{Slot: 64, TickInterval: time.Millisecond}).setup(ctx)
	var err error
	sv.session, err = sv.Config.Session.setup(sv)
	if err != nil {
		t.Fatal(err)
	}
	return sv
}
func forgetSession(t *testing.T, sv *Server, ref SessionRef) {
	t.Helper()
	m := sv.session
	m.dequeueMu.Lock()
	defer m.dequeueMu.Unlock()
	if !m.mayDeleteSession(sv, ref.ID, m.sessionStore[ref.ID]) {
		t.Fatal("GC refused idle session")
	}
}
func TestPersistentSessionRestartAndLoss(t *testing.T) {
	c := newLeaseTestStrategy(t)
	sv := persistentServer(t, c, "one")
	r := NewRuntime(sv, nil)
	ref, err := r.NewSession("browser", nil)
	if err != nil {
		t.Fatal(err)
	}
	r.BindSession(ref)
	release, err := r.prepareFunctionSession(SessionOption{Type: "sticky", Name: "browser"})
	if err != nil {
		t.Fatal(err)
	}
	state, err := GetSession[struct{ Value int }](r)
	if err != nil {
		t.Fatal(err)
	}
	state.Value = 42
	if sv.session.mayDeleteSession(sv, ref.ID, sv.session.sessionStore[ref.ID]) {
		t.Fatal("deleted active session")
	}
	release()
	// A second process cannot take over a live node.
	other := &sessionManager{processID: "second"}
	if err = other.claimNode(sv); err == nil {
		t.Fatal("duplicate node accepted")
	}
	// Simulate process death and node lease expiration, preserving the SQL rows.
	sv.session.dequeueMu.Lock()
	sv.session.validUntil = time.Time{}
	sv.session.dequeueMu.Unlock()
	sv.appcancel()
	if _, err = c.db.Exec("UPDATE allino_session_nodes SET until_ms=0 WHERE node_id='one'"); err != nil {
		t.Fatal(err)
	}
	restarted := persistentServer(t, c, "one")
	fresh := NewRuntime(restarted, nil)
	fresh.BindSession(ref)
	_, err = fresh.prepareFunctionSession(SessionOption{Type: "sticky", Name: "browser"})
	var lost *SessionLostError
	if !errors.As(err, &lost) || lost.Previous.Generation != 1 || lost.Current.Generation != 2 {
		t.Fatalf("loss: %v", err)
	}
	calls := 0
	release, err = fresh.prepareFunctionSession(SessionOption{Type: "sticky", Name: "browser", OnLost: func(r *Runtime, old SessionRef) error { calls++; return nil }})
	if err != nil {
		t.Fatal(err)
	}
	reset, err := GetSession[struct{ Value int }](fresh)
	if err != nil || reset.Value != 0 || calls != 1 {
		t.Fatalf("state=%+v calls=%d err=%v", reset, calls, err)
	}
	current, _ := fresh.SessionReference()
	release()
	if err = fresh.CloseSession(current); err != nil {
		t.Fatal(err)
	}
	fresh.BindSession(current)
	if _, err = fresh.prepareFunctionSession(SessionOption{Type: "sticky", Name: "browser"}); !errors.Is(err, ErrSessionClosed) {
		t.Fatal(err)
	}
}

func TestPersistentSessionQueueAffinityAndAcceptance(t *testing.T) {
	c := newLeaseTestStrategy(t)
	sv := persistentServer(t, c, "one")
	r := NewRuntime(sv, nil)
	ref, err := r.NewSession("browser", nil)
	if err != nil {
		t.Fatal(err)
	}
	r.BindSession(ref)
	meta := (&jobExecutionContext{r: r, opt: &Option{}}).JobMeta(statusQueued)
	ok, err := c.Enqueue(context.Background(), "test", meta, "session-job", []byte(`{}`), 0)
	if !ok || err != nil {
		t.Fatal(ok, err)
	}
	c.nodeID = "two"
	if _, err = c.Dequeue(context.Background(), []string{"test"}, time.Minute, ema.NewEMACalculator(.3)); !errors.Is(err, ErrJobNotFound) {
		t.Fatal(err)
	}
	c.nodeID = "one"
	task := dequeueLeaseTest(t, c)
	if task.meta.session == nil || *task.meta.session != ref {
		t.Fatalf("lost snapshot: %+v", task.meta.session)
	}
	forgetSession(t, sv, ref)
	worker := NewRuntime(sv, nil)
	worker.sessionRef = task.meta.session
	worker.dependencyFrame = &jobDependencyFrame{task: task}
	release, err := worker.prepareFunctionSession(SessionOption{Type: "sticky", Name: "browser", OnLost: func(*Runtime, SessionRef) error { return nil }})
	if err != nil {
		t.Fatal(err)
	}
	release()
	if err = task.Requeue(context.Background(), 0); err != nil {
		t.Fatal(err)
	}
	again := dequeueLeaseTest(t, c)
	if again.meta.session.Generation != 2 {
		t.Fatal("accepted generation was not persisted")
	}
	// Session identities scope job keys; a new generation does not change them.
	a, err := r.scopedJobMarker(&Option{}, "")
	if err != nil {
		t.Fatal(err)
	}
	newer := ref
	newer.Generation++
	r.BindSession(newer)
	b, _ := r.scopedJobMarker(&Option{}, "")
	if a != b {
		t.Fatal("generation changed job identity")
	}
	newer.ID = "different"
	r.BindSession(newer)
	b, _ = r.scopedJobMarker(&Option{}, "")
	if a == b {
		t.Fatal("sessions share job identity")
	}
	detached := (&jobExecutionContext{r: r, opt: &Option{Job: JobOption{DetachedSession: true}}}).JobMeta(statusQueued)
	if detached.session != nil {
		t.Fatal("detached job inherited session")
	}
}

func sessionHTTPApp(sv *Server, fn *GenericFunction[struct{}, string, error], runs *atomic.Int32) *fiber.App {
	app := fiber.New(fiber.Config{DisableStartupMessage: true})
	app.Post("/work", func(c *fiber.Ctx) error {
		r := NewRuntime(sv, c)
		out, err := fn.call_internal(r, struct{}{}, false)
		if errors.Is(err, ErrNoOp) {
			return nil
		}
		if err != nil {
			return c.Status(500).SendString(err.Error())
		}
		runs.Add(1)
		return c.SendString(out)
	})
	return app
}
func stickyRequest(t *testing.T, app *fiber.App, token string) (string, string, int) {
	t.Helper()
	req := httptest.NewRequest("POST", "http://example/work", strings.NewReader("payload"))
	req.Header.Set("Cookie", "sticky="+token)
	resp, err := app.Test(req, 3000)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	cookie := ""
	for _, c := range resp.Cookies() {
		if c.Name == "sticky" {
			cookie = c.Value
		}
	}
	return string(b), cookie, resp.StatusCode
}
func TestPersistentSessionHTTPOptimisticRouting(t *testing.T) {
	c := newLeaseTestStrategy(t)
	owner := persistentServer(t, c, "owner")
	gateway := persistentServer(t, c, "gateway")
	wrong := persistentServer(t, c, "wrong")
	fn := &GenericFunction[struct{}, string, error]{options: &Option{Session: SessionOption{Type: "sticky", Name: "browser"}}, handlefunc: func(r *Runtime, _ struct{}) (string, error) {
		_, err := GetSession[struct{}](r)
		return "executed", err
	}}
	var runs atomic.Int32
	app := sessionHTTPApp(owner, fn, &runs)
	listen, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	owner.Config.Session.NodeIP = listen.Addr().String()
	go app.Listener(listen)
	t.Cleanup(func() { app.Shutdown() })
	wrongApp := sessionHTTPApp(wrong, fn, &runs)
	wrongListen, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go wrongApp.Listener(wrongListen)
	t.Cleanup(func() { wrongApp.Shutdown() })
	gateway.Config.Session.ProxyableHosts = []string{listen.Addr().String(), wrongListen.Addr().String()}
	r := NewRuntime(owner, nil)
	ref, err := r.NewSession("browser", nil)
	if err != nil {
		t.Fatal(err)
	}
	token, err := encodeSession(r, sessionToken{SessionID: ref.ID, Name: ref.Name, NodeID: ref.NodeID, NodeIP: wrongListen.Addr().String(), Generation: ref.Generation, CreateAt: time.Now().Unix()})
	if err != nil {
		t.Fatal(err)
	}
	gatewayApp := sessionHTTPApp(gateway, fn, &runs)
	body, updated, status := stickyRequest(t, gatewayApp, token)
	if status != 200 || body != "executed" || runs.Load() != 1 {
		t.Fatalf("status=%d body=%s runs=%d", status, body, runs.Load())
	}
	decoded, err := decodeSession(r, updated)
	if err != nil || decoded.NodeIP != listen.Addr().String() {
		t.Fatalf("cookie %+v %v", decoded, err)
	}
	// A refused speculative address is known not to have executed the request.
	dead, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	deadAddr := dead.Addr().String()
	dead.Close()
	gateway.Config.Session.ProxyableHosts = append(gateway.Config.Session.ProxyableHosts, deadAddr)
	stale, err := encodeSession(r, sessionToken{SessionID: ref.ID, Name: ref.Name, NodeID: ref.NodeID, NodeIP: deadAddr, Generation: ref.Generation, CreateAt: time.Now().Unix()})
	if err != nil {
		t.Fatal(err)
	}
	body, _, status = stickyRequest(t, gatewayApp, stale)
	if status != 200 || body != "executed" || runs.Load() != 2 {
		t.Fatalf("dial fallback: %d %s %d", status, body, runs.Load())
	}
	// Local fast path works without a metadata lookup.
	if _, err = c.db.Exec("ALTER TABLE allino_sessions RENAME TO temporarily_unavailable"); err != nil {
		t.Fatal(err)
	}
	body, _, status = stickyRequest(t, gatewayApp, updated)
	if status != 200 || body != "executed" || runs.Load() != 3 {
		t.Fatalf("fast path: %d %s %d", status, body, runs.Load())
	}
}

func TestStickyProxyDoesNotReplayTransportFailure(t *testing.T) {
	c := newLeaseTestStrategy(t)
	sv := persistentServer(t, c, "gateway")
	r := NewRuntime(sv, nil)
	// The upstream accepts a request, then drops the response. No second execution
	// is safe even if SQL would name another destination.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	var calls atomic.Int32
	go func() {
		conn, e := listener.Accept()
		if e == nil {
			calls.Add(1)
			buf := make([]byte, 4096)
			conn.Read(buf)
			conn.Close()
		}
	}()
	sv.Config.Session.ProxyableHosts = []string{listener.Addr().String()}
	hostClientsMap.Store(listener.Addr().String(), &fasthttp.HostClient{Addr: listener.Addr().String(), MaxIdemponentCallAttempts: 1, ReadTimeout: time.Second, WriteTimeout: time.Second})
	defer hostClientsMap.Delete(listener.Addr().String())
	token, err := encodeSession(r, sessionToken{SessionID: "unknown", Name: "browser", NodeID: "owner", NodeIP: listener.Addr().String(), Generation: 1, CreateAt: time.Now().Unix()})
	if err != nil {
		t.Fatal(err)
	}
	var runs atomic.Int32
	fn := &GenericFunction[struct{}, string, error]{options: &Option{Session: SessionOption{Type: "sticky", Name: "browser"}}, handlefunc: func(*Runtime, struct{}) (string, error) { return "bad", nil }}
	body, _, status := stickyRequest(t, sessionHTTPApp(sv, fn, &runs), token)
	if status != 500 || strings.Contains(body, "no rows") || calls.Load() != 1 || runs.Load() != 0 {
		t.Fatal(fmt.Sprint(status, body, calls.Load(), runs.Load()))
	}
}

func TestPersistentSessionInternalFunctionsDependencyWakeup(t *testing.T) {
	c := newLeaseTestStrategy(t)
	sv := persistentServer(t, c, "one")
	c.nodeID = "one"
	sv.Config.JobConfig = JobConfig{Concurrency: 1, LeaseDuration: time.Second, IdleInterval: time.Millisecond, WaitInterval: time.Millisecond, WaitTimeout: 3 * time.Second}
	sv.callSQLStrategy = c
	sv.jobManager = newJobManager()
	sv.handlerOptMap = map[string]*Option{}
	original := len(FunctionList)
	t.Cleanup(func() {
		for _, f := range FunctionList[original:] {
			delete(handlerMarshalMap, f.Options().Name)
		}
		FunctionList = FunctionList[:original]
	})
	var parentRuns, childRuns, lost atomic.Int32
	onLost := func(*Runtime, SessionRef) error { lost.Add(1); return nil }
	child := NewFunction(Option{Name: "session-child", Version: "1.0.0", JobMode: JOBMODE_DISPATCH, Session: SessionOption{Type: "sticky", Name: "browser", OnLost: onLost}}, func(r *Runtime, _ struct{}) (int, error) {
		childRuns.Add(1)
		state, err := GetSession[struct{ Value int }](r)
		if err != nil {
			return 0, err
		}
		state.Value++
		return state.Value, nil
	})
	parent := NewFunction(Option{Name: "session-parent", Version: "1.0.0", JobMode: JOBMODE_DISPATCH, Session: SessionOption{Type: "sticky", Name: "browser", OnLost: onLost}}, func(r *Runtime, in struct{}) (int, error) {
		parentRuns.Add(1)
		value, err := child.Call(r, in)
		return value, err
	})
	for _, fn := range []Function{child, parent} {
		sv.handlerOptMap[fn.Options().Name] = fn.Options()
		if err := callSQLInit(sv, fn.Options()); err != nil {
			t.Fatal(err)
		}
	}
	caller := NewRuntime(sv, nil)
	ref, err := caller.NewSession("browser", nil)
	if err != nil {
		t.Fatal(err)
	}
	caller.BindSession(ref)
	_, err = parent.Call(caller, struct{}{})
	var pending *JobPendingError
	if !errors.As(err, &pending) {
		t.Fatal(err)
	}
	// Execute exactly the first parent invocation, which suspends on its child.
	task, err := c.Dequeue(sv.Context(), []string{parent.Options().Name}, time.Second, ema.NewEMACalculator(.3))
	if err != nil {
		t.Fatal(err)
	}
	sv.jobManager.activeJobs = 1
	sv.jobManager.runTask(sv, parent.Options(), task, 0)
	if dependencyStatus(t, c, pending.JobID) != statusWaiting {
		t.Fatal("parent did not suspend")
	}
	forgetSession(t, sv, ref)
	sv.jobManager.WorkerInit(c, sv)
	ctx, cancel := context.WithTimeout(sv.Context(), 3*time.Second)
	defer cancel()
	if err = sv.jobManager.WaitForJob(ctx, c, pending.JobID, nil); err != nil {
		t.Fatal(err)
	}
	_, out, failure, err := c.Result(ctx, pending.JobID, false)
	if err != nil || failure != nil || string(out) != "1" || parentRuns.Load() != 2 || childRuns.Load() != 1 || lost.Load() != 2 {
		t.Fatalf("out=%s failure=%s err=%v parent=%d child=%d lost=%d", out, failure, err, parentRuns.Load(), childRuns.Load(), lost.Load())
	}
}

type failedSessionFinalizer struct{}

func (*failedSessionFinalizer) Close(*Server) error { return errors.New("cannot dispose") }
func TestPersistentSessionFailedFinalizer(t *testing.T) {
	c := newLeaseTestStrategy(t)
	sv := persistentServer(t, c, "one")
	r := NewRuntime(sv, nil)
	ref, err := r.NewSession("browser", nil)
	if err != nil {
		t.Fatal(err)
	}
	sv.session.sessionStore[ref.ID].value = &failedSessionFinalizer{}
	sv.session.dequeueMu.Lock()
	deleted := sv.session.mayDeleteSession(sv, ref.ID, sv.session.sessionStore[ref.ID])
	sv.session.dequeueMu.Unlock()
	if deleted {
		t.Fatal("GC discarded object after disposal failure")
	}
	if err = r.CloseSession(ref); err == nil {
		t.Fatal("close hid disposal failure")
	}
	r.BindSession(ref)
	if _, err = r.prepareFunctionSession(SessionOption{Type: "sticky", Name: "browser"}); !errors.Is(err, ErrSessionClosed) {
		t.Fatalf("closed object still accessible: %v", err)
	}
}
