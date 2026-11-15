package allino

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/casbin/casbin/v2"
	casbinmodel "github.com/casbin/casbin/v2/model"
)

func identityTestRuntime(s *Server, uid, tenant string) *Runtime {
	r := NewRuntime(s, nil)
	if uid != "" {
		r.AssumeUser(uid, uid, true)
		if tenant != "" {
			r.cache.cachedJWTBody, _ = json.Marshal(map[string]string{"tenant": tenant, "access_token": "must-not-persist"})
		}
	}
	return r
}

func TestJobIdentitySnapshotClaims(t *testing.T) {
	s := managerTestServer(context.Background(), 1, &Option{})
	r := identityTestRuntime(s, "alice", "tenant-a")
	snapshot := r.snapshotJobUser()
	encoded := streamJobUser(snapshot)
	if strings.Contains(encoded, "must-not-persist") || strings.Contains(encoded, "access_token") {
		t.Fatal("token persisted")
	}
	worker := NewRuntime(s, nil)
	worker.restoreJobUser(snapshot)
	if tenant, err := worker.Claim("tenant"); err != nil || tenant != "tenant-a" {
		t.Fatalf("tenant=%s err=%v", tenant, err)
	}
	var claims map[string]string
	if err := worker.ClaimUnmarshal(&claims); err != nil || claims["tenant"] != "tenant-a" {
		t.Fatalf("claims=%v err=%v", claims, err)
	}
	worker.AssumeService("maintenance", "Maintenance")
	if worker.PrincipalKind() != "service" {
		t.Fatal(worker.PrincipalKind())
	}
	clone := NewRuntime(s, nil)
	clone.restoreJobUser(worker.snapshotJobUser())
	if clone.PrincipalKind() != "service" {
		t.Fatal("service identity lost")
	}
	clone.AssumeUser("bob", "Bob", false)
	if clone.PrincipalKind() != "user" {
		t.Fatal("AssumeUser retained service identity")
	}
	if _, err := clone.Claim("tenant"); err == nil {
		t.Fatal("previous claims retained")
	}
	if NewRuntime(s, nil).PrincipalKind() != "anonymous" {
		t.Fatal("anonymous origin gained identity")
	}
}

func TestJobKeyScopes(t *testing.T) {
	s := managerTestServer(context.Background(), 1, &Option{})
	users := []*Runtime{identityTestRuntime(s, "alice", "a"), identityTestRuntime(s, "bob", "a"), identityTestRuntime(s, "alice", "b"), identityTestRuntime(s, "", "")}
	for _, scope := range []KeyScope{"", KeyScopeGlobal, KeyScopeTenant, KeyScopeUser} {
		t.Run(string(scope), func(t *testing.T) {
			opt := &Option{Name: "test", Job: JobOption{Cache: true, KeyScope: scope}}
			keys := []string{}
			for i, r := range users {
				c := &jobExecutionContext{r: r, opt: opt, input: struct{}{}}
				err := c.MarshalCheck()
				if i == 3 && (scope == KeyScopeTenant || scope == KeyScopeUser) {
					if err == nil {
						t.Fatal("anonymous scoped key accepted")
					}
					continue
				}
				if err != nil {
					t.Fatal(err)
				}
				keys = append(keys, c.JobID())
			}
			if scope == "" || scope == KeyScopeGlobal {
				for _, key := range keys {
					if key != encodeJobID("test", struct{}{}, []byte(`{}`), "") {
						t.Fatal("legacy key changed")
					}
				}
			}
			if scope == KeyScopeTenant && (keys[0] != keys[1] || keys[0] == keys[2]) {
				t.Fatal(keys)
			}
			if scope == KeyScopeUser && (keys[0] == keys[1] || keys[0] == keys[2]) {
				t.Fatal(keys)
			}
		})
	}
}

func TestScopedCacheAndRefresh(t *testing.T) {
	c := newLeaseTestStrategy(t)
	fn := NewFunction(Option{Name: "test", Version: "1.0.0", JobMode: JOBMODE_DISPATCH, RequireAuth: true, Job: JobOption{Cache: true, Async: true, KeyScope: KeyScopeUser}}, func(*Runtime, struct{}) (string, error) { return "", nil })
	s := managerTestServer(context.Background(), 1, fn.Options())
	s.Config.System.DisableValidator = true
	s.callSQLStrategy = c
	alice := identityTestRuntime(s, "alice", "a")
	bob := identityTestRuntime(s, "bob", "a")
	marker, _ := alice.scopedJobMarker(fn.Options(), "")
	key := encodeJobID("test", struct{}{}, []byte(`{}`), marker)
	if err := c.Done(context.Background(), "test", &JobMeta{Version: "1.0.0"}, key, []byte(`{}`), []byte(`"alice result"`), nil); err != nil {
		t.Fatal(err)
	}
	if out, info, err := fn.CallCache(alice, struct{}{}); err != nil || out != "alice result" || info.State != CacheFresh {
		t.Fatalf("%q %v %v", out, info, err)
	}
	if _, info, err := fn.CallCache(bob, struct{}{}); err != nil || info.State != CacheMiss {
		t.Fatalf("%v %v", info, err)
	}
	if _, err := fn.JobResult(bob, key); !errors.Is(err, ErrACLForbidden) {
		t.Fatal(err)
	}
	_, err := fn.CallRefresh(alice, struct{}{})
	var pending *JobPendingError
	if !errors.As(err, &pending) || pending.JobID != key {
		t.Fatalf("refresh key: %v", err)
	}
	if _, err := fn.Call(NewRuntime(s, nil), struct{}{}); !errors.Is(err, ErrNotLoggedIn) {
		t.Fatal(err)
	}
}

func TestRestoredJobReauthorizationDeniesExecution(t *testing.T) {
	c := newLeaseTestStrategy(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	failure := errors.New("account revoked")
	checked := make(chan string, 1)
	opt := &Option{Job: JobOption{Reauthorize: func(r *Runtime) error { uid, _, _, _ := r.User(); checked <- uid; return failure }}, invoker: func(*Runtime, string, string, []byte, bool, func(any) error) (string, []byte, []byte, error) {
		t.Error("revoked job executed")
		return "", nil, nil, nil
	}}
	s := managerTestServer(ctx, 1, opt)
	meta := &JobMeta{Status: statusQueued, user: &jobUser{UID: "alice"}}
	if ok, err := c.Enqueue(ctx, "test", meta, "job", []byte(`{}`), 0); err != nil || !ok {
		t.Fatalf("enqueue: %v %v", ok, err)
	}
	m := newJobManager()
	m.registerHandler("test", opt)
	m.WorkerInit(c, s)
	if got := awaitManagerSignal(t, checked); got != "alice" {
		t.Fatal(got)
	}
}

func TestAuthenticationAcrossOrigins(t *testing.T) {
	fn := NewFunction(Option{Name: "protected", RequireAuth: true}, func(r *Runtime, _ struct{}) (string, error) { return r.PrincipalKind(), nil })
	s := managerTestServer(context.Background(), 1, fn.Options())
	for _, origin := range []Origin{REQUEST_HTTP, REQUEST_CLI, REQUEST_JOB, REQUEST_CRON, REQUEST_STREAM} {
		t.Run(origin.String(), func(t *testing.T) {
			r := NewRuntime(s, nil)
			r.cache.req_type = origin
			if _, err := fn.Handlefunc(r, struct{}{}); !errors.Is(err, ErrNotLoggedIn) {
				t.Fatalf("anonymous: %v", err)
			}
			r.AssumeUser("alice", "Alice", false)
			if got, err := fn.Handlefunc(r, struct{}{}); err != nil || got != "user" {
				t.Fatalf("user: %v %v", got, err)
			}
			r.AssumeService("worker", "Worker")
			if got, err := fn.Handlefunc(r, struct{}{}); err != nil || got != "service" {
				t.Fatalf("service: %v %v", got, err)
			}
		})
	}
}

func TestJobACLRechecksCurrentPolicy(t *testing.T) {
	model, err := casbinmodel.NewModelFromString(`[request_definition]
r = dom, sub, obj, act
[policy_definition]
p = dom, sub, obj, act
[policy_effect]
e = some(where (p.eft == allow))
[matchers]
m = r.dom == p.dom && r.sub == p.sub && r.obj == p.obj && r.act == p.act`)
	if err != nil {
		t.Fatal(err)
	}
	enforcer, err := casbin.NewSyncedEnforcer(model)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := enforcer.AddPolicy("a", "alice", "books/1", "read"); err != nil {
		t.Fatal(err)
	}
	calls := 0
	fn := NewFunction(Option{Name: "test", Version: "1.0.0", RequireAuth: true, ACLResource: "books/{book}", ACLAction: "read"}, func(*Runtime, aclBookInput) (string, error) { calls++; return "allowed", nil })
	s := managerTestServer(context.Background(), 1, fn.Options())
	s.Casbin = enforcer
	snapshot := identityTestRuntime(s, "alice", "a").snapshotJobUser()
	worker := NewRuntime(s, nil)
	worker.restoreJobUser(snapshot)
	invoke := func() error {
		_, _, _, err := fn.invokeFunctionJSON(worker, "test", "1.0.0", []byte(`{"BookID":"1"}`), false, nil)
		return err
	}
	if err := invoke(); err != nil {
		t.Fatal(err)
	}
	if _, err := enforcer.RemovePolicy("a", "alice", "books/1", "read"); err != nil {
		t.Fatal(err)
	}
	if err := invoke(); !errors.Is(err, ErrACLForbidden) {
		t.Fatalf("revoked policy: %v", err)
	}
	if calls != 1 {
		t.Fatalf("calls=%d", calls)
	}
}

type jobTreeInput struct{ Value int }

func TestJobSubmissionPreservesTreeAndSeparatesRoots(t *testing.T) {
	c := newLeaseTestStrategy(t)
	fn := NewFunction(Option{Name: "test", Version: "1.0.0", JobMode: JOBMODE_DISPATCH, Job: JobOption{Async: true, Cache: true}}, func(*Runtime, jobTreeInput) (string, error) { return "", nil })
	s := managerTestServer(context.Background(), 1, fn.Options())
	s.Config.System.DisableValidator = true
	s.callSQLStrategy = c
	r := NewRuntime(s, nil)
	enqueue := func(input int) string {
		t.Helper()
		_, err := fn.Call(r, jobTreeInput{Value: input})
		var pending *JobPendingError
		if !errors.As(err, &pending) {
			t.Fatal(err)
		}
		return pending.JobID
	}
	first := enqueue(1)
	second := enqueue(2)
	for _, key := range []string{first, second} {
		var root string
		if err := c.db.QueryRow("SELECT rootid FROM executions WHERE key=?", key).Scan(&root); err != nil || root != key {
			t.Fatalf("root=%s key=%s err=%v", root, key, err)
		}
	}
	r.cache.rootjobid = first
	r.cache.parentjobid = first
	r.cache.req_type = REQUEST_JOB
	child := enqueue(3)
	var root, parent string
	if err := c.db.QueryRow("SELECT rootid,parentid FROM executions WHERE key=?", child).Scan(&root, &parent); err != nil || root != first || parent != first {
		t.Fatalf("root=%s parent=%s err=%v", root, parent, err)
	}
	if r.cache.rootjobid != first || r.cache.parentjobid != first {
		t.Fatal("submission mutated parent execution")
	}
}

func TestJobResultAuthorizesReturnedInput(t *testing.T) {
	c := newLeaseTestStrategy(t)
	m, err := casbinmodel.NewModelFromString(`[request_definition]
r = dom, sub, obj, act
[policy_definition]
p = dom, sub, obj, act
[policy_effect]
e = some(where (p.eft == allow))
[matchers]
m = r.dom == p.dom && r.sub == p.sub && r.obj == p.obj && r.act == p.act`)
	if err != nil {
		t.Fatal(err)
	}
	enforcer, err := casbin.NewSyncedEnforcer(m)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := enforcer.AddPolicy("a", "alice", "books/1", "read"); err != nil {
		t.Fatal(err)
	}
	fn := NewFunction(Option{Name: "test", Version: "1.0.0", ACLResource: "books/{book}", ACLAction: "read", Job: JobOption{Cache: true, CacheExpire: time.Hour}}, func(*Runtime, aclBookInput) (string, error) { return "", nil })
	s := managerTestServer(context.Background(), 1, fn.Options())
	s.Casbin = enforcer
	s.callSQLStrategy = c
	r := identityTestRuntime(s, "alice", "a")
	key := encodeJobID("test", nil, []byte(`{}`), "")
	ttl := time.Now().Add(time.Hour)
	if err := c.Done(r.Context(), "test", &JobMeta{Version: "1.0.0", TTL: &ttl}, key, []byte(`{"BookID":"1"}`), []byte(`"allowed"`), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := c.db.Exec(`UPDATE executions SET input=?,output=? WHERE key=?`, []byte(`{"BookID":"2"}`), []byte(`"secret"`), key); err != nil {
		t.Fatal(err)
	}
	if out, err := fn.JobResult(r, key); !errors.Is(err, ErrACLForbidden) || out != "" {
		t.Fatalf("volatile result leaked: %q %v", out, err)
	}
	fn.options.Job.CacheExpire = 0
	if out, err := fn.JobResult(r, key); err != nil || out != "allowed" {
		t.Fatalf("persistent result: %q %v", out, err)
	}
	missing := encodeJobID("test", nil, []byte(`{"missing":true}`), "")
	if _, err := fn.JobResult(r, missing); !errors.Is(err, ErrJobNotFound) {
		t.Fatalf("missing result: %v", err)
	}
}
