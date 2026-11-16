package allino

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/rs/xid"
)

var ErrSessionLost = errors.New("session runtime was lost")
var ErrSessionWrongNode = errors.New("session belongs to another node")
var ErrSessionClosed = errors.New("session is closed")

// SessionRef identifies a logical session and the runtime generation observed by
// its caller. It contains no runtime object or browser/LLM state.
type SessionRef struct {
	ID         string `json:"id"`
	Name       string `json:"name"`
	NodeID     string `json:"node_id"`
	NodeIP     string `json:"node_ip"`
	Generation int64  `json:"generation"`
}

type SessionLostError struct{ Previous, Current SessionRef }

func (e *SessionLostError) Error() string {
	return fmt.Sprintf("%v: %s generation %d -> %d", ErrSessionLost, e.Current.ID, e.Previous.Generation, e.Current.Generation)
}
func (e *SessionLostError) Unwrap() error { return ErrSessionLost }

func (s *Server) sessionNodeID() string {
	if s.Config.Session.NodeID != "" {
		return s.Config.Session.NodeID
	}
	return s.ServerID()
}

// sessionSQL supports both SQLite and PostgreSQL session metadata. The job SQL
// backend's dialect support is independent of this metadata store.
func sessionSQL(s *Server, q string) string {
	if s.Config.SQL.Driver == "sqlite" {
		return q
	}
	var b strings.Builder
	n := 0
	for _, c := range q {
		if c == '?' {
			n++
			fmt.Fprintf(&b, "$%d", n)
		} else {
			b.WriteRune(c)
		}
	}
	return b.String()
}
func initSessionSchema(s *Server) error {
	q := `CREATE TABLE IF NOT EXISTS allino_sessions (
 id TEXT PRIMARY KEY,name TEXT NOT NULL,node_id TEXT NOT NULL,node_ip TEXT NOT NULL,
 generation BIGINT NOT NULL,process_id TEXT NOT NULL,closed INTEGER NOT NULL DEFAULT 0,
 use_json TEXT NOT NULL)`
	if s.Config.SQL.AllowMigrate != nil && *s.Config.SQL.AllowMigrate {
		_, err := s.SQL.ExecContext(s.Context(), q)
		if err != nil {
			return err
		}
		_, err = s.SQL.ExecContext(s.Context(), `CREATE TABLE IF NOT EXISTS allino_session_nodes(node_id TEXT PRIMARY KEY,process_id TEXT NOT NULL,until_ms BIGINT NOT NULL)`)
		return err
	}
	rows, err := s.SQL.QueryContext(s.Context(), "SELECT id,name,node_id,node_ip,generation,process_id,closed,use_json FROM allino_sessions WHERE 1=0")
	if err != nil {
		return fmt.Errorf("session schema missing: enable sql.allow_migrate: %w", err)
	}
	if err := rows.Close(); err != nil {
		return err
	}
	rows, err = s.SQL.QueryContext(s.Context(), "SELECT node_id,process_id,until_ms FROM allino_session_nodes WHERE 1=0")
	if err != nil {
		return err
	}
	return rows.Close()
}

// NewSession allocates on this node. Persist the returned reference in your
// application when it must survive a request or process restart.
func (r *Runtime) NewSession(name string, use map[string]int) (SessionRef, error) {
	s := r.server
	m := s.session
	if name == "" {
		return SessionRef{}, errors.New("session name is required")
	}
	for _, n := range use {
		if n < 0 {
			return SessionRef{}, errors.New("negative session resource consumption")
		}
	}
	if m == nil {
		return SessionRef{}, errors.New("session extension not initialized")
	}
	ref := SessionRef{ID: xid.New().String(), Name: name, NodeID: s.sessionNodeID(), NodeIP: s.NodeIP(), Generation: 1}
	ownedUse := make(map[string]int, len(use))
	for key, n := range use {
		ownedUse[key] = n
	}
	use = ownedUse
	b, err := json.Marshal(use)
	if err != nil {
		return SessionRef{}, err
	}
	m.dequeueMu.Lock()
	defer m.dequeueMu.Unlock()
	if !time.Now().Before(m.validUntil) {
		return SessionRef{}, errors.New("session node lease lost")
	}
	entry := &stickySessionEntry{sid: ref.ID, name: name, use: use, generation: 1, expireAt: time.Now().Add(s.Config.Session.Expire)}
	if m.entry_consume(r, entry) == CONSUME_OVERFLOW {
		return SessionRef{}, errors.New("session resources full")
	}
	_, err = s.SQL.ExecContext(r.Context(), sessionSQL(s, `INSERT INTO allino_sessions(id,name,node_id,node_ip,generation,process_id,use_json) VALUES(?,?,?,?,?,?,?)`), ref.ID, name, ref.NodeID, ref.NodeIP, ref.Generation, m.processID, string(b))
	if err != nil {
		m.entry_free(s, entry)
		return SessionRef{}, err
	}
	m.sessionStore[ref.ID] = entry
	return ref, nil
}

// BindSession selects the session for internal Function calls and queued jobs.
// The reference is checked against SQL before execution; it is not authority to
// relocate a session. Bind a different reference only outside an active handler.
func (r *Runtime) BindSession(ref SessionRef) error {
	if r.cache.sessiontype == "sticky" {
		return errors.New("cannot rebind an active session")
	}
	if ref.ID == "" || ref.Name == "" || ref.NodeID == "" || ref.Generation < 1 {
		return errors.New("invalid session reference")
	}
	r.sessionRef = &ref
	return nil
}
func (r *Runtime) SessionReference() (SessionRef, bool) {
	if r.sessionRef == nil {
		return SessionRef{}, false
	}
	return *r.sessionRef, true
}
func (r *Runtime) snapshotSession() *SessionRef {
	if r.sessionRef == nil {
		return nil
	}
	cp := *r.sessionRef
	return &cp
}
func sessionNode(ref *SessionRef) string {
	if ref == nil {
		return ""
	}
	return ref.NodeID
}
func encodeSessionRef(ref *SessionRef) any {
	if ref == nil {
		return nil
	}
	b, _ := json.Marshal(ref)
	return string(b)
}
func (r *Runtime) sessionBound(name string) bool {
	return r.sessionRef != nil && r.sessionRef.Name == name && r.cache.sessiontype == "sticky" && r.cache.sessionid == r.sessionRef.ID
}
func (r *Runtime) lookupSession(id string) (SessionRef, string, map[string]int, error) {
	var ref SessionRef
	var process, use string
	var closed int
	s := r.server
	err := s.SQL.QueryRowContext(r.Context(), sessionSQL(s, `SELECT id,name,node_id,node_ip,generation,process_id,closed,use_json FROM allino_sessions WHERE id=?`), id).Scan(&ref.ID, &ref.Name, &ref.NodeID, &ref.NodeIP, &ref.Generation, &process, &closed, &use)
	if err != nil {
		return ref, "", nil, err
	}
	if closed != 0 {
		return ref, "", nil, ErrSessionClosed
	}
	var resources map[string]int
	err = json.Unmarshal([]byte(use), &resources)
	return ref, process, resources, err
}

// acquireSession pins the object against GC for the entire invocation. A missing
// object is a new generation, even when only an idle GC caused its loss.
func (r *Runtime) acquireSession(expected SessionRef) (SessionRef, func(), error) {
	s := r.server
	m := s.session
	if m == nil {
		return SessionRef{}, nil, errors.New("session extension not initialized")
	}
	m.dequeueMu.Lock()
	defer m.dequeueMu.Unlock()
	if !time.Now().Before(m.validUntil) {
		return SessionRef{}, nil, errors.New("session node lease lost")
	}
	// Local hits avoid SQL. Operators must stop the old owner before relocation.
	entry := m.sessionStore[expected.ID]
	current := expected
	if entry != nil {
		if entry.name != expected.Name {
			return current, nil, errors.New("session name mismatch")
		}
		current.NodeID = s.sessionNodeID()
		current.NodeIP = s.NodeIP()
		current.Generation = entry.generation
	} else {
		var process string
		var use map[string]int
		var err error
		current, process, use, err = r.lookupSession(expected.ID)
		if err != nil {
			return current, nil, err
		}
		if current.Name != expected.Name {
			return current, nil, errors.New("session name mismatch")
		}
		if current.NodeID != s.sessionNodeID() {
			return current, nil, ErrSessionWrongNode
		}
		entry = &stickySessionEntry{sid: current.ID, name: current.Name, use: use, generation: current.Generation + 1}
		if m.entry_consume(r, entry) == CONSUME_OVERFLOW {
			return current, nil, errors.New("session resources full")
		}
		result, err := s.SQL.ExecContext(r.Context(), sessionSQL(s, `UPDATE allino_sessions SET generation=generation+1,process_id=?,node_ip=? WHERE id=? AND node_id=? AND generation=? AND process_id=? AND closed=0`), m.processID, s.NodeIP(), current.ID, current.NodeID, current.Generation, process)
		if err != nil {
			m.entry_free(s, entry)
			return current, nil, err
		}
		n, err := result.RowsAffected()
		if err != nil || n != 1 {
			m.entry_free(s, entry)
			return current, nil, errors.New("session ownership changed; retry")
		}
		current.Generation++
		current.NodeIP = s.NodeIP()
		m.sessionStore[current.ID] = entry
	}
	entry.active++
	entry.expireAt = time.Now().Add(s.Config.Session.Expire)
	release := func() {
		m.dequeueMu.Lock()
		defer m.dequeueMu.Unlock()
		entry.active--
		entry.expireAt = time.Now().Add(s.Config.Session.Expire)
	}
	return current, release, nil
}

func (r *Runtime) prepareFunctionSession(opt SessionOption) (func(), error) {
	if opt.Type == "" {
		if r.sessionRef == nil {
			return func() {}, nil
		}
		opt.Type = "sticky"
		opt.Name = r.sessionRef.Name
	}
	if opt.Type != "sticky" {
		return nil, errors.New("unsupported session type")
	}
	if r.sessionBound(opt.Name) {
		return func() {}, nil
	}
	if r.sessionRef == nil || r.sessionRef.Name != opt.Name {
		return nil, errors.New("function requires a bound session")
	}
	previous := *r.sessionRef
	oldType, oldID, oldName := r.cache.sessiontype, r.cache.sessionid, r.cache.sessionname
	restore := func() { r.cache.sessiontype = oldType; r.cache.sessionid = oldID; r.cache.sessionname = oldName }
	current, release, err := r.acquireSession(previous)
	if err != nil {
		return nil, err
	}
	r.sessionRef = &current
	r.cache.sessiontype = "sticky"
	r.cache.sessionid = current.ID
	r.cache.sessionname = current.Name
	if previous.Generation != current.Generation {
		if opt.OnLost == nil {
			err = &SessionLostError{Previous: previous, Current: current}
		} else {
			err = opt.OnLost(r, previous)
		}
		if err != nil {
			release()
			restore()
			r.sessionRef = &previous
			return nil, err
		}
	}
	if r.dependencyFrame != nil && r.dependencyFrame.task.meta.session != nil {
		if err = r.dependencyFrame.task.mutateSession(r.Context(), current); err != nil {
			release()
			restore()
			r.sessionRef = &previous
			return nil, err
		}
	}
	return func() { release(); restore() }, nil
}

// CloseSession is explicit and irreversible. It does not create a replacement.
func (r *Runtime) CloseSession(ref SessionRef) error {
	s := r.server
	m := s.session
	if m == nil {
		return errors.New("session extension not initialized")
	}
	m.dequeueMu.Lock()
	defer m.dequeueMu.Unlock()
	if e := m.sessionStore[ref.ID]; e != nil && e.active > 0 {
		return errors.New("session is in use")
	}
	result, err := s.SQL.ExecContext(r.Context(), sessionSQL(s, `UPDATE allino_sessions SET closed=1 WHERE id=? AND node_id=? AND generation=? AND closed=0`), ref.ID, s.sessionNodeID(), ref.Generation)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrSessionClosed
	}
	if e := m.sessionStore[ref.ID]; e != nil {
		// SQL is already closed; remove the cache even if disposal reports failure.
		delete(m.sessionStore, ref.ID)
		m.entry_free(s, e)
		if f, ok := e.value.(SessionFinalizer); ok {
			return f.Close(s)
		}
	}
	return nil
}

const sessionNodeLease = 30 * time.Second

// One process per persistent node ID. After a crash a restart waits at most
// sessionNodeLease before claiming the node; it cannot steal a live process.
func (m *sessionManager) claimNode(s *Server) error {
	now := time.Now()
	until := now.Add(sessionNodeLease)
	result, err := s.SQL.ExecContext(s.Context(), sessionSQL(s, `INSERT INTO allino_session_nodes(node_id,process_id,until_ms) VALUES(?,?,?) ON CONFLICT(node_id) DO UPDATE SET process_id=excluded.process_id,until_ms=excluded.until_ms WHERE allino_session_nodes.until_ms<=?`), s.sessionNodeID(), m.processID, until.UnixMilli(), now.UnixMilli())
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return errors.New("session node already owned; retry after node lease expiry")
	}
	// Refresh durable routing hints before serving after an address change.
	if _, err = s.SQL.ExecContext(s.Context(), sessionSQL(s, `UPDATE allino_sessions SET node_ip=? WHERE node_id=? AND closed=0`), s.NodeIP(), s.sessionNodeID()); err != nil {
		return err
	}
	m.validUntil = until
	return nil
}
func (m *sessionManager) renewNode(s *Server) error {
	now := time.Now()
	until := now.Add(sessionNodeLease)
	result, err := s.SQL.ExecContext(s.Context(), sessionSQL(s, `UPDATE allino_session_nodes SET until_ms=? WHERE node_id=? AND process_id=? AND until_ms>?`), until.UnixMilli(), s.sessionNodeID(), m.processID, now.UnixMilli())
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return errors.New("session node lease lost")
	}
	m.validUntil = until
	return nil
}
