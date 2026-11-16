package allino

import (
	"errors"
	"regexp"
	"sync"
	"time"

	"github.com/rs/xid"
	"go.uber.org/zap"
)

type SessionOption struct {
	Type        string
	Name        string
	Version     string
	UseResource map[string]int
	// OnLost runs before the function when the runtime object has been replaced.
	// Returning nil accepts the new generation; nil OnLost rejects with ErrSessionLost.
	OnLost func(*Runtime, SessionRef) error `json:"-"`
}

type SessionConfig struct {
	ServerIDFile  string        `json:"serverid_filename,omitempty"`
	Secret        string        `json:"secret,omitempty"`
	Expire        time.Duration `json:"expire,omitempty"`
	StickeyCookie CookieConfig  `json:"stickey_cookie,omitempty"`

	NodeID    string `json:"node_id,omitempty"`
	NodeIP    string `json:"nodeip,omitempty"`
	NodeIPEnv string `json:"nodeip_env,omitempty"`

	ProxyableHosts      []string         `json:"proxyable_hosts,omitempty"`
	ProxyableHostsRegex []*regexp.Regexp `json:"proxyable_hosts_regex,omitempty"`

	Resources map[string]int `json:"resources,omitempty"`

	RedisPrefix string `json:"redis_prefix,omitempty"`

	serverid   string     `json:"-"`
	serveridMu sync.Mutex `json:"-"`
}

func (c *SessionConfig) setup(sv *Server) (*sessionManager, error) {
	if sv.SQL == nil {
		return nil, errors.New("sticky sessions require SQL")
	}
	if err := initSessionSchema(sv); err != nil {
		return nil, err
	}
	s := &sessionManager{
		processID:          xid.New().String(),
		sessionStore:       make(map[string]*stickySessionEntry),
		resourceConsumeMap: make(map[string]int),
	}

	if err := s.claimNode(sv); err != nil {
		return nil, err
	}
	sv.TimeWheel.Add(5*time.Second, func() bool {
		s.dequeueMu.Lock()
		defer s.dequeueMu.Unlock()
		if err := s.renewNode(sv); err != nil {
			if !sv.Config.Log.Silent {
				sv.Logger.Error("session node lease renewal failed", zap.Error(err))
			}
			// Fail closed: do not create or serve runtime objects after ownership loss.
			s.validUntil = time.Time{}
			if sv.appcancel != nil {
				sv.appcancel()
			}
			return false
		}
		return true
	})
	s.startSessionGC(sv)
	return s, nil
}

var SessionExtension = NewExtension[any, any](
	"session",
	&ExtOption{
		OnFunctionInit: func(s *Server, virtual *Runtime, opt *Option) (err error) {
			if opt.Session.Type == "sticky" {
				if opt.Job.DetachedSession {
					return errors.New("session function cannot detach its session")
				}
				if opt.JobMode == JOBMODE_FANOUT || opt.JobMode == JOBMODE_REPLAY || opt.JobMode == JOBMODE_REPLAYALL {
					return errors.New("sticky job sessions require SQL backend")
				}
				if s.session == nil {
					s.session, err = s.Config.Session.setup(s)
					if err != nil {
						return err
					}
				}
			}
			return nil
		},
	},
)

type sessionManager struct {
	processID  string
	validUntil time.Time

	// sessionStore is protected by dequeueMu
	sessionStore map[string]*stickySessionEntry

	// resourceConsumeMap is protected by dequeueMu
	resourceConsumeMap map[string]int

	dequeueMu sync.Mutex
}

const (
	CONSUME_OK int = iota
	CONSUME_FULL
	CONSUME_OVERFLOW
)

func (s *sessionManager) entry_consume(r *Runtime, entry *stickySessionEntry) int {
	if len(entry.use) == 0 {
		return CONSUME_OK
	}

	useResource := entry.use                  // map[string]int  resource to be used.
	resourceConsumed := s.resourceConsumeMap  // map[string]int  count consumed resource
	maxResource := r.config.Session.Resources // map[string]int  max consumable resource

	result := CONSUME_OK

	for k, use := range useResource {
		current := resourceConsumed[k]
		max := maxResource[k]

		// 1回も足せない
		if current+use > max {
			return CONSUME_OVERFLOW
		}

		// 2回足せるかチェック
		if current+use*2 > max {
			// FULL候補（ただし OVERFLOW が優先される）
			result = CONSUME_FULL
		}
	}

	// 実際に消費する（ここで1回分だけ足す）
	for k, use := range useResource {
		resourceConsumed[k] += use
	}

	return result
}

func (s *sessionManager) entry_free(sv *Server, entry *stickySessionEntry) int {
	if len(entry.use) == 0 {
		return CONSUME_OK
	}

	useResource := entry.use
	resourceConsumed := s.resourceConsumeMap

	for k, use := range useResource {
		resourceConsumed[k] -= use
		if resourceConsumed[k] < 0 {
			resourceConsumed[k] = 0 // 念のため保護
		}
	}

	return CONSUME_OK
}

func (s *sessionManager) startSessionGC(sv *Server) {
	sv.TimeWheel.Add(time.Minute, func() bool {
		now := time.Now()

		s.dequeueMu.Lock()
		defer s.dequeueMu.Unlock()

		for k, entry := range s.sessionStore {
			if sv.Config.Session.Expire > 0 && now.After(entry.expireAt) {
				s.mayDeleteSession(sv, k, entry)
			}
		}
		return true
	})
}

func (s *sessionManager) mayDeleteSession(sv *Server, sid string, entry *stickySessionEntry) bool {
	if entry.active > 0 {
		return false
	}
	if f, ok := entry.value.(SessionKeepAliver); ok {
		ka := f.ShouldKeepAlive(sv)
		if ka {
			entry.expireAt = time.Now().Add(sv.Config.Session.Expire)
			return false
		}
	}

	if f, ok := entry.value.(SessionFinalizer); ok {
		err := f.Close(sv)
		if err != nil {
			if !sv.Config.Log.Silent {
				sv.Logger.Error("session close failed", zap.Error(err))
			}
			return false
		}
	}

	delete(s.sessionStore, sid)

	s.entry_free(sv, entry)

	return true
}
