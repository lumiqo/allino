package allino

import (
	"bufio"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/valyala/fasthttp"
	"github.com/wh-kuromai/cryptino"
)

type SessionInitializer interface {
	New(r *Server) any
}

type SessionKeepAliver interface {
	ShouldKeepAlive(s *Server) bool
}

type SessionFinalizer interface {
	Close(s *Server) error
}

type stickySessionEntry struct {
	generation int64
	active     int
	sid        string
	name       string
	use        map[string]int
	value      any
	expireAt   time.Time
	mu         sync.Mutex
}

func getStickySessionEntry[S any](r *Runtime) (*stickySessionEntry, error) {
	sid := r.cache.sessionid

	now := time.Now()

	r.server.session.dequeueMu.Lock()
	defer r.server.session.dequeueMu.Unlock()

	if !time.Now().Before(r.server.session.validUntil) {
		return nil, errors.New("session node lease lost")
	}
	entry, ok := r.server.session.sessionStore[sid]
	if ok {
		if entry.value != nil {
			entry.expireAt = now.Add(r.config.Session.Expire)
			return entry, nil
		}

		// create new
		var instance *S

		// initializer対応
		var tmp S
		if init, ok := any(&tmp).(SessionInitializer); ok {
			v := init.New(r.server)
			instance, ok = v.(*S)
			if !ok {
				return nil, NewError("type not match")
			}
		} else {
			instance = new(S)
		}

		entry.value = instance
		entry.expireAt = now.Add(r.config.Session.Expire)
		return entry, nil
	}

	return nil, NewError("session not exist")
}

func (rw *GenericFunction[T, U, E]) call_sticky(r *Runtime, input T) (output U, err error) {
	var zero U
	if r.fiber == nil {
		release, err := r.prepareFunctionSession(rw.options.Session)
		if err != nil {
			return zero, err
		}
		defer release()
		return rw.call_internal(r, input, true)
	}
	token := r.fiber.Cookies(r.config.Session.StickeyCookie.Name)
	if token == "" {
		ref, err := r.NewSession(rw.options.Session.Name, rw.options.Session.UseResource)
		if err != nil {
			return zero, err
		}
		token, err = encodeSession(r, sessionToken{NodeIP: ref.NodeIP, NodeID: ref.NodeID, Name: ref.Name, SessionID: ref.ID, Generation: ref.Generation, CreateAt: time.Now().Unix()})
		if err != nil {
			return zero, err
		}
	}
	decoded, err := decodeSession(r, token)
	if err != nil {
		return zero, err
	}
	if decoded.Name != rw.options.Session.Name {
		return zero, errors.New("invalid session resource")
	}
	ref := SessionRef{ID: decoded.SessionID, Name: decoded.Name, NodeID: decoded.NodeID, NodeIP: decoded.NodeIP, Generation: decoded.Generation}
	// A forwarded request never forwards again. A wrong destination reports a
	// pre-execution mismatch; only that response permits replay at a new address.
	forwarded := r.fiber.Get("X-Allino-Sticky") != ""
	for attempt := 0; attempt < 2; attempt++ {
		if ref.NodeID == r.server.sessionNodeID() || forwarded {
			if err := r.BindSession(ref); err != nil {
				return zero, err
			}
			release, err := r.prepareFunctionSession(rw.options.Session)
			if err == nil {
				defer release()
				current, _ := r.SessionReference()
				updated, err := encodeSession(r, sessionToken{NodeIP: current.NodeIP, NodeID: current.NodeID, Name: current.Name, SessionID: current.ID, Generation: current.Generation, CreateAt: time.Now().Unix()})
				if err != nil {
					return zero, err
				}
				r.fiber.Response().Header.SetCookie(r.config.Session.StickeyCookie.ToFasthttpCookie(updated))
				return rw.call_internal(r, input, false)
			}
			if !errors.Is(err, ErrSessionWrongNode) {
				return zero, err
			}
			if forwarded {
				r.fiber.Set("X-Allino-Session-Mismatch", "1")
				r.fiber.Status(409)
				return zero, ErrNoOp
			}
		} else {
			if !allowedSessionHost(r, ref.NodeIP) {
				return zero, errors.New("session proxy host is not allowed")
			}
			err = fiberProxy(r.fiber, getHostClient(ref.NodeIP))
			if err == nil {
				return zero, ErrNoOp
			}
			// A transport error may follow execution. Never replay an ambiguous request.
			if !errors.Is(err, ErrSessionWrongNode) && !sessionConnectFailure(err) {
				return zero, err
			}
		}
		current, _, _, err := r.lookupSession(ref.ID)
		if err != nil {
			return zero, err
		}
		// Retain the caller's generation so relocation/restart cannot hide loss.
		current.Generation = ref.Generation
		ref = current
	}
	return zero, errors.New("session routing did not converge")
}

// Only a failure before a connection exists establishes that no handler ran.
func sessionConnectFailure(err error) bool {
	var op *net.OpError
	return (errors.As(err, &op) && op.Op == "dial") || errors.Is(err, fasthttp.ErrDialTimeout)
}

func allowedSessionHost(r *Runtime, host string) bool {
	if slices.Contains(r.config.Session.ProxyableHosts, host) {
		return true
	}
	for _, re := range r.config.Session.ProxyableHostsRegex {
		if re.MatchString(host) {
			return true
		}
	}
	return false
}

func fiberProxy(c *fiber.Ctx, hostclient *fasthttp.HostClient) error {
	srcReq := &c.Context().Request

	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)

	srcReq.CopyTo(req)
	req.SetRequestURIBytes(srcReq.URI().RequestURI())
	req.URI().SetHost(hostclient.Addr)
	req.Header.Set("X-Allino-Sticky", "1")

	resp := fasthttp.AcquireResponse()
	// ⚠️ Releaseは defer しない（ストリーム中に使うため）

	// ストリームモード
	err := hostclient.Do(req, resp)
	if err != nil {
		fasthttp.ReleaseResponse(resp)
		return err
	}

	// ヘッダ先にコピー
	if resp.StatusCode() == 409 && string(resp.Header.Peek("X-Allino-Session-Mismatch")) == "1" {
		fasthttp.ReleaseResponse(resp)
		return ErrSessionWrongNode
	}
	resp.Header.CopyTo(&c.Context().Response.Header)
	c.Status(resp.StatusCode())

	// ボディをストリームで流す
	bodyStream := resp.BodyStream()
	if bodyStream != nil {
		// Release the pooled response only after streaming has completed.

		// Fiber に直接ストリームセット
		c.Context().SetBodyStreamWriter(func(w *bufio.Writer) {
			defer fasthttp.ReleaseResponse(resp)
			_, _ = io.Copy(w, bodyStream)
		})
	} else {
		// fallback（小さいレスポンス）
		_, _ = c.Context().Write(resp.Body())
		fasthttp.ReleaseResponse(resp)
	}

	return nil
}

func (s *Server) NodeIP() string {
	if s.nodeip != "" {
		return s.nodeip
	}

	if s.Config.Session.NodeIP != "" {
		return s.Config.Session.NodeIP
	}

	if s.Config.Session.NodeIPEnv != "" {
		val, ok := s.Env[s.Config.Session.NodeIPEnv]
		if ok {
			s.nodeip = val
			return val
		}
	}

	host, port, err := net.SplitHostPort(s.Config.Bind)
	if err != nil {
		return ""
	}

	if host == "" || host == "0.0.0.0" {
		host = getLocalIP()
		if host == "" {
			host = "localhost" // fallback
		}
	}

	val := net.JoinHostPort(host, port)
	s.nodeip = val
	return val
}

func getLocalIP() string {
	ifaces, err := net.Interfaces()
	if err != nil {
		return ""
	}

	for _, iface := range ifaces {
		// down or loopback は除外
		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
			continue
		}

		addrs, err := iface.Addrs()
		if err != nil {
			continue
		}

		for _, addr := range addrs {
			ipNet, ok := addr.(*net.IPNet)
			if !ok {
				continue
			}

			ip := ipNet.IP
			if ip.IsLoopback() || ip.To4() == nil {
				continue
			}

			return ip.String()
		}
	}

	return ""
}

type sessionToken struct {
	NodeIP     string `json:"n"`
	NodeID     string `json:"node"`
	Generation int64  `json:"g"`
	Name       string `json:"r"`
	SessionID  string `json:"s"`
	CreateAt   int64  `json:"c,omitempty"`
}

func encodeSession(r *Runtime, data sessionToken) (string, error) {
	buf, err := json.Marshal(data)
	if err != nil {
		return "", err
	}

	key := sha256.Sum256([]byte(r.config.Session.Secret))
	ebuf, err := cryptino.EncryptByGCM(key[:], buf)
	if err != nil {
		return "", err
	}

	return base64.RawURLEncoding.EncodeToString(ebuf), nil
}

var ErrSessionExpired = NewError("session expired")

func decodeSession(r *Runtime, token string) (*sessionToken, error) {
	key := sha256.Sum256([]byte(r.config.Session.Secret))
	ebuf, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return nil, err
	}
	buf, err := cryptino.DecryptByGCM(key[:], ebuf)
	if err != nil {
		return nil, err
	}
	// decrypt and decode session
	var data sessionToken
	err = json.Unmarshal(buf, &data)
	if err != nil {
		return nil, err
	}

	if r.config.Session.Expire > 0 {
		if time.Now().After(time.Unix(data.CreateAt, 0).Add(r.config.Session.Expire)) {
			return nil, ErrSessionExpired
		}
	}

	return &data, nil
}
