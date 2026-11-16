package allino

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
)

// KeyScope controls result identity, independently of authentication and ACLs.
// The zero value preserves existing global job and cache keys.
type KeyScope string

const (
	KeyScopeGlobal KeyScope = "global"
	KeyScopeTenant KeyScope = "tenant"
	KeyScopeUser   KeyScope = "user"
)

// PrincipalKind distinguishes an explicit service identity from a user or anonymous caller.
func (r *Runtime) PrincipalKind() string {
	if _, _, _, err := r.User(); err != nil {
		return "anonymous"
	}
	if r.cache.servicePrincipal {
		return "service"
	}
	return "user"
}

// AssumeService establishes a trusted service identity. Transport origin alone
// (CLI, Cron, or Job) never grants an authenticated identity.
func (r *Runtime) AssumeService(id, name string) {
	r.AssumeUser(id, name, false)
	r.cache.servicePrincipal = true
}

func (r *Runtime) checkAuthentication(opt *Option) error {
	if opt.RequireAuth {
		uid, _, _, err := r.User()
		if err != nil {
			return err
		}
		if uid == "" {
			return ErrNotLoggedIn
		}
	}
	return nil
}

func (r *Runtime) scopedJobMarker(opt *Option, marker string) (string, error) {
	if r.sessionRef != nil && !opt.Job.DetachedSession {
		data, _ := json.Marshal([]string{r.sessionRef.Name, r.sessionRef.ID})
		sum := sha256.Sum256(data)
		suffix := "session-" + hex.EncodeToString(sum[:])
		if marker != "" {
			marker += "."
		}
		marker += suffix
	}
	scope := opt.Job.KeyScope
	if scope == "" || scope == KeyScopeGlobal {
		return marker, nil
	}
	uid, _, _, err := r.User()
	if err != nil {
		return "", err
	}
	if uid == "" {
		return "", ErrNotLoggedIn
	}
	tenant, err := r.Claim(r.tenantClaimName())
	if scope == KeyScopeTenant && (err != nil || tenant == "") {
		return "", fmt.Errorf("tenant key scope requires a tenant claim")
	}
	if scope != KeyScopeTenant && scope != KeyScopeUser {
		return "", fmt.Errorf("unknown job key scope: %s", scope)
	}
	// Include tenant in user scope, even if user IDs are only unique within a tenant.
	parts := []string{string(scope), tenant}
	if scope == KeyScopeUser {
		parts = append(parts, r.PrincipalKind(), uid)
	}
	data, _ := json.Marshal(parts)
	sum := sha256.Sum256(data)
	suffix := "scope-" + hex.EncodeToString(sum[:])
	if marker != "" {
		suffix = marker + "." + suffix
	}
	return suffix, nil
}

func (r *Runtime) tenantClaimName() string {
	if r.config.Casbin.TenantClaim != "" {
		return r.config.Casbin.TenantClaim
	}
	return "tenant"
}

func (r *Runtime) checkJobKeyScope(opt *Option, key string) error {
	marker, err := r.scopedJobMarker(opt, "")
	if err != nil {
		return err
	}
	if marker != "" && !strings.HasSuffix(key, "."+marker) {
		return ErrACLForbidden
	}
	return nil
}
