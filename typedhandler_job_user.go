package allino

import "encoding/json"

// jobUser is a snapshot of the authenticated caller, not a bearer token.
// It is not exposed in JobStore responses; KeyScope independently selects identity.
type jobUser struct {
	UID          string `json:"uid"`
	Name         string `json:"name"`
	Writable     bool   `json:"writable"`
	AuthorizedBy string `json:"authorized_by"`
	Kind         string `json:"kind,omitempty"`
	TenantClaim  string `json:"tenant_claim,omitempty"`
	Tenant       string `json:"tenant,omitempty"`
}

func (r *Runtime) snapshotJobUser() *jobUser {
	uid, name, writable, err := r.User()
	if err != nil {
		return nil
	}
	user := &jobUser{UID: uid, Name: name, Writable: writable, AuthorizedBy: r.AuthorizedBy(), Kind: r.PrincipalKind()}
	if tenant, err := r.Claim(r.tenantClaimName()); err == nil && tenant != "" {
		user.TenantClaim = r.tenantClaimName()
		user.Tenant = tenant
	}
	return user
}

func (r *Runtime) restoreJobUser(user *jobUser) {
	if user == nil {
		return
	}
	r.AssumeUser(user.UID, user.Name, user.Writable)
	r.cache.authorizedBy = user.AuthorizedBy
	r.cache.servicePrincipal = user.Kind == "service"
	if user.TenantClaim != "" {
		body, _ := json.Marshal(map[string]string{user.TenantClaim: user.Tenant})
		r.cache.cachedJWTBody = body
	}
}

func encodeJobUser(user *jobUser) any {
	if user == nil {
		return nil
	}
	data, _ := json.Marshal(user) // Only strings and a bool; marshaling cannot fail.
	return string(data)
}
