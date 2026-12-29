package auth

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"fmt"
	"net/http"
	"strings"

	"tgdb/internal/types"
)

// Role identifies the authorization level of an authenticated request.
type Role string

const (
	RoleService Role = "service_role"
	RoleAnon    Role = "anon"
)

// Config configures API key authentication and Studio access behavior.
type Config struct {
	ServiceKey           string
	AnonKey              string
	AllowAnonymousStudio bool
	AllowQueryAPIKey     bool // default false: reject ?apikey= unless explicitly enabled
}

type roleContextKey struct{}

// WithRole attaches an authenticated Role to ctx.
func WithRole(ctx context.Context, role Role) context.Context {
	return context.WithValue(ctx, roleContextKey{}, role)
}

// RoleFromContext retrieves the authenticated Role from ctx, if present.
func RoleFromContext(ctx context.Context) (Role, bool) {
	if ctx == nil {
		return "", false
	}
	r, ok := ctx.Value(roleContextKey{}).(Role)
	return r, ok
}

// Authenticator validates incoming API keys using constant-time SHA-256 digest
// comparison and enforces per-table ACL policies.
type Authenticator struct {
	cfg Config
}

// New creates a new Authenticator with the provided configuration.
func New(cfg Config) *Authenticator {
	return &Authenticator{cfg: cfg}
}

// AllowAnonymousStudio reports whether Studio access is allowed without a key.
func (a *Authenticator) AllowAnonymousStudio() bool {
	if a == nil {
		return false
	}
	return a.cfg.AllowAnonymousStudio
}

// AllowQueryAPIKey reports whether ?apikey= query parameter authentication is enabled.
func (a *Authenticator) AllowQueryAPIKey() bool {
	if a == nil {
		return false
	}
	return a.cfg.AllowQueryAPIKey
}

// Authenticate extracts an API key from Authorization Bearer, apikey header,
// or (when AllowQueryAPIKey is enabled) ?apikey= query parameter and validates
// it in constant time using SHA-256 digests so key length is never leaked.
func (a *Authenticator) Authenticate(r *http.Request) (Role, error) {
	if a == nil || r == nil {
		return "", fmt.Errorf("%w: missing authenticator or request", types.ErrUnauthorized)
	}
	key := extractKey(r, a.cfg.AllowQueryAPIKey)
	if key == "" {
		return "", fmt.Errorf("%w: missing api key", types.ErrUnauthorized)
	}
	if constantTimeEqual(key, a.cfg.ServiceKey) {
		return RoleService, nil
	}
	if constantTimeEqual(key, a.cfg.AnonKey) {
		return RoleAnon, nil
	}
	return "", fmt.Errorf("%w: invalid api key", types.ErrUnauthorized)
}

// CanReadTable reports whether role may read from schema.
func (a *Authenticator) CanReadTable(role Role, schema *types.TableSchema) bool {
	if role == RoleService {
		return true
	}
	if role == RoleAnon && schema != nil {
		return schema.ACL.PublicRead
	}
	return false
}

// CanWriteTable reports whether role may mutate rows in schema.
func (a *Authenticator) CanWriteTable(role Role, schema *types.TableSchema) bool {
	if role == RoleService {
		return true
	}
	if role == RoleAnon && schema != nil {
		return schema.ACL.PublicWrite
	}
	return false
}

func extractKey(r *http.Request, allowQuery bool) string {
	if authz := strings.TrimSpace(r.Header.Get("Authorization")); authz != "" {
		if len(authz) > 7 && strings.EqualFold(authz[:7], "Bearer ") {
			if tok := strings.TrimSpace(authz[7:]); tok != "" {
				return tok
			}
		}
	}
	if k := strings.TrimSpace(r.Header.Get("apikey")); k != "" {
		return k
	}
	if allowQuery && r.URL != nil {
		if k := strings.TrimSpace(r.URL.Query().Get("apikey")); k != "" {
			return k
		}
	}
	return ""
}

// constantTimeEqual compares SHA-256 digests in constant time so key length is never leaked.
func constantTimeEqual(provided, expected string) bool {
	if len(expected) == 0 || len(provided) == 0 {
		return false
	}
	pSum := sha256.Sum256([]byte(provided))
	eSum := sha256.Sum256([]byte(expected))
	return subtle.ConstantTimeCompare(pSum[:], eSum[:]) == 1
}
