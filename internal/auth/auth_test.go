package auth

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"tgdb/internal/types"
)

func TestAuthenticateSources(t *testing.T) {
	a := New(Config{
		ServiceKey: "srv_secret_123",
		AnonKey:    "anon_public_456",
	})

	tests := []struct {
		name     string
		req      func() *http.Request
		wantRole Role
		wantErr  error
	}{
		{
			name: "bearer service key",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodGet, "/rest/v1/users", nil)
				r.Header.Set("Authorization", "Bearer srv_secret_123")
				return r
			},
			wantRole: RoleService,
		},
		{
			name: "lowercase bearer scheme",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodGet, "/rest/v1/users", nil)
				r.Header.Set("Authorization", "bearer anon_public_456")
				return r
			},
			wantRole: RoleAnon,
		},
		{
			name: "apikey header",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodGet, "/rest/v1/users", nil)
				r.Header.Set("apikey", "anon_public_456")
				return r
			},
			wantRole: RoleAnon,
		},
		{
			name: "query param apikey",
			req: func() *http.Request {
				return httptest.NewRequest(http.MethodGet, "/realtime/v1/sse?table=users&apikey=srv_secret_123", nil)
			},
			wantRole: RoleService,
		},
		{
			name: "missing key",
			req: func() *http.Request {
				return httptest.NewRequest(http.MethodGet, "/rest/v1/users", nil)
			},
			wantErr: types.ErrUnauthorized,
		},
		{
			name: "wrong key",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodGet, "/rest/v1/users", nil)
				r.Header.Set("apikey", "wrong_key")
				return r
			},
			wantErr: types.ErrUnauthorized,
		},
		{
			name: "wrong length key",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodGet, "/rest/v1/users", nil)
				r.Header.Set("Authorization", "Bearer srv_secret_12")
				return r
			},
			wantErr: types.ErrUnauthorized,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			role, err := a.Authenticate(tc.req())
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("expected error %v, got %v", tc.wantErr, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if role != tc.wantRole {
				t.Fatalf("expected role %q, got %q", tc.wantRole, role)
			}
		})
	}
}

func TestEmptyConfigNeverAuthenticates(t *testing.T) {
	a := New(Config{})
	r := httptest.NewRequest(http.MethodGet, "/rest/v1/users", nil)
	r.Header.Set("apikey", "")
	if _, err := a.Authenticate(r); !errors.Is(err, types.ErrUnauthorized) {
		t.Fatalf("expected ErrUnauthorized, got %v", err)
	}
}

func TestRoleContext(t *testing.T) {
	if _, ok := RoleFromContext(context.Background()); ok {
		t.Fatal("expected no role in empty context")
	}
	if _, ok := RoleFromContext(nil); ok {
		t.Fatal("expected no role in nil context")
	}
	ctx := WithRole(context.Background(), RoleService)
	role, ok := RoleFromContext(ctx)
	if !ok || role != RoleService {
		t.Fatalf("expected RoleService, got %q (ok=%v)", role, ok)
	}
}

func TestTableACLs(t *testing.T) {
	a := New(Config{ServiceKey: "s", AnonKey: "a"})

	privateTable := &types.TableSchema{
		Name: "secrets",
		ACL:  types.TableACL{PublicRead: false, PublicWrite: false},
	}
	readOnlyPublic := &types.TableSchema{
		Name: "posts",
		ACL:  types.TableACL{PublicRead: true, PublicWrite: false},
	}
	rwPublic := &types.TableSchema{
		Name: "comments",
		ACL:  types.TableACL{PublicRead: true, PublicWrite: true},
	}

	if !a.CanReadTable(RoleService, privateTable) || !a.CanWriteTable(RoleService, privateTable) {
		t.Fatal("service role must always be allowed to read/write private tables")
	}
	if !a.CanReadTable(RoleService, nil) || !a.CanWriteTable(RoleService, nil) {
		t.Fatal("service role must always be allowed even with nil schema")
	}

	if a.CanReadTable(RoleAnon, privateTable) || a.CanWriteTable(RoleAnon, privateTable) {
		t.Fatal("anon must not access private table")
	}
	if !a.CanReadTable(RoleAnon, readOnlyPublic) || a.CanWriteTable(RoleAnon, readOnlyPublic) {
		t.Fatal("anon must only read read-only public table")
	}
	if !a.CanReadTable(RoleAnon, rwPublic) || !a.CanWriteTable(RoleAnon, rwPublic) {
		t.Fatal("anon must be able to read and write public rw table")
	}
	if a.CanReadTable(RoleAnon, nil) || a.CanWriteTable(RoleAnon, nil) {
		t.Fatal("anon must be denied for nil schema")
	}
}
