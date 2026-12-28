package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"tgdb/internal/auth"
	"tgdb/internal/realtime"
	"tgdb/internal/storage"
	"tgdb/internal/transport"
	"tgdb/internal/types"
)

// Server exposes TGDB's Admin, PostgREST-style REST, Storage, Realtime,
// and Embedded Web Studio HTTP endpoints.
type Server struct {
	eng           types.Engine
	tr            transport.Transport
	store         *storage.Service
	rt            *realtime.Hub
	authn         *auth.Authenticator
	studioHandler http.Handler
	handler       http.Handler
}

// NewServer constructs a configured HTTP API Server.
func NewServer(
	eng types.Engine,
	tr transport.Transport,
	store *storage.Service,
	rt *realtime.Hub,
	authn *auth.Authenticator,
	studioHandler http.Handler,
) *Server {
	s := &Server{
		eng:           eng,
		tr:            tr,
		store:         store,
		rt:            rt,
		authn:         authn,
		studioHandler: studioHandler,
	}
	s.handler = s.buildHandler()
	return s
}

// Handler returns the root http.Handler (with CORS middleware applied).
func (s *Server) Handler() http.Handler {
	return s.handler
}

// ServeHTTP implements http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.handler.ServeHTTP(w, r)
}

func (s *Server) buildHandler() http.Handler {
	mux := http.NewServeMux()

	// Health & root redirect
	mux.HandleFunc("GET /health", s.handleHealth)
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/studio/", http.StatusFound)
	})

	// Embedded Web Studio
	if s.studioHandler != nil {
		mux.HandleFunc("GET /studio", func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "/studio/", http.StatusMovedPermanently)
		})
		mux.Handle("/studio/", http.StripPrefix("/studio", s.studioHandler))
	}

	// Admin v1 (service_role only)
	mux.HandleFunc("GET /admin/v1/tables", s.handleAdminListTables)
	mux.HandleFunc("POST /admin/v1/tables", s.handleAdminCreateTable)
	mux.HandleFunc("GET /admin/v1/tables/{name}", s.handleAdminGetTable)
	mux.HandleFunc("PATCH /admin/v1/tables/{name}", s.handleAdminAlterTable)
	mux.HandleFunc("DELETE /admin/v1/tables/{name}", s.handleAdminDropTable)
	mux.HandleFunc("POST /admin/v1/checkpoint", s.handleAdminCheckpoint)
	mux.HandleFunc("GET /admin/v1/stats", s.handleAdminStats)

	// PostgREST-style REST v1
	mux.HandleFunc("GET /rest/v1/{table}", s.handleRestSelect)
	mux.HandleFunc("POST /rest/v1/{table}", s.handleRestInsert)
	mux.HandleFunc("PATCH /rest/v1/{table}", s.handleRestUpdate)
	mux.HandleFunc("DELETE /rest/v1/{table}", s.handleRestDelete)

	// Storage v1
	mux.HandleFunc("GET /storage/v1/bucket", s.handleStorageListBuckets)
	mux.HandleFunc("POST /storage/v1/bucket", s.handleStorageCreateBucket)
	mux.HandleFunc("DELETE /storage/v1/bucket/{bucket}", s.handleStorageDeleteBucket)
	mux.HandleFunc("GET /storage/v1/object/list/{bucket}", s.handleStorageListObjects)
	mux.HandleFunc("POST /storage/v1/object/{bucket}/{path...}", s.handleStorageUploadObject)
	mux.HandleFunc("PUT /storage/v1/object/{bucket}/{path...}", s.handleStorageUploadObject)
	mux.HandleFunc("GET /storage/v1/object/{bucket}/{path...}", s.handleStorageDownloadObject)
	mux.HandleFunc("DELETE /storage/v1/object/{bucket}/{path...}", s.handleStorageDeleteObject)

	// Realtime v1
	mux.HandleFunc("GET /realtime/v1/sse", s.handleRealtimeSSE)
	mux.HandleFunc("GET /realtime/v1/ws", s.handleRealtimeWS)

	return withCORS(mux)
}

func withCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS, HEAD")
		w.Header().Set("Access-Control-Allow-Headers", "Authorization, apikey, Content-Type, Prefer, X-TGDB-Durability, X-TGDB-Version, If-Match")
		w.Header().Set("Access-Control-Expose-Headers", "Content-Range, X-Total-Count")

		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) authenticate(r *http.Request) (auth.Role, error) {
	if s.authn == nil {
		return auth.RoleService, nil
	}
	return s.authn.Authenticate(r)
}

func (s *Server) requireService(r *http.Request) (auth.Role, error) {
	role, err := s.authenticate(r)
	if err != nil {
		return "", err
	}
	if role != auth.RoleService {
		return "", types.ErrForbidden
	}
	return role, nil
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

type errorBody struct {
	Error string `json:"error"`
	Code  string `json:"code"`
}

func writeError(w http.ResponseWriter, err error) {
	status, code := mapError(err)
	msg := "internal server error"
	if err != nil {
		msg = err.Error()
	}
	writeJSON(w, status, errorBody{
		Error: msg,
		Code:  code,
	})
}

func mapError(err error) (int, string) {
	if err == nil {
		return http.StatusOK, "ok"
	}
	switch {
	case errors.Is(err, types.ErrValidation):
		return http.StatusBadRequest, "validation_error"
	case errors.Is(err, types.ErrUnauthorized):
		return http.StatusUnauthorized, "unauthorized"
	case errors.Is(err, types.ErrForbidden):
		return http.StatusForbidden, "forbidden"
	case errors.Is(err, types.ErrTableNotFound):
		return http.StatusNotFound, "table_not_found"
	case errors.Is(err, types.ErrNotFound):
		return http.StatusNotFound, "not_found"
	case errors.Is(err, types.ErrTableExists):
		return http.StatusConflict, "table_exists"
	case errors.Is(err, types.ErrForeignKey):
		return http.StatusConflict, "foreign_key_violation"
	case errors.Is(err, types.ErrEpochMismatch):
		return http.StatusConflict, "epoch_mismatch"
	case errors.Is(err, types.ErrCheckpointPinClobbered):
		return http.StatusConflict, "checkpoint_pin_clobbered"
	case errors.Is(err, types.ErrConflict):
		return http.StatusConflict, "conflict"
	case errors.Is(err, types.ErrPayloadTooLarge):
		return http.StatusRequestEntityTooLarge, "payload_too_large"
	case errors.Is(err, types.ErrRateLimited):
		return http.StatusTooManyRequests, "rate_limited"
	default:
		return http.StatusInternalServerError, "internal_error"
	}
}

func hasPrefer(r *http.Request, directive string) bool {
	want := strings.ToLower(strings.TrimSpace(directive))
	for _, hdr := range r.Header.Values("Prefer") {
		for _, part := range strings.Split(hdr, ",") {
			if strings.EqualFold(strings.TrimSpace(part), want) {
				return true
			}
		}
	}
	return false
}
