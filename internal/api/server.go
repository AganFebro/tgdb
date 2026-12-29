package api

import (
	"bufio"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	"tgdb/internal/auth"
	"tgdb/internal/metrics"
	"tgdb/internal/realtime"
	"tgdb/internal/storage"
	"tgdb/internal/transport"
	"tgdb/internal/types"
)

var (
	reqIDFallback atomic.Uint64
	botTokenLogRe = regexp.MustCompile(`/bot[^/\s"']+/`)
)

// ServerConfig configures production security, CORS, rate-limiting, Studio
// exposure, and telemetry options for the HTTP API server.
type ServerConfig struct {
	AllowedOrigins []string           // empty => no wildcard '*' CORS; same-origin/deny cross-origin
	TrustedProxies []string           // CIDR or IP strings allowed to supply X-Forwarded-For
	RateLimitRPS   float64            // per-IP RPS (0 = disabled; e.g. 60 in prod)
	RateLimitBurst int                // per-IP burst (default 120)
	DisableStudio  bool               // when true, /studio/ returns 404
	Metrics        *metrics.Collector // optional HTTP telemetry recorder
	ExposeMetrics  bool               // when true, exposes GET /metrics (requires service_role!)
}

// Server exposes TGDB's Admin, PostgREST-style REST, Storage, Realtime,
// Metrics, and Embedded Web Studio HTTP endpoints.
type Server struct {
	eng           types.Engine
	tr            transport.Transport
	store         *storage.Service
	rt            *realtime.Hub
	authn         *auth.Authenticator
	studioHandler http.Handler
	cfg           ServerConfig
	allowedOrig   map[string]bool
	allowAllOrig  bool
	rateLimiter   *ipRateLimiter
	handler       http.Handler
}

// NewServer constructs a configured HTTP API Server with safe production defaults.
func NewServer(
	eng types.Engine,
	tr transport.Transport,
	store *storage.Service,
	rt *realtime.Hub,
	authn *auth.Authenticator,
	studioHandler http.Handler,
) *Server {
	return NewServerWithConfig(eng, tr, store, rt, authn, studioHandler, ServerConfig{})
}

// NewServerWithConfig constructs a configured HTTP API Server using cfg.
func NewServerWithConfig(
	eng types.Engine,
	tr transport.Transport,
	store *storage.Service,
	rt *realtime.Hub,
	authn *auth.Authenticator,
	studioHandler http.Handler,
	cfg ServerConfig,
) *Server {
	allowedOrig := make(map[string]bool, len(cfg.AllowedOrigins))
	allowAll := false
	for _, o := range cfg.AllowedOrigins {
		o = strings.TrimSpace(o)
		if o == "" {
			continue
		}
		if o == "*" {
			allowAll = true
			continue
		}
		allowedOrig[o] = true
	}

	s := &Server{
		eng:           eng,
		tr:            tr,
		store:         store,
		rt:            rt,
		authn:         authn,
		studioHandler: studioHandler,
		cfg:           cfg,
		allowedOrig:   allowedOrig,
		allowAllOrig:  allowAll,
		rateLimiter:   newIPRateLimiter(cfg.RateLimitRPS, cfg.RateLimitBurst, cfg.TrustedProxies),
	}
	s.handler = s.buildHandler()
	return s
}

// Handler returns the root http.Handler (with security, CORS, rate-limit, and metrics middleware applied).
func (s *Server) Handler() http.Handler {
	return s.handler
}

// ServeHTTP implements http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.handler.ServeHTTP(w, r)
}

func (s *Server) buildHandler() http.Handler {
	mux := http.NewServeMux()

	// Health & probes
	mux.HandleFunc("GET /health", s.handleHealth)
	mux.HandleFunc("GET /health/live", s.handleHealthLive)
	mux.HandleFunc("GET /health/ready", s.handleHealthReady)

	// Prometheus metrics (opt-in, service_role only)
	if s.cfg.ExposeMetrics && s.cfg.Metrics != nil {
		mux.HandleFunc("GET /metrics", s.handleMetrics)
	}

	// Embedded Web Studio (honors DisableStudio and authn.AllowAnonymousStudio)
	if !s.cfg.DisableStudio && s.studioHandler != nil {
		mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "/studio/", http.StatusFound)
		})
		mux.HandleFunc("GET /studio", func(w http.ResponseWriter, r *http.Request) {
			if s.authn != nil && !s.authn.AllowAnonymousStudio() {
				if _, err := s.authenticate(r); err != nil {
					writeError(w, err)
					return
				}
			}
			http.Redirect(w, r, "/studio/", http.StatusMovedPermanently)
		})
		stripped := http.StripPrefix("/studio", s.studioHandler)
		mux.Handle("/studio/", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if s.authn != nil && !s.authn.AllowAnonymousStudio() {
				if _, err := s.authenticate(r); err != nil {
					writeError(w, err)
					return
				}
			}
			stripped.ServeHTTP(w, r)
		}))
	}

	// Admin v1 (service_role only)
	mux.HandleFunc("GET /admin/v1/tables", s.handleAdminListTables)
	mux.HandleFunc("POST /admin/v1/tables", s.handleAdminCreateTable)
	mux.HandleFunc("GET /admin/v1/tables/{name}", s.handleAdminGetTable)
	mux.HandleFunc("PATCH /admin/v1/tables/{name}", s.handleAdminAlterTable)
	mux.HandleFunc("DELETE /admin/v1/tables/{name}", s.handleAdminDropTable)
	mux.HandleFunc("POST /admin/v1/checkpoint", s.handleAdminCheckpoint)
	mux.HandleFunc("POST /admin/v1/rekey", s.handleAdminRekey)
	mux.HandleFunc("GET /admin/v1/stats", s.handleAdminStats)

	// PostgREST-style REST v1 & atomic multi-table transactions
	mux.HandleFunc("POST /rest/v1/tx", s.handleRestTx)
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

	var h http.Handler = mux
	if s.rateLimiter != nil {
		h = s.withRateLimit(h)
	}
	h = s.withCORSAndSecurity(h)
	if s.cfg.Metrics != nil {
		h = s.withMetrics(h)
	}
	return h
}

func (s *Server) withCORSAndSecurity(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Referrer-Policy", "no-referrer")

		origin := strings.TrimSpace(r.Header.Get("Origin"))
		originAllowed := false
		if s.allowAllOrig {
			w.Header().Set("Access-Control-Allow-Origin", "*")
			originAllowed = true
		} else if origin != "" && s.allowedOrig[origin] {
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Add("Vary", "Origin")
			originAllowed = true
		}

		if originAllowed {
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS, HEAD")
			w.Header().Set("Access-Control-Allow-Headers", "Authorization, apikey, Content-Type, Prefer, X-TGDB-Durability, X-TGDB-Version, If-Match, If-None-Match")
			w.Header().Set("Access-Control-Expose-Headers", "Content-Range, X-Total-Count, ETag")
		}

		if r.Method == http.MethodOptions {
			if origin != "" && !originAllowed {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if hasUnsafePath(r) {
			writeError(w, fmt.Errorf("%w: invalid request path", types.ErrValidation))
			return
		}
		next.ServeHTTP(w, r)
	})
}

// hasUnsafePath rejects path traversal segments (".."), backslashes, and NUL
// bytes before http.ServeMux can clean and issue 301/307 redirects.
func hasUnsafePath(r *http.Request) bool {
	if r == nil || r.URL == nil {
		return false
	}
	candidates := []string{r.URL.Path}
	if r.URL.RawPath != "" {
		candidates = append(candidates, r.URL.RawPath)
	}
	if r.RequestURI != "" {
		rawURI := r.RequestURI
		if q := strings.IndexByte(rawURI, '?'); q >= 0 {
			rawURI = rawURI[:q]
		}
		candidates = append(candidates, rawURI)
	}
	for _, raw := range candidates {
		low := strings.ToLower(raw)
		if strings.ContainsRune(raw, 0) || strings.Contains(low, "%00") ||
			strings.ContainsRune(raw, '\\') || strings.Contains(low, "%5c") {
			return true
		}
		// Check both raw segments and unescaped segments for "..".
		for _, seg := range strings.Split(raw, "/") {
			if seg == ".." {
				return true
			}
			if unesc, err := url.PathUnescape(seg); err == nil {
				if strings.ContainsRune(unesc, 0) || strings.ContainsRune(unesc, '\\') {
					return true
				}
				for _, sub := range strings.Split(unesc, "/") {
					if sub == ".." {
						return true
					}
				}
			}
		}
	}
	return false
}

func (s *Server) withRateLimit(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !s.rateLimiter.allow(r) {
			w.Header().Set("Retry-After", "1")
			writeError(w, types.ErrRateLimited)
			return
		}
		next.ServeHTTP(w, r)
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
}

func (r *statusRecorder) WriteHeader(code int) {
	if !r.wroteHeader {
		r.status = code
		r.wroteHeader = true
	}
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Write(b []byte) (int, error) {
	if !r.wroteHeader {
		r.status = http.StatusOK
		r.wroteHeader = true
	}
	return r.ResponseWriter.Write(b)
}

func (r *statusRecorder) Flush() {
	if f, ok := r.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (r *statusRecorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	h, ok := r.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, errors.New("hijacking not supported")
	}
	return h.Hijack()
}

func (r *statusRecorder) Unwrap() http.ResponseWriter {
	return r.ResponseWriter
}

func (s *Server) withMetrics(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		s.cfg.Metrics.RecordHTTP(r.Method, routeGroup(r.URL.Path), rec.status, time.Since(start))
	})
}

func routeGroup(p string) string {
	switch {
	case p == "/health" || p == "/health/live" || p == "/health/ready" || p == "/metrics":
		return p
	case p == "/rest/v1/tx":
		return "/rest/v1/tx"
	case strings.HasPrefix(p, "/rest/v1/"):
		return "/rest/v1/{table}"
	case p == "/admin/v1/tables" || p == "/admin/v1/checkpoint" || p == "/admin/v1/rekey" || p == "/admin/v1/stats":
		return p
	case strings.HasPrefix(p, "/admin/v1/tables/"):
		return "/admin/v1/tables/{name}"
	case strings.HasPrefix(p, "/storage/v1/bucket"):
		return "/storage/v1/bucket"
	case strings.HasPrefix(p, "/storage/v1/object/list/"):
		return "/storage/v1/object/list"
	case strings.HasPrefix(p, "/storage/v1/object/"):
		return "/storage/v1/object"
	case p == "/realtime/v1/sse" || p == "/realtime/v1/ws":
		return p
	case p == "/studio" || strings.HasPrefix(p, "/studio/"):
		return "/studio"
	default:
		return "other"
	}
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
	Error     string `json:"error"`
	Code      string `json:"code"`
	RequestID string `json:"request_id,omitempty"`
}

func newRequestID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err == nil {
		return hex.EncodeToString(b[:])
	}
	return fmt.Sprintf("req-%d", reqIDFallback.Add(1))
}

func writeError(w http.ResponseWriter, err error) {
	status, code := mapError(err)
	if status == http.StatusInternalServerError {
		reqID := newRequestID()
		sanitized := ""
		if err != nil {
			sanitized = botTokenLogRe.ReplaceAllString(err.Error(), "/bot<redacted>/")
		}
		slog.Error("internal api error", "request_id", reqID, "err", sanitized)
		writeJSON(w, status, errorBody{
			Error:     "internal server error",
			Code:      code,
			RequestID: reqID,
		})
		return
	}
	if errors.Is(err, types.ErrFenced) {
		writeJSON(w, status, errorBody{
			Error: "instance fenced due to higher epoch",
			Code:  code,
		})
		return
	}
	msg := "request failed"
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
	case errors.Is(err, types.ErrFenced):
		return http.StatusServiceUnavailable, "fenced"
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
