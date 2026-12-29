package realtime

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"tgdb/internal/types"
)

const (
	defaultPingInterval   = 25 * time.Second
	defaultWriteTimeout   = 10 * time.Second
	defaultMaxConnections = 500
	defaultMaxConnsPerIP  = 32
	defaultMaxSubsPerConn = 64
)

// HubConfig configures WebSocket origin enforcement and connection limits for Hub.
type HubConfig struct {
	AllowedOrigins []string // empty => same-origin check (or allow when Origin header absent)
	MaxConnections int      // default 500
	MaxConnsPerIP  int      // default 32
}

// Hub bridges types.Engine change subscriptions to SSE and WebSocket clients.
type Hub struct {
	eng          types.Engine
	cfg          HubConfig
	PingInterval time.Duration
	WriteTimeout time.Duration
	upgrader     websocket.Upgrader

	activeConns atomic.Int64
	ipMu        sync.Mutex
	ipConns     map[string]int
}

// NewHub constructs a Realtime Hub backed by eng with default security settings.
func NewHub(eng types.Engine) *Hub {
	return NewHubWithConfig(eng, HubConfig{})
}

// NewHubWithConfig constructs a Realtime Hub backed by eng with custom origin
// and connection limit policies.
func NewHubWithConfig(eng types.Engine, cfg HubConfig) *Hub {
	if cfg.MaxConnections <= 0 {
		cfg.MaxConnections = defaultMaxConnections
	}
	if cfg.MaxConnsPerIP <= 0 {
		cfg.MaxConnsPerIP = defaultMaxConnsPerIP
	}
	allowed := make([]string, 0, len(cfg.AllowedOrigins))
	for _, o := range cfg.AllowedOrigins {
		if trimmed := strings.TrimSpace(o); trimmed != "" {
			allowed = append(allowed, trimmed)
		}
	}
	cfg.AllowedOrigins = allowed

	h := &Hub{
		eng:          eng,
		cfg:          cfg,
		PingInterval: defaultPingInterval,
		WriteTimeout: defaultWriteTimeout,
		ipConns:      make(map[string]int),
	}
	h.upgrader = websocket.Upgrader{
		ReadBufferSize:  4096,
		WriteBufferSize: 4096,
		CheckOrigin:     h.checkOrigin,
	}
	return h
}

// ActiveConnections returns the current number of active SSE + WebSocket clients.
func (h *Hub) ActiveConnections() int64 {
	return h.activeConns.Load()
}

func (h *Hub) pingInterval() time.Duration {
	if h.PingInterval > 0 {
		return h.PingInterval
	}
	return defaultPingInterval
}

func (h *Hub) writeTimeout() time.Duration {
	if h.WriteTimeout > 0 {
		return h.WriteTimeout
	}
	return defaultWriteTimeout
}

func (h *Hub) pongWait() time.Duration {
	return h.pingInterval()*2 + h.writeTimeout()
}

func (h *Hub) checkOrigin(r *http.Request) bool {
	origin := strings.TrimSpace(r.Header.Get("Origin"))
	if origin == "" {
		// Non-browser clients (CLI, server-to-server) omit Origin.
		return true
	}
	u, err := url.Parse(origin)
	if err != nil || u.Host == "" {
		return false
	}
	// Same-origin check against request Host.
	if strings.EqualFold(u.Host, r.Host) {
		return true
	}
	normOrigin := strings.TrimRight(origin, "/")
	for _, allowed := range h.cfg.AllowedOrigins {
		if allowed == "*" {
			return true
		}
		if strings.EqualFold(strings.TrimRight(allowed, "/"), normOrigin) {
			return true
		}
	}
	return false
}

func clientIP(r *http.Request) string {
	addr := strings.TrimSpace(r.RemoteAddr)
	if addr == "" {
		return "unknown"
	}
	if host, _, err := net.SplitHostPort(addr); err == nil && host != "" {
		return host
	}
	return addr
}

func (h *Hub) acquireConn(r *http.Request) (func(), bool) {
	ip := clientIP(r)
	h.ipMu.Lock()
	if int(h.activeConns.Load()) >= h.cfg.MaxConnections || h.ipConns[ip] >= h.cfg.MaxConnsPerIP {
		h.ipMu.Unlock()
		return nil, false
	}
	h.activeConns.Add(1)
	h.ipConns[ip]++
	h.ipMu.Unlock()

	var once sync.Once
	release := func() {
		once.Do(func() {
			h.ipMu.Lock()
			if h.ipConns[ip] <= 1 {
				delete(h.ipConns, ip)
			} else {
				h.ipConns[ip]--
			}
			h.activeConns.Add(-1)
			h.ipMu.Unlock()
		})
	}
	return release, true
}

func normalizeTable(table string) string {
	table = strings.TrimSpace(table)
	if table == "" {
		return "*"
	}
	return table
}

// ServeSSE streams types.ChangeEvent JSON frames over Server-Sent Events.
func (h *Hub) ServeSSE(w http.ResponseWriter, r *http.Request, table string) {
	if _, ok := w.(http.Flusher); !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}

	release, allowed := h.acquireConn(r)
	if !allowed {
		http.Error(w, "too many connections", http.StatusTooManyRequests)
		return
	}
	defer release()

	table = normalizeTable(table)

	// Subscribe before sending the connected event so no events are missed.
	ch, unsub := h.eng.Subscribe(table)
	defer unsub()

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	rc := http.NewResponseController(w)
	writeFrame := func(format string, args ...any) bool {
		_ = rc.SetWriteDeadline(time.Now().Add(h.writeTimeout()))
		if _, err := fmt.Fprintf(w, format, args...); err != nil {
			return false
		}
		if err := rc.Flush(); err != nil {
			return false
		}
		return true
	}

	connPayload, _ := json.Marshal(map[string]string{"table": table})
	if !writeFrame("event: connected\ndata: %s\n\n", connPayload) {
		return
	}

	ticker := time.NewTicker(h.pingInterval())
	defer ticker.Stop()

	ctx := r.Context()
	for {
		select {
		case <-ctx.Done():
			return
		case ev, ok := <-ch:
			if !ok {
				return
			}
			b, err := json.Marshal(ev)
			if err != nil {
				continue
			}
			if !writeFrame("data: %s\n\n", b) {
				return
			}
		case <-ticker.C:
			if !writeFrame(": ping\n\n") {
				return
			}
		}
	}
}

type wsControlMsg struct {
	Action string `json:"action"` // "subscribe" | "unsubscribe"
	Table  string `json:"table"`
}

type wsErrorMsg struct {
	Type  string `json:"type"`
	Error string `json:"error"`
	Table string `json:"table"`
}

type wsSubEntry struct {
	cancel context.CancelFunc
	unsub  func()
}

// ServeWS upgrades the HTTP connection to a WebSocket, enforces authorizeTable
// on the initial table and every dynamic subscribe control message, and streams
// types.ChangeEvent frames.
func (h *Hub) ServeWS(w http.ResponseWriter, r *http.Request, table string, authorizeTable func(string) bool) {
	table = normalizeTable(table)
	if authorizeTable != nil && !authorizeTable(table) {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}

	release, allowed := h.acquireConn(r)
	if !allowed {
		http.Error(w, "too many connections", http.StatusTooManyRequests)
		return
	}
	defer release()

	connCtx, connCancel := context.WithCancel(r.Context())
	defer connCancel()

	outCh := make(chan types.ChangeEvent, 128)
	errCh := make(chan wsErrorMsg, 16)

	var (
		subMu sync.Mutex
		subs  = make(map[string]*wsSubEntry)
	)

	addSub := func(tbl string) bool {
		tbl = normalizeTable(tbl)
		if authorizeTable != nil && !authorizeTable(tbl) {
			return false
		}
		subMu.Lock()
		defer subMu.Unlock()
		if _, exists := subs[tbl]; exists {
			return true
		}
		if len(subs) >= defaultMaxSubsPerConn {
			return false
		}
		if connCtx.Err() != nil {
			return false
		}
		ch, unsub := h.eng.Subscribe(tbl)
		subCtx, subCancel := context.WithCancel(connCtx)
		subs[tbl] = &wsSubEntry{cancel: subCancel, unsub: unsub}
		go func() {
			for {
				select {
				case <-subCtx.Done():
					return
				case ev, ok := <-ch:
					if !ok {
						return
					}
					select {
					case outCh <- ev:
					case <-subCtx.Done():
						return
					}
				}
			}
		}()
		return true
	}

	removeSub := func(tbl string) {
		tbl = normalizeTable(tbl)
		subMu.Lock()
		entry, exists := subs[tbl]
		if exists {
			delete(subs, tbl)
		}
		subMu.Unlock()
		if exists {
			entry.cancel()
			entry.unsub()
		}
	}

	cleanupSubs := func() {
		subMu.Lock()
		entries := make([]*wsSubEntry, 0, len(subs))
		for k, v := range subs {
			entries = append(entries, v)
			delete(subs, k)
		}
		subMu.Unlock()
		for _, e := range entries {
			e.cancel()
			e.unsub()
		}
	}
	defer cleanupSubs()

	// Subscribe to the initial table before upgrading so immediate publishes after Dial are captured.
	addSub(table)

	conn, err := h.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}

	conn.SetReadLimit(64 * 1024)
	pongWait := h.pongWait()
	_ = conn.SetReadDeadline(time.Now().Add(pongWait))
	conn.SetPongHandler(func(string) error {
		return conn.SetReadDeadline(time.Now().Add(pongWait))
	})

	// Reader goroutine handles client control messages and disconnect detection.
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		defer connCancel()
		for {
			_, payload, err := conn.ReadMessage()
			if err != nil {
				return
			}
			_ = conn.SetReadDeadline(time.Now().Add(pongWait))
			var ctrl wsControlMsg
			if err := json.Unmarshal(payload, &ctrl); err != nil {
				continue
			}
			switch strings.ToLower(strings.TrimSpace(ctrl.Action)) {
			case "subscribe":
				target := strings.TrimSpace(ctrl.Table)
				if target == "" {
					continue
				}
				if !addSub(target) {
					select {
					case errCh <- wsErrorMsg{
						Type:  "error",
						Error: "forbidden",
						Table: target,
					}:
					case <-connCtx.Done():
						return
					}
				}
			case "unsubscribe":
				if target := strings.TrimSpace(ctrl.Table); target != "" {
					removeSub(target)
				}
			}
		}
	}()

	defer func() {
		_ = conn.Close()
		<-readerDone
	}()

	ticker := time.NewTicker(h.pingInterval())
	defer ticker.Stop()

	writeTimeout := h.writeTimeout()
	for {
		select {
		case <-connCtx.Done():
			_ = conn.SetWriteDeadline(time.Now().Add(time.Second))
			_ = conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
			return
		case errMsg := <-errCh:
			_ = conn.SetWriteDeadline(time.Now().Add(writeTimeout))
			if err := conn.WriteJSON(errMsg); err != nil {
				connCancel()
				return
			}
		case ev := <-outCh:
			_ = conn.SetWriteDeadline(time.Now().Add(writeTimeout))
			if err := conn.WriteJSON(ev); err != nil {
				connCancel()
				return
			}
		case <-ticker.C:
			_ = conn.SetWriteDeadline(time.Now().Add(writeTimeout))
			if err := conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				connCancel()
				return
			}
		}
	}
}
