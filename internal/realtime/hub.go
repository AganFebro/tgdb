package realtime

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	"tgdb/internal/types"
)

const (
	defaultPingInterval = 25 * time.Second
	defaultWriteTimeout = 10 * time.Second
)

// Hub bridges types.Engine change subscriptions to SSE and WebSocket clients.
type Hub struct {
	eng          types.Engine
	PingInterval time.Duration
	WriteTimeout time.Duration
	upgrader     websocket.Upgrader
}

// NewHub constructs a Realtime Hub backed by eng.
func NewHub(eng types.Engine) *Hub {
	return &Hub{
		eng:          eng,
		PingInterval: defaultPingInterval,
		WriteTimeout: defaultWriteTimeout,
		upgrader: websocket.Upgrader{
			ReadBufferSize:  4096,
			WriteBufferSize: 4096,
			CheckOrigin: func(r *http.Request) bool {
				return true
			},
		},
	}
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

func normalizeTable(table string) string {
	table = strings.TrimSpace(table)
	if table == "" {
		return "*"
	}
	return table
}

// ServeSSE streams types.ChangeEvent JSON frames over Server-Sent Events.
func (h *Hub) ServeSSE(w http.ResponseWriter, r *http.Request, table string) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}

	table = normalizeTable(table)

	// Subscribe before sending the connected event so no events are missed.
	ch, unsub := h.eng.Subscribe(table)
	defer unsub()

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	connPayload, _ := json.Marshal(map[string]string{"table": table})
	if _, err := fmt.Fprintf(w, "event: connected\ndata: %s\n\n", connPayload); err != nil {
		return
	}
	flusher.Flush()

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
			if _, err := fmt.Fprintf(w, "data: %s\n\n", b); err != nil {
				return
			}
			flusher.Flush()
		case <-ticker.C:
			if _, err := fmt.Fprint(w, ": ping\n\n"); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

type wsControlMsg struct {
	Action string `json:"action"` // "subscribe" | "unsubscribe"
	Table  string `json:"table"`
}

type wsSubEntry struct {
	cancel context.CancelFunc
	unsub  func()
}

// ServeWS upgrades the HTTP connection to a WebSocket, manages dynamic table
// subscriptions via JSON control messages, and streams types.ChangeEvent frames.
func (h *Hub) ServeWS(w http.ResponseWriter, r *http.Request, table string) {
	table = normalizeTable(table)

	connCtx, connCancel := context.WithCancel(r.Context())
	defer connCancel()

	outCh := make(chan types.ChangeEvent, 128)

	var (
		subMu sync.Mutex
		subs  = make(map[string]*wsSubEntry)
	)

	addSub := func(tbl string) {
		tbl = normalizeTable(tbl)
		subMu.Lock()
		defer subMu.Unlock()
		if _, exists := subs[tbl]; exists {
			return
		}
		if connCtx.Err() != nil {
			return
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
	defer conn.Close()

	conn.SetReadLimit(64 * 1024)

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
			var ctrl wsControlMsg
			if err := json.Unmarshal(payload, &ctrl); err != nil {
				continue
			}
			switch strings.ToLower(strings.TrimSpace(ctrl.Action)) {
			case "subscribe":
				if strings.TrimSpace(ctrl.Table) != "" {
					addSub(ctrl.Table)
				}
			case "unsubscribe":
				if strings.TrimSpace(ctrl.Table) != "" {
					removeSub(ctrl.Table)
				}
			}
		}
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
