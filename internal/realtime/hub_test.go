package realtime

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"tgdb/internal/types"
)

type fakeRealtimeEngine struct {
	types.Engine
	mu     sync.Mutex
	subs   map[string]map[chan types.ChangeEvent]struct{}
	unsubs int
}

func newFakeRealtimeEngine() *fakeRealtimeEngine {
	return &fakeRealtimeEngine{
		subs: make(map[string]map[chan types.ChangeEvent]struct{}),
	}
}

func (f *fakeRealtimeEngine) Subscribe(table string) (<-chan types.ChangeEvent, func()) {
	ch := make(chan types.ChangeEvent, 16)
	f.mu.Lock()
	if f.subs[table] == nil {
		f.subs[table] = make(map[chan types.ChangeEvent]struct{})
	}
	f.subs[table][ch] = struct{}{}
	f.mu.Unlock()

	var once sync.Once
	unsub := func() {
		once.Do(func() {
			f.mu.Lock()
			delete(f.subs[table], ch)
			f.unsubs++
			f.mu.Unlock()
		})
	}
	return ch, unsub
}

func (f *fakeRealtimeEngine) Publish(ev types.ChangeEvent) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for ch := range f.subs[ev.Table] {
		ch <- ev
	}
	if ev.Table != "*" {
		for ch := range f.subs["*"] {
			ch <- ev
		}
	}
}

func (f *fakeRealtimeEngine) ActiveCount(table string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.subs[table])
}

func TestServeSSE(t *testing.T) {
	eng := newFakeRealtimeEngine()
	hub := NewHub(eng)
	hub.PingInterval = 40 * time.Millisecond

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hub.ServeSSE(w, r, r.URL.Query().Get("table"))
	}))
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"?table=users", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("SSE request failed: %v", err)
	}
	defer resp.Body.Close()

	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("unexpected Content-Type: %q", ct)
	}

	scanner := bufio.NewScanner(resp.Body)

	// Read connected event
	var gotConnected bool
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "data: ") {
			var m map[string]string
			if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &m); err == nil && m["table"] == "users" {
				gotConnected = true
				break
			}
		}
	}
	if !gotConnected {
		t.Fatal("did not receive connected event")
	}

	// Publish a change event
	eng.Publish(types.ChangeEvent{
		Op:        types.OpInsert,
		Table:     "users",
		ID:        "1",
		Version:   1,
		Timestamp: time.Now().UnixMilli(),
		Record:    map[string]any{"id": 1, "name": "alice"},
	})

	// Read event frame and a ping frame
	var gotEvent, gotPing bool
	deadline := time.After(2 * time.Second)
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		for scanner.Scan() {
			line := scanner.Text()
			if line == ": ping" {
				gotPing = true
			}
			if strings.HasPrefix(line, "data: ") {
				var ev types.ChangeEvent
				if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &ev); err == nil && ev.ID == "1" {
					gotEvent = true
				}
			}
			if gotEvent && gotPing {
				return
			}
		}
	}()

	select {
	case <-readDone:
	case <-deadline:
		t.Fatalf("timed out waiting for SSE frames (gotEvent=%v, gotPing=%v)", gotEvent, gotPing)
	}

	cancel()
	resp.Body.Close()

	// Wait briefly for server handler to clean up subscription
	waitDeadline := time.Now().Add(time.Second)
	for time.Now().Before(waitDeadline) {
		if eng.ActiveCount("users") == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if c := eng.ActiveCount("users"); c != 0 {
		t.Fatalf("expected 0 active SSE subscribers after disconnect, got %d", c)
	}
}

func TestServeWS(t *testing.T) {
	eng := newFakeRealtimeEngine()
	hub := NewHub(eng)
	hub.PingInterval = 5 * time.Second

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hub.ServeWS(w, r, r.URL.Query().Get("table"))
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "?table=orders"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("WS dial failed: %v", err)
	}

	// Publish to initial table ("orders")
	eng.Publish(types.ChangeEvent{
		Op:     types.OpInsert,
		Table:  "orders",
		ID:     "ord-1",
		Record: map[string]any{"total": 42},
	})

	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	var ev types.ChangeEvent
	if err := conn.ReadJSON(&ev); err != nil {
		t.Fatalf("failed reading initial WS event: %v", err)
	}
	if ev.Table != "orders" || ev.ID != "ord-1" {
		t.Fatalf("unexpected WS event: %+v", ev)
	}

	// Dynamically subscribe to "users" and unsubscribe from "orders"
	if err := conn.WriteJSON(map[string]string{"action": "subscribe", "table": "users"}); err != nil {
		t.Fatalf("failed sending subscribe: %v", err)
	}
	if err := conn.WriteJSON(map[string]string{"action": "unsubscribe", "table": "orders"}); err != nil {
		t.Fatalf("failed sending unsubscribe: %v", err)
	}

	// Wait until server processes control messages
	waitDeadline := time.Now().Add(time.Second)
	for time.Now().Before(waitDeadline) {
		if eng.ActiveCount("users") == 1 && eng.ActiveCount("orders") == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if eng.ActiveCount("users") != 1 || eng.ActiveCount("orders") != 0 {
		t.Fatalf("expected users=1 orders=0, got users=%d orders=%d", eng.ActiveCount("users"), eng.ActiveCount("orders"))
	}

	// Publish to users; should receive it
	eng.Publish(types.ChangeEvent{
		Op:     types.OpUpdate,
		Table:  "users",
		ID:     "u-9",
		Record: map[string]any{"name": "bob"},
	})
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	var ev2 types.ChangeEvent
	if err := conn.ReadJSON(&ev2); err != nil {
		t.Fatalf("failed reading users WS event: %v", err)
	}
	if ev2.Table != "users" || ev2.ID != "u-9" || ev2.Op != types.OpUpdate {
		t.Fatalf("unexpected WS event 2: %+v", ev2)
	}

	// Disconnect and verify cleanup
	_ = conn.Close()
	waitDeadline = time.Now().Add(time.Second)
	for time.Now().Before(waitDeadline) {
		if eng.ActiveCount("users") == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if c := eng.ActiveCount("users"); c != 0 {
		t.Fatalf("expected 0 active WS subscribers after close, got %d", c)
	}
}
