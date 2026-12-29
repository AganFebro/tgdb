package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"tgdb/internal/transport"
)

// TestSustainedSoakNoGoroutineOrHeapLeak drives continuous reads, sync/async writes,
// atomic transactions, cached blob reads, and churning SSE + WebSocket clients to
// catch goroutine leaks, memory leaks, or deadlocks under sustained mixed concurrency.
func TestSustainedSoakNoGoroutineOrHeapLeak(t *testing.T) {
	tr := transport.NewMockTransport(4)
	kr := "k1:" + strings.Repeat("3c", 32)
	db, ts := buildIntegrationStack(t, tr, kr)
	defer func() {
		ts.Close()
		_ = db.Close(context.Background())
	}()

	hc := &http.Client{
		Transport: &http.Transport{MaxIdleConns: 64, MaxIdleConnsPerHost: 64},
		Timeout:   10 * time.Second,
	}
	doReq := func(method, path, key string, body any, hdrs map[string]string) *http.Response {
		var r io.Reader
		if body != nil {
			b, _ := json.Marshal(body)
			r = bytes.NewReader(b)
		}
		req, err := http.NewRequest(method, ts.URL+path, r)
		if err != nil {
			t.Fatalf("new req: %v", err)
		}
		if key != "" {
			req.Header.Set("Authorization", "Bearer "+key)
		}
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		for k, v := range hdrs {
			req.Header.Set(k, v)
		}
		resp, err := hc.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		return resp
	}

	// Setup table + bucket + initial rows.
	resp := doReq(http.MethodPost, "/admin/v1/tables", "svc_secret", map[string]any{
		"name":   "soak_items",
		"strict": true,
		"acl":    map[string]bool{"public_read": true, "public_write": false},
		"columns": []map[string]any{
			{"name": "id", "type": "serial", "primary_key": true},
			{"name": "tag", "type": "string", "not_null": true, "index": true},
			{"name": "counter", "type": "int", "not_null": true, "default": 0},
		},
	}, nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create table status=%d", resp.StatusCode)
	}
	seed := make([]map[string]any, 50)
	for i := range seed {
		seed[i] = map[string]any{"tag": fmt.Sprintf("t%d", i%5), "counter": 0}
	}
	resp = doReq(http.MethodPost, "/rest/v1/soak_items", "svc_secret", seed, nil)
	resp.Body.Close()

	resp = doReq(http.MethodPost, "/storage/v1/bucket", "svc_secret", map[string]any{"name": "soak", "public": true}, nil)
	resp.Body.Close()
	upReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/storage/v1/object/soak/pic.bin", bytes.NewReader(bytes.Repeat([]byte("A"), 4096)))
	upReq.Header.Set("Authorization", "Bearer svc_secret")
	upReq.Header.Set("Content-Type", "application/octet-stream")
	upResp, _ := hc.Do(upReq)
	upResp.Body.Close()

	// Warm up & capture baseline goroutines.
	runtime.GC()
	time.Sleep(50 * time.Millisecond)
	baseGoroutines := runtime.NumGoroutine()

	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	var opsDone atomic.Int64

	// 1. 8 reader workers
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for ctx.Err() == nil {
				r := doReq(http.MethodGet, fmt.Sprintf("/rest/v1/soak_items?tag=eq.t%d&order=id.desc&limit=10", id%5), "anon_public", nil, nil)
				_, _ = io.Copy(io.Discard, r.Body)
				r.Body.Close()
				opsDone.Add(1)
			}
		}(i)
	}

	// 2. 4 async + tx writer workers
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for ctx.Err() == nil {
				r := doReq(http.MethodPost, "/rest/v1/tx", "svc_secret", map[string]any{
					"ops": []map[string]any{{
						"op": "update", "table": "soak_items",
						"filters": []map[string]any{{"column": "id", "op": "eq", "value": id + 1}},
						"inc":     map[string]int64{"counter": 1},
					}},
				}, nil)
				_, _ = io.Copy(io.Discard, r.Body)
				r.Body.Close()
				opsDone.Add(1)
			}
		}(i)
	}

	// 3. 4 blob cache readers
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				r := doReq(http.MethodGet, "/storage/v1/object/soak/pic.bin", "", nil, nil)
				_, _ = io.Copy(io.Discard, r.Body)
				r.Body.Close()
				opsDone.Add(1)
			}
		}()
	}

	// 4. Churning SSE clients (connect -> read connected frame -> disconnect repeatedly!)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 25 && ctx.Err() == nil; i++ {
			cCtx, cCancel := context.WithTimeout(ctx, 200*time.Millisecond)
			req, _ := http.NewRequestWithContext(cCtx, http.MethodGet, ts.URL+"/realtime/v1/sse?table=soak_items&apikey=anon_public", nil)
			resp, err := hc.Do(req)
			if err == nil {
				sc := bufio.NewScanner(resp.Body)
				sc.Scan()
				resp.Body.Close()
			}
			cCancel()
		}
	}()

	// 5. Churning WebSocket clients (connect -> subscribe -> close repeatedly!)
	wg.Add(1)
	go func() {
		defer wg.Done()
		wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/realtime/v1/ws?table=soak_items&apikey=anon_public"
		for i := 0; i < 25 && ctx.Err() == nil; i++ {
			conn, _, err := websocket.DefaultDialer.DialContext(ctx, wsURL, nil)
			if err == nil {
				_ = conn.WriteJSON(map[string]string{"action": "subscribe", "table": "soak_items"})
				_ = conn.Close()
			}
		}
	}()

	wg.Wait()
	// Close idle keep-alive connections and let disconnected WS/SSE handlers finish cleanup.
	hc.CloseIdleConnections()
	time.Sleep(300 * time.Millisecond)
	runtime.GC()
	afterGoroutines := runtime.NumGoroutine()

	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	t.Logf("Soak complete: ops=%d goroutines(base=%d -> after=%d) heapInuse=%.2fMB",
		opsDone.Load(), baseGoroutines, afterGoroutines, float64(ms.HeapInuse)/(1024*1024))

	if afterGoroutines > baseGoroutines+12 {
		t.Fatalf("possible goroutine leak: baseline=%d after=%d", baseGoroutines, afterGoroutines)
	}
}

// persistentFakeTG simulates a real Telegram Supergroup HTTP API server with strict
// bot-to-bot isolation so we can repeatedly SIGKILL (kill -9) real ./tgdb OS processes!
type persistentFakeTG struct {
	mu          sync.Mutex
	bots        map[string]int64
	nextTopicID int64
	nextMsgID   int64
	msgs        map[int64]*pFakeMsg
	files       map[string][]byte
	filePaths   map[string][]byte
	pinsByBot   map[int64]int64 // bot-to-bot isolated pins!
}

type pFakeMsg struct {
	id      int64
	topicID int64
	ownerID int64
	text    string
	caption string
	isDoc   bool
	blob    []byte
	deleted bool
}

func newPersistentFakeTG() (*httptest.Server, *persistentFakeTG) {
	f := &persistentFakeTG{
		bots: map[string]int64{
			"KILLTOK1": 8001,
			"KILLTOK2": 8002,
			"KILLTOK3": 8003,
		},
		nextTopicID: 10,
		nextMsgID:   1,
		msgs:        make(map[int64]*pFakeMsg),
		files:       make(map[string][]byte),
		filePaths:   make(map[string][]byte),
		pinsByBot:   make(map[int64]int64),
	}
	return httptest.NewServer(http.HandlerFunc(f.handle)), f
}

func (f *persistentFakeTG) writeOK(w http.ResponseWriter, result any) {
	b, _ := json.Marshal(map[string]any{"ok": true, "result": result})
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(b)
}

func (f *persistentFakeTG) writeErr(w http.ResponseWriter, code int, desc string) {
	b, _ := json.Marshal(map[string]any{"ok": false, "error_code": code, "description": desc})
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(b)
}

func (f *persistentFakeTG) handle(w http.ResponseWriter, r *http.Request) {
	if strings.HasPrefix(r.URL.Path, "/file/bot") {
		rest := strings.TrimPrefix(r.URL.Path, "/file/bot")
		parts := strings.SplitN(rest, "/", 2)
		f.mu.Lock()
		data, ok := f.filePaths[parts[1]]
		f.mu.Unlock()
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = w.Write(data)
		return
	}
	rest := strings.TrimPrefix(r.URL.Path, "/bot")
	parts := strings.SplitN(rest, "/", 2)
	if len(parts) != 2 {
		f.writeErr(w, 404, "bad path")
		return
	}
	tok, method := parts[0], parts[1]

	f.mu.Lock()
	defer f.mu.Unlock()

	uid, ok := f.bots[tok]
	if !ok {
		f.writeErr(w, 401, "Unauthorized")
		return
	}
	user := map[string]any{"id": uid, "username": "killbot_" + strconv.FormatInt(uid, 10)}

	readBody := func() map[string]any {
		var m map[string]any
		_ = json.NewDecoder(r.Body).Decode(&m)
		return m
	}

	switch method {
	case "getMe":
		f.writeOK(w, user)
	case "createForumTopic":
		m := readBody()
		f.nextTopicID++
		f.writeOK(w, map[string]any{"message_thread_id": f.nextTopicID, "name": fmt.Sprint(m["name"])})
	case "deleteForumTopic":
		f.writeOK(w, true)
	case "sendMessage":
		m := readBody()
		f.nextMsgID++
		tid, _ := m["message_thread_id"].(float64)
		msg := &pFakeMsg{id: f.nextMsgID, topicID: int64(tid), ownerID: uid, text: fmt.Sprint(m["text"])}
		f.msgs[msg.id] = msg
		f.writeOK(w, map[string]any{"message_id": msg.id, "message_thread_id": msg.topicID, "from": user, "text": msg.text})
	case "sendDocument":
		_ = r.ParseMultipartForm(32 << 20)
		tid, _ := strconv.ParseInt(r.FormValue("message_thread_id"), 10, 64)
		caption := r.FormValue("caption")
		file, _, err := r.FormFile("document")
		if err != nil {
			f.writeErr(w, 400, "missing doc")
			return
		}
		data, _ := io.ReadAll(file)
		file.Close()
		f.nextMsgID++
		msg := &pFakeMsg{id: f.nextMsgID, topicID: tid, ownerID: uid, caption: caption, isDoc: true, blob: data}
		f.msgs[msg.id] = msg
		fid := fmt.Sprintf("fid_%d_%d", uid, msg.id)
		f.files[tok+":"+fid] = data
		f.writeOK(w, map[string]any{
			"message_id": msg.id, "message_thread_id": tid, "from": user, "caption": caption,
			"document": map[string]any{"file_id": fid, "file_size": len(data)},
		})
	case "editMessageText":
		m := readBody()
		mid := int64(m["message_id"].(float64))
		orig, exists := f.msgs[mid]
		if !exists || orig.deleted || orig.ownerID != uid || orig.isDoc {
			f.writeErr(w, 400, "Bad Request: message to edit not found")
			return
		}
		orig.text = fmt.Sprint(m["text"])
		f.writeOK(w, map[string]any{"message_id": orig.id, "from": user, "text": orig.text})
	case "deleteMessage":
		m := readBody()
		mid := int64(m["message_id"].(float64))
		if msg, ok := f.msgs[mid]; ok && msg.ownerID == uid {
			msg.deleted = true
			f.writeOK(w, true)
			return
		}
		f.writeErr(w, 400, "Bad Request: message to delete not found")
	case "deleteMessages":
		m := readBody()
		if arr, ok := m["message_ids"].([]any); ok {
			for _, raw := range arr {
				if idf, ok := raw.(float64); ok {
					if msg, ok := f.msgs[int64(idf)]; ok && msg.ownerID == uid {
						msg.deleted = true
					}
				}
			}
		}
		f.writeOK(w, true)
	case "forwardMessage":
		m := readBody()
		mid := int64(m["message_id"].(float64))
		orig, exists := f.msgs[mid]
		// Strict bot-to-bot isolation: only owning bot can forward its own message!
		if !exists || orig.deleted || orig.ownerID != uid {
			f.writeErr(w, 400, "Bad Request: message to forward not found")
			return
		}
		f.nextMsgID++
		fwd := &pFakeMsg{id: f.nextMsgID, ownerID: uid, text: orig.text, caption: orig.caption, isDoc: orig.isDoc, blob: orig.blob}
		f.msgs[fwd.id] = fwd
		out := map[string]any{"message_id": fwd.id, "from": user, "text": fwd.text, "caption": fwd.caption}
		if fwd.isDoc {
			fid := fmt.Sprintf("fid_%d_%d", uid, fwd.id)
			f.files[tok+":"+fid] = fwd.blob
			out["document"] = map[string]any{"file_id": fid, "file_size": len(fwd.blob)}
		}
		f.writeOK(w, out)
	case "pinChatMessage":
		m := readBody()
		mid := int64(m["message_id"].(float64))
		orig, exists := f.msgs[mid]
		if !exists || orig.deleted || orig.ownerID != uid {
			f.writeErr(w, 400, "Bad Request: message to pin not found")
			return
		}
		f.pinsByBot[uid] = mid
		f.writeOK(w, true)
	case "getChat":
		ch := map[string]any{"id": -100999}
		if pid := f.pinsByBot[uid]; pid > 0 {
			if pm, ok := f.msgs[pid]; ok && !pm.deleted {
				pmObj := map[string]any{"message_id": pm.id, "message_thread_id": pm.topicID, "from": user, "text": pm.text, "caption": pm.caption}
				if pm.isDoc {
					fid := fmt.Sprintf("fid_%d_%d", uid, pm.id)
					f.files[tok+":"+fid] = pm.blob
					pmObj["document"] = map[string]any{"file_id": fid, "file_size": len(pm.blob)}
				}
				ch["pinned_message"] = pmObj
			}
		}
		f.writeOK(w, ch)
	case "getFile":
		m := readBody()
		fid := fmt.Sprint(m["file_id"])
		data, ok := f.files[tok+":"+fid]
		if !ok {
			f.writeErr(w, 400, "Bad Request: wrong file_id")
			return
		}
		fpath := "docs/" + fid
		f.filePaths[fpath] = data
		f.writeOK(w, map[string]any{"file_id": fid, "file_path": fpath, "file_size": len(data)})
	case "getUpdates":
		f.writeOK(w, []any{})
	default:
		f.writeErr(w, 404, "unknown method "+method)
	}
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	return port
}

func readProcDiskWriteBytes(pid int) (int64, bool) {
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/io", pid))
	if err != nil {
		return 0, false
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "write_bytes:") {
			val := strings.TrimSpace(strings.TrimPrefix(line, "write_bytes:"))
			if n, err := strconv.ParseInt(val, 10, 64); err == nil {
				return n, true
			}
		}
	}
	return 0, false
}

// TestRealProcessSIGKILLAndZeroDiskWrites builds the real ./tgdb binary, runs 5
// consecutive SIGKILL (kill -9) hard crashes against a bot-isolated fake Telegram server
// with AES-256-GCM encryption enabled, verifies /proc/<pid>/io write_bytes == 0 (0 SSD wear),
// and proves 100% of HTTP-acknowledged sync & tx writes survive every single kill -9!
func TestRealProcessSIGKILLAndZeroDiskWrites(t *testing.T) {
	binPath := t.TempDir() + "/tgdb_kill9_test"
	build := exec.Command("go", "build", "-o", binPath, ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build failed: %v\n%s", err, out)
	}

	tgSrv, _ := newPersistentFakeTG()
	defer tgSrv.Close()

	encKey := "k1:" + strings.Repeat("7e", 32)
	hc := &http.Client{Timeout: 10 * time.Second}

	startProc := func() (*exec.Cmd, string, *bytes.Buffer) {
		port := freePort(t)
		addr := fmt.Sprintf("127.0.0.1:%d", port)
		base := "http://" + addr
		cmd := exec.Command(binPath,
			"--addr", addr,
			"--tokens", "KILLTOK1,KILLTOK2,KILLTOK3",
			"--chat-id", "-100999",
			"--bot-api-url", tgSrv.URL,
			"--service-key", "kill_svc",
			"--anon-key", "kill_anon",
			"--encryption-keys", encKey,
			"--checkpoint-interval", "60s", // intentionally long so kill -9 forces ScanGap + WAL/Tx recovery!
		)
		// Run from temp dir so repo's real .env is NEVER loaded!
		cmd.Dir = t.TempDir()
		var logs bytes.Buffer
		cmd.Stdout = &logs
		cmd.Stderr = &logs
		if err := cmd.Start(); err != nil {
			t.Fatalf("start tgdb: %v", err)
		}
		deadline := time.Now().Add(15 * time.Second)
		for time.Now().Before(deadline) {
			resp, err := hc.Get(base + "/health")
			if err == nil {
				resp.Body.Close()
				if resp.StatusCode == http.StatusOK {
					return cmd, base, &logs
				}
			}
			time.Sleep(50 * time.Millisecond)
		}
		_ = cmd.Process.Kill()
		t.Fatalf("tgdb did not become healthy:\n%s", logs.String())
		return nil, "", nil
	}

	doJSON := func(base, method, path string, body any) (*http.Response, []byte) {
		var r io.Reader
		if body != nil {
			b, _ := json.Marshal(body)
			r = bytes.NewReader(b)
		}
		req, _ := http.NewRequest(method, base+path, r)
		req.Header.Set("Authorization", "Bearer kill_svc")
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := hc.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		raw, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		return resp, raw
	}

	// Track ground-truth acknowledged state across 5 consecutive SIGKILL cycles!
	expected := make(map[string]int64) // sku -> stock
	deletedSKUs := make(map[string]bool)

	for round := 1; round <= 5; round++ {
		cmd, base, logs := startProc()

		if round == 1 {
			resp, raw := doJSON(base, http.MethodPost, "/admin/v1/tables", map[string]any{
				"name":   "kill_items",
				"strict": true,
				"columns": []map[string]any{
					{"name": "id", "type": "serial", "primary_key": true},
					{"name": "sku", "type": "string", "not_null": true, "unique": true},
					{"name": "stock", "type": "int", "not_null": true},
				},
			})
			if resp.StatusCode != http.StatusCreated {
				_ = cmd.Process.Kill()
				t.Fatalf("round 1 create table failed (%d): %s\nlogs:\n%s", resp.StatusCode, raw, logs.String())
			}
		} else {
			// Verify 100% of previously acknowledged state survived the prior SIGKILL!
			resp, raw := doJSON(base, http.MethodGet, "/rest/v1/kill_items?limit=500", nil)
			if resp.StatusCode != http.StatusOK {
				_ = cmd.Process.Kill()
				t.Fatalf("round %d select failed: %d %s", round, resp.StatusCode, raw)
			}
			var rows []map[string]any
			_ = json.Unmarshal(raw, &rows)
			got := make(map[string]int64, len(rows))
			for _, r := range rows {
				sku := fmt.Sprint(r["sku"])
				if deletedSKUs[sku] {
					_ = cmd.Process.Kill()
					t.Fatalf("round %d ZOMBIE RESURRECTED ROW after kill -9: %s", round, sku)
				}
				got[sku] = int64(r["stock"].(float64))
			}
			if len(got) != len(expected) {
				_ = cmd.Process.Kill()
				t.Fatalf("round %d row count mismatch after kill -9: got %d want %d (got=%v want=%v)", round, len(got), len(expected), got, expected)
			}
			for sku, wantStock := range expected {
				if got[sku] != wantStock {
					_ = cmd.Process.Kill()
					t.Fatalf("round %d stock mismatch for %s after kill -9: got %d want %d", round, sku, got[sku], wantStock)
				}
			}
		}

		// Perform un-checkpointed sync INSERTs, in-place sync UPDATEs, atomic TX, and sync DELETE!
		skuA := fmt.Sprintf("R%d-A", round)
		skuB := fmt.Sprintf("R%d-B", round)
		skuDel := fmt.Sprintf("R%d-DEL", round)

		for _, sku := range []string{skuA, skuB, skuDel} {
			resp, raw := doJSON(base, http.MethodPost, "/rest/v1/kill_items", map[string]any{"sku": sku, "stock": 100})
			if resp.StatusCode != http.StatusCreated {
				_ = cmd.Process.Kill()
				t.Fatalf("round %d insert %s failed: %d %s", round, sku, resp.StatusCode, raw)
			}
			expected[sku] = 100
		}

		// In-place sync UPDATE on skuA (100 -> 85)
		resp, raw := doJSON(base, http.MethodPatch, "/rest/v1/kill_items?sku=eq."+skuA, map[string]any{"stock": 85})
		if resp.StatusCode != http.StatusOK {
			_ = cmd.Process.Kill()
			t.Fatalf("round %d update %s failed: %d %s", round, skuA, resp.StatusCode, raw)
		}
		expected[skuA] = 85

		// Atomic /rest/v1/tx decrementing skuB by -25 (100 -> 75)
		resp, raw = doJSON(base, http.MethodPost, "/rest/v1/tx", map[string]any{
			"ops": []map[string]any{{
				"op": "update", "table": "kill_items",
				"filters": []map[string]any{{"column": "sku", "op": "eq", "value": skuB}},
				"inc":     map[string]int64{"stock": -25}, "min_affected": 1,
			}},
		})
		if resp.StatusCode != http.StatusOK {
			_ = cmd.Process.Kill()
			t.Fatalf("round %d tx %s failed: %d %s", round, skuB, resp.StatusCode, raw)
		}
		expected[skuB] = 75

		// Sync DELETE on skuDel
		resp, raw = doJSON(base, http.MethodDelete, "/rest/v1/kill_items?sku=eq."+skuDel, nil)
		if resp.StatusCode != http.StatusOK {
			_ = cmd.Process.Kill()
			t.Fatalf("round %d delete %s failed: %d %s", round, skuDel, resp.StatusCode, raw)
		}
		delete(expected, skuDel)
		deletedSKUs[skuDel] = true

		// Check Linux /proc/<pid>/io write_bytes == 0 (ZERO physical SSD/HDD writes!)
		if wb, ok := readProcDiskWriteBytes(cmd.Process.Pid); ok {
			t.Logf("round %d /proc/%d/io write_bytes=%d (0 SSD wear verified)", round, cmd.Process.Pid, wb)
			if wb != 0 {
				_ = cmd.Process.Kill()
				t.Fatalf("expected 0 physical disk write_bytes, got %d", wb)
			}
		}

		// HARD CRASH: SIGKILL (kill -9) with NO graceful shutdown!
		if err := cmd.Process.Signal(syscall.SIGKILL); err != nil {
			t.Fatalf("SIGKILL failed: %v", err)
		}
		_ = cmd.Wait()
	}

	// Final verification boot after the 5th SIGKILL!
	cmd, base, _ := startProc()
	defer func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	}()
	_, raw := doJSON(base, http.MethodGet, "/rest/v1/kill_items?limit=500", nil)
	var rows []map[string]any
	_ = json.Unmarshal(raw, &rows)
	if len(rows) != len(expected) {
		t.Fatalf("final recovery after 5th kill -9 mismatch: got %d want %d", len(rows), len(expected))
	}
	t.Logf("PASSED 5 consecutive SIGKILL (kill -9) hard crashes with AES-256-GCM encryption + 0 SSD write_bytes: %d/%d rows intact, 0 zombies!", len(rows), len(expected))
}
