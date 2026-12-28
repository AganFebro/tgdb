package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"tgdb/internal/api"
	"tgdb/internal/auth"
	"tgdb/internal/engine"
	"tgdb/internal/realtime"
	"tgdb/internal/storage"
	"tgdb/internal/studio"
	"tgdb/internal/transport"
)

func buildIntegrationStack(t *testing.T, tr transport.Transport) (*engine.DB, *httptest.Server) {
	t.Helper()
	db := engine.New(tr, engine.Config{
		CheckpointInterval:  10 * time.Second,
		AsyncFlushInterval:  20 * time.Millisecond,
		DeleteBatchInterval: 20 * time.Millisecond,
	})
	if err := db.Open(context.Background()); err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	storeSvc := storage.NewService(db, tr)
	rtHub := realtime.NewHub(db)
	authn := auth.New(auth.Config{
		ServiceKey:           "svc_secret",
		AnonKey:              "anon_public",
		AllowAnonymousStudio: true,
	})
	srv := api.NewServer(db, tr, storeSvc, rtHub, authn, studio.Handler())
	ts := httptest.NewServer(srv.Handler())
	return db, ts
}

func TestEndToEndFullStackAndColdRestart(t *testing.T) {
	tr := transport.NewMockTransport(5)
	db1, ts1 := buildIntegrationStack(t, tr)

	doReq := func(base, method, path, key, contentType string, body io.Reader) *http.Response {
		req, err := http.NewRequest(method, base+path, body)
		if err != nil {
			t.Fatalf("new req: %v", err)
		}
		if key != "" {
			req.Header.Set("Authorization", "Bearer "+key)
		}
		if contentType != "" {
			req.Header.Set("Content-Type", contentType)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s %s failed: %v", method, path, err)
		}
		return resp
	}

	// 1. Create table via Admin API.
	schemaJSON := `{
		"name": "posts",
		"strict": true,
		"acl": {"public_read": true, "public_write": false},
		"columns": [
			{"name": "id", "type": "serial", "primary_key": true},
			{"name": "title", "type": "string", "not_null": true},
			{"name": "views", "type": "int", "index": true, "default": 0}
		]
	}`
	resp := doReq(ts1.URL, http.MethodPost, "/admin/v1/tables", "svc_secret", "application/json", strings.NewReader(schemaJSON))
	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("create table status=%d body=%s", resp.StatusCode, b)
	}
	resp.Body.Close()

	// 2. Connect SSE realtime listener on "posts".
	sseCtx, sseCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer sseCancel()
	sseReq, _ := http.NewRequestWithContext(sseCtx, http.MethodGet, ts1.URL+"/realtime/v1/sse?table=posts&apikey=anon_public", nil)
	sseResp, err := http.DefaultClient.Do(sseReq)
	if err != nil || sseResp.StatusCode != http.StatusOK {
		t.Fatalf("SSE connect failed: err=%v resp=%v", err, sseResp)
	}
	eventCh := make(chan string, 4)
	go func() {
		defer sseResp.Body.Close()
		sc := bufio.NewScanner(sseResp.Body)
		for sc.Scan() {
			line := sc.Text()
			if strings.HasPrefix(line, "data: ") && strings.Contains(line, `"op":"INSERT"`) {
				eventCh <- line
				return
			}
		}
	}()

	// 3. Anon write blocked (403); Service write succeeds (201) and triggers SSE!
	resp = doReq(ts1.URL, http.MethodPost, "/rest/v1/posts", "anon_public", "application/json", strings.NewReader(`{"title":"blocked"}`))
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 for anon write, got %d", resp.StatusCode)
	}
	resp.Body.Close()

	resp = doReq(ts1.URL, http.MethodPost, "/rest/v1/posts", "svc_secret", "application/json",
		strings.NewReader(`[{"title":"Hello TGDB","views":100},{"title":"Second Post","views":42}]`))
	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("insert posts status=%d body=%s", resp.StatusCode, b)
	}
	resp.Body.Close()

	select {
	case ev := <-eventCh:
		if !strings.Contains(ev, "Hello TGDB") {
			t.Fatalf("unexpected SSE event: %s", ev)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for realtime SSE INSERT event")
	}
	sseCancel()

	// 4. Anon read with PostgREST filter + order works!
	resp = doReq(ts1.URL, http.MethodGet, "/rest/v1/posts?views=gte.50&order=views.desc", "anon_public", "", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("anon select status=%d", resp.StatusCode)
	}
	var rows []map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&rows)
	resp.Body.Close()
	if len(rows) != 1 || rows[0]["title"] != "Hello TGDB" {
		t.Fatalf("unexpected filtered rows: %+v", rows)
	}

	// 5. Storage bucket + object upload + unauthenticated public download!
	resp = doReq(ts1.URL, http.MethodPost, "/storage/v1/bucket", "svc_secret", "application/json", strings.NewReader(`{"name":"assets","public":true}`))
	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("create bucket status=%d body=%s", resp.StatusCode, b)
	}
	resp.Body.Close()

	payload := []byte("telegram-storage-magic-bytes")
	resp = doReq(ts1.URL, http.MethodPost, "/storage/v1/object/assets/hello.txt", "svc_secret", "text/plain", bytes.NewReader(payload))
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("upload object status=%d body=%s", resp.StatusCode, b)
	}
	resp.Body.Close()

	resp = doReq(ts1.URL, http.MethodGet, "/storage/v1/object/assets/hello.txt", "", "", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("public download status=%d", resp.StatusCode)
	}
	gotBlob, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !bytes.Equal(gotBlob, payload) {
		t.Fatalf("blob mismatch: got %q", gotBlob)
	}

	// 6. Graceful shutdown & COLD RESTART on the exact same Telegram transport!
	ts1.Close()
	if err := db1.Close(context.Background()); err != nil {
		t.Fatalf("db1.Close: %v", err)
	}

	db2, ts2 := buildIntegrationStack(t, tr)
	defer func() {
		ts2.Close()
		_ = db2.Close(context.Background())
	}()

	// Verify rows AND storage objects survived cold restart!
	resp = doReq(ts2.URL, http.MethodGet, "/rest/v1/posts?order=id.asc", "anon_public", "", nil)
	var recoveredRows []map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&recoveredRows)
	resp.Body.Close()
	if len(recoveredRows) != 2 || recoveredRows[0]["title"] != "Hello TGDB" {
		t.Fatalf("posts not recovered after restart: %+v", recoveredRows)
	}

	resp = doReq(ts2.URL, http.MethodGet, "/storage/v1/object/assets/hello.txt", "", "", nil)
	gotBlob2, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !bytes.Equal(gotBlob2, payload) {
		t.Fatalf("storage object not recovered after restart: got %q", gotBlob2)
	}

	// Verify embedded Studio UI serves cleanly at /studio/
	resp = doReq(ts2.URL, http.MethodGet, "/studio/", "", "", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("studio status=%d", resp.StatusCode)
	}
	resp.Body.Close()
}
