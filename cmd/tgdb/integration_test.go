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
	"tgdb/internal/crypto"
	"tgdb/internal/engine"
	"tgdb/internal/metrics"
	"tgdb/internal/realtime"
	"tgdb/internal/storage"
	"tgdb/internal/studio"
	"tgdb/internal/transport"
)

func buildIntegrationStack(t *testing.T, tr transport.Transport, keyRingSpec string) (*engine.DB, *httptest.Server) {
	t.Helper()
	kr, err := crypto.ParseKeyRing(keyRingSpec)
	if err != nil {
		t.Fatalf("ParseKeyRing: %v", err)
	}
	db := engine.New(tr, engine.Config{
		CheckpointInterval:  10 * time.Second,
		AsyncFlushInterval:  20 * time.Millisecond,
		DeleteBatchInterval: 20 * time.Millisecond,
		KeyRing:             kr,
	})
	if err := db.Open(context.Background()); err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	storeSvc := storage.NewServiceWithConfig(db, tr, storage.ServiceConfig{
		BlobCacheMB:          16,
		MaxCacheItemBytes:    2 * 1024 * 1024,
		MaxUploadConcurrency: 4,
		KeyRing:              kr,
	})
	rtHub := realtime.NewHubWithConfig(db, realtime.HubConfig{})
	authn := auth.New(auth.Config{
		ServiceKey:           "svc_secret",
		AnonKey:              "anon_public",
		AllowAnonymousStudio: true,
		AllowQueryAPIKey:     true,
	})
	mCol := metrics.New(db, storeSvc)
	srv := api.NewServerWithConfig(db, tr, storeSvc, rtHub, authn, studio.Handler(), api.ServerConfig{
		Metrics:       mCol,
		ExposeMetrics: true,
	})
	ts := httptest.NewServer(srv.Handler())
	return db, ts
}

func TestEndToEndFullStackAndColdRestart(t *testing.T) {
	tr := transport.NewMockTransport(5)
	key1 := "k1:" + strings.Repeat("ab", 32)
	key2 := "k2:" + strings.Repeat("cd", 32) + "," + key1
	db1, ts1 := buildIntegrationStack(t, tr, key1)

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

	// 4. Atomic /rest/v1/tx incrementing views by +50 on post #1!
	txBody := `{"ops":[{"op":"update","table":"posts","filters":[{"column":"id","op":"eq","value":1}],"inc":{"views":50},"min_affected":1}]}`
	resp = doReq(ts1.URL, http.MethodPost, "/rest/v1/tx", "svc_secret", "application/json", strings.NewReader(txBody))
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("tx status=%d body=%s", resp.StatusCode, b)
	}
	resp.Body.Close()

	// 5. Anon read with PostgREST filter + order works!
	resp = doReq(ts1.URL, http.MethodGet, "/rest/v1/posts?views=gte.120&order=views.desc", "anon_public", "", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("anon select status=%d", resp.StatusCode)
	}
	var rows []map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&rows)
	resp.Body.Close()
	if len(rows) != 1 || rows[0]["title"] != "Hello TGDB" {
		t.Fatalf("unexpected filtered rows after tx: %+v", rows)
	}

	// 6. Storage bucket + encrypted object upload + unauthenticated public download + 304 ETag!
	resp = doReq(ts1.URL, http.MethodPost, "/storage/v1/bucket", "svc_secret", "application/json", strings.NewReader(`{"name":"assets","public":true}`))
	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("create bucket status=%d body=%s", resp.StatusCode, b)
	}
	resp.Body.Close()

	// Anon upload to storage MUST be forbidden (403)!
	resp = doReq(ts1.URL, http.MethodPost, "/storage/v1/object/assets/evil.txt", "anon_public", "text/plain", strings.NewReader("nope"))
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 on anon storage upload, got %d", resp.StatusCode)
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
	etag := resp.Header.Get("ETag")
	if etag == "" || resp.Header.Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("missing security/ETag headers: ETag=%q nosniff=%q", etag, resp.Header.Get("X-Content-Type-Options"))
	}
	gotBlob, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !bytes.Equal(gotBlob, payload) {
		t.Fatalf("blob mismatch: got %q", gotBlob)
	}

	// Conditional ETag -> 304 Not Modified!
	req304, _ := http.NewRequest(http.MethodGet, ts1.URL+"/storage/v1/object/assets/hello.txt", nil)
	req304.Header.Set("If-None-Match", etag)
	resp304, err := http.DefaultClient.Do(req304)
	if err != nil || resp304.StatusCode != http.StatusNotModified {
		t.Fatalf("expected 304 Not Modified, got err=%v status=%v", err, resp304)
	}
	resp304.Body.Close()

	// 7. Prometheus /metrics requires service_role!
	resp = doReq(ts1.URL, http.MethodGet, "/metrics", "anon_public", "", nil)
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 on anon /metrics, got %d", resp.StatusCode)
	}
	resp.Body.Close()
	resp = doReq(ts1.URL, http.MethodGet, "/metrics", "svc_secret", "", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on service /metrics, got %d", resp.StatusCode)
	}
	metricsBody, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(metricsBody), "tgdb_blob_cache_hits_total") {
		t.Fatalf("missing expected metric in /metrics output")
	}

	// 8. Graceful shutdown & COLD RESTART with rotated KeyRing (k2 primary, k1 decrypt fallback)!
	ts1.Close()
	if err := db1.Close(context.Background()); err != nil {
		t.Fatalf("db1.Close: %v", err)
	}

	db2, ts2 := buildIntegrationStack(t, tr, key2)
	defer func() {
		ts2.Close()
		_ = db2.Close(context.Background())
	}()

	// Rekey all shards to k2!
	resp = doReq(ts2.URL, http.MethodPost, "/admin/v1/rekey", "svc_secret", "", nil)
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("rekey status=%d body=%s", resp.StatusCode, b)
	}
	resp.Body.Close()

	// Verify encrypted rows AND encrypted storage objects survived cold restart + key rotation!
	resp = doReq(ts2.URL, http.MethodGet, "/rest/v1/posts?order=id.asc", "anon_public", "", nil)
	var recoveredRows []map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&recoveredRows)
	resp.Body.Close()
	if len(recoveredRows) != 2 || recoveredRows[0]["title"] != "Hello TGDB" {
		t.Fatalf("posts not recovered after encrypted restart: %+v", recoveredRows)
	}

	resp = doReq(ts2.URL, http.MethodGet, "/storage/v1/object/assets/hello.txt", "", "", nil)
	gotBlob2, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !bytes.Equal(gotBlob2, payload) {
		t.Fatalf("encrypted storage object not recovered after restart: got %q", gotBlob2)
	}

	resp = doReq(ts2.URL, http.MethodGet, "/studio/", "", "", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("studio status=%d", resp.StatusCode)
	}
	resp.Body.Close()
}
