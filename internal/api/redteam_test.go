package api

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"tgdb/internal/auth"
	"tgdb/internal/engine"
	"tgdb/internal/realtime"
	"tgdb/internal/storage"
	"tgdb/internal/transport"
	"tgdb/internal/types"
)

func FuzzParseQueryPlan(f *testing.F) {
	f.Add("select=id,name&order=id.desc,name.asc&limit=50&offset=10&id=eq.1")
	f.Add("limit=1001")
	f.Add("limit=0")
	f.Add("limit=-1")
	f.Add("offset=-5")
	f.Add("order=.desc")
	f.Add("order=id.sideways")
	f.Add("name=in.(a,b,\"c,d\",\"e\\\"f\")")
	f.Add("name=in.(\"unterminated)")
	f.Add("id=in.(" + strings.Repeat("1,", 505) + "1)")
	f.Add("score=eq.NaN&other=gt.Inf&neg=lt.-Inf")
	f.Add("flag=is.null&flag2=is.true&flag3=is.false&flag4=is.maybe")
	f.Add("raw=like.%25abc%25&raw2=ilike.xyz")
	f.Add("badfilter=no_dot_here")
	f.Add("%zz=%ff&select=*")

	strictSchema := &types.TableSchema{
		Name:   "items",
		Strict: true,
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColInt, PrimaryKey: true},
			{Name: "name", Type: types.ColString},
			{Name: "score", Type: types.ColFloat},
			{Name: "flag", Type: types.ColBool},
			{Name: "uid", Type: types.ColUUID},
			{Name: "ts", Type: types.ColTimestamp},
			{Name: "meta", Type: types.ColJSON},
		},
	}

	f.Fuzz(func(t *testing.T, rawQuery string) {
		req := &http.Request{
			Method: http.MethodGet,
			URL: &url.URL{
				Path:     "/rest/v1/items",
				RawQuery: rawQuery,
			},
			Header: http.Header{},
		}

		for _, sc := range []*types.TableSchema{strictSchema, nil} {
			plan, err := parseQueryPlan("items", sc, req)
			if err != nil {
				continue
			}
			if plan.Limit < 1 || plan.Limit > maxQueryLimit {
				t.Fatalf("DoS cap violated: limit=%d (max=%d) for query %q", plan.Limit, maxQueryLimit, rawQuery)
			}
			if plan.Offset < 0 {
				t.Fatalf("negative offset=%d for query %q", plan.Offset, rawQuery)
			}
			for _, cond := range plan.Filters {
				if cond.Op == types.OpIn && len(cond.Values) > maxInFilterItems {
					t.Fatalf("DoS cap violated: in list len=%d (max=%d) for query %q", len(cond.Values), maxInFilterItems, rawQuery)
				}
				if cond.Value.Kind == types.ValFloat && (math.IsNaN(cond.Value.Flt) || math.IsInf(cond.Value.Flt, 0)) {
					t.Fatalf("non-finite float accepted in filter %q for query %q", cond.Column, rawQuery)
				}
				for _, v := range cond.Values {
					if v.Kind == types.ValFloat && (math.IsNaN(v.Flt) || math.IsInf(v.Flt, 0)) {
						t.Fatalf("non-finite float accepted in 'in' filter %q for query %q", cond.Column, rawQuery)
					}
				}
			}
		}
	})
}

func newRedTeamStack(t *testing.T, srvCfg ServerConfig, hubCfg realtime.HubConfig, authCfg auth.Config) (*Server, *mockEngine, *storage.Service, *realtime.Hub) {
	t.Helper()
	tr := transport.NewMockTransport(2)
	storageTopic, err := tr.CreateTopic(context.Background(), "#_storage")
	if err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	eng := newMockEngine(tr, storageTopic)
	store := storage.NewService(eng, tr)
	hub := realtime.NewHubWithConfig(eng, hubCfg)
	authn := auth.New(authCfg)
	srv := NewServerWithConfig(eng, tr, store, hub, authn, nil, srvCfg)
	return srv, eng, store, hub
}

func TestRedTeam_RateLimiterSpoofingAndLRUBound(t *testing.T) {
	t.Run("untrusted RemoteAddr cannot bypass rate limit with rotating X-Forwarded-For", func(t *testing.T) {
		srv, _, _, _ := newRedTeamStack(t, ServerConfig{
			RateLimitRPS:   0.01,
			RateLimitBurst: 3,
		}, realtime.HubConfig{}, auth.Config{ServiceKey: "svc", AnonKey: "anon"})

		got429 := false
		for i := 0; i < 10; i++ {
			req := httptest.NewRequest(http.MethodGet, "/health/live", nil)
			req.RemoteAddr = "198.51.100.7:12345"
			req.Header.Set("X-Forwarded-For", fmt.Sprintf("1.2.3.%d", i+1))
			req.Header.Set("X-Real-IP", fmt.Sprintf("1.2.4.%d", i+1))
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, req)
			if i < 3 && w.Code != http.StatusOK {
				t.Fatalf("req %d expected 200, got %d", i, w.Code)
			}
			if w.Code == http.StatusTooManyRequests {
				got429 = true
			}
		}
		if !got429 {
			t.Fatal("expected 429 from untrusted RemoteAddr despite rotating X-Forwarded-For")
		}
	})

	t.Run("trusted proxy CIDR tracks real client IP accurately and blocks spoofed leftmost XFF", func(t *testing.T) {
		srv, _, _, _ := newRedTeamStack(t, ServerConfig{
			TrustedProxies: []string{"10.0.0.0/8"},
			RateLimitRPS:   0.01,
			RateLimitBurst: 2,
		}, realtime.HubConfig{}, auth.Config{ServiceKey: "svc", AnonKey: "anon"})

		// Different real clients behind trusted proxy should each get their own bucket.
		for i := 1; i <= 5; i++ {
			req := httptest.NewRequest(http.MethodGet, "/health/live", nil)
			req.RemoteAddr = "10.1.2.3:54321"
			req.Header.Set("X-Forwarded-For", fmt.Sprintf("203.0.113.%d", i))
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, req)
			if w.Code != http.StatusOK {
				t.Fatalf("distinct client %d behind trusted proxy got %d, want 200", i, w.Code)
			}
		}

		// Same client behind trusted proxy attempting to spoof leftmost XFF entry must still be limited.
		got429 := false
		for i := 0; i < 6; i++ {
			req := httptest.NewRequest(http.MethodGet, "/health/live", nil)
			req.RemoteAddr = "10.1.2.3:54321"
			req.Header.Set("X-Forwarded-For", fmt.Sprintf("9.9.9.%d, 203.0.113.99, 10.2.3.4", i))
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, req)
			if w.Code == http.StatusTooManyRequests {
				got429 = true
			}
		}
		if !got429 {
			t.Fatal("expected 429 when same client IP behind trusted proxy exceeds burst despite spoofed leftmost XFF")
		}
	})

	t.Run("flooding 10000 unique IPs keeps LRU bounded at <= 4096", func(t *testing.T) {
		lim := newIPRateLimiter(10, 5, nil)
		for i := 0; i < 10000; i++ {
			a := (i / 250) % 250
			b := i % 250
			req := httptest.NewRequest(http.MethodGet, "/health/live", nil)
			req.RemoteAddr = fmt.Sprintf("198.18.%d.%d:4444", a, b)
			_ = lim.allow(req)
		}
		if got := lim.trackedCount(); got > maxRateLimitTrackedIPs {
			t.Fatalf("LRU unbounded: trackedCount=%d > %d", got, maxRateLimitTrackedIPs)
		}
		if got := lim.trackedCount(); got != maxRateLimitTrackedIPs {
			t.Fatalf("expected trackedCount=%d after 10k unique IPs, got %d", maxRateLimitTrackedIPs, got)
		}
	})
}

func TestRedTeam_WebSocketAndRealtimeSecurity(t *testing.T) {
	srv, eng, _, hub := newRedTeamStack(
		t,
		ServerConfig{AllowedOrigins: []string{"https://allowed.example"}},
		realtime.HubConfig{
			AllowedOrigins: []string{"https://allowed.example"},
			MaxConnections: 10,
			MaxConnsPerIP:  2,
		},
		auth.Config{ServiceKey: "svc_key", AnonKey: "anon_key"},
	)

	ctx := context.Background()
	_, err := eng.CreateTable(ctx, types.TableSchema{
		Name:   "public_tbl",
		Strict: true,
		ACL:    types.TableACL{PublicRead: true, PublicWrite: false},
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColInt, PrimaryKey: true},
			{Name: "msg", Type: types.ColString},
		},
	})
	if err != nil {
		t.Fatalf("CreateTable public_tbl: %v", err)
	}
	_, err = eng.CreateTable(ctx, types.TableSchema{
		Name:   "private_tbl",
		Strict: true,
		ACL:    types.TableACL{PublicRead: false, PublicWrite: false},
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColInt, PrimaryKey: true},
			{Name: "secret", Type: types.ColString},
		},
	})
	if err != nil {
		t.Fatalf("CreateTable private_tbl: %v", err)
	}

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/realtime/v1/ws"

	t.Run("anon cannot escalate WS subscription to * or private_tbl", func(t *testing.T) {
		hdr := http.Header{}
		hdr.Set("apikey", "anon_key")
		conn, resp, err := websocket.DefaultDialer.Dial(wsURL+"?table=public_tbl", hdr)
		if err != nil {
			t.Fatalf("WS dial failed: %v (resp=%v)", err, resp)
		}
		defer conn.Close()

		// Attempt wildcard escalation and private table escalation.
		for _, target := range []string{"*", "private_tbl"} {
			if err := conn.WriteJSON(map[string]string{"action": "subscribe", "table": target}); err != nil {
				t.Fatalf("WriteJSON(%s): %v", target, err)
			}
			_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
			var msg map[string]any
			if err := conn.ReadJSON(&msg); err != nil {
				t.Fatalf("ReadJSON(%s): %v", target, err)
			}
			if msg["type"] != "error" || msg["error"] != "forbidden" {
				t.Fatalf("expected forbidden error for subscribe %q, got %#v", target, msg)
			}
		}

		// Insert into private_tbl first, then public_tbl — client must ONLY receive public_tbl!
		if _, err := eng.Insert(ctx, "private_tbl", []map[string]any{{"id": 1, "secret": "top-secret"}}, types.WriteOpts{}); err != nil {
			t.Fatalf("Insert private_tbl: %v", err)
		}
		if _, err := eng.Insert(ctx, "public_tbl", []map[string]any{{"id": 1, "msg": "hello"}}, types.WriteOpts{}); err != nil {
			t.Fatalf("Insert public_tbl: %v", err)
		}

		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		var ev types.ChangeEvent
		if err := conn.ReadJSON(&ev); err != nil {
			t.Fatalf("ReadJSON event: %v", err)
		}
		if ev.Table != "public_tbl" {
			t.Fatalf("PRIVILEGE ESCALATION: anon received event from table %q: %#v", ev.Table, ev)
		}
	})

	t.Run("disallowed Origin on WS upgrade returns 403", func(t *testing.T) {
		hdr := http.Header{}
		hdr.Set("apikey", "svc_key")
		hdr.Set("Origin", "https://evil.com")
		conn, resp, err := websocket.DefaultDialer.Dial(wsURL+"?table=public_tbl", hdr)
		if err == nil {
			conn.Close()
			t.Fatal("expected WS upgrade with Origin: https://evil.com to be rejected")
		}
		if resp == nil || resp.StatusCode != http.StatusForbidden {
			code := 0
			if resp != nil {
				code = resp.StatusCode
			}
			t.Fatalf("expected 403 for evil Origin, got %d (err=%v)", code, err)
		}
	})

	t.Run("per-IP WS and SSE connection exhaustion returns 429 and frees slots on disconnect", func(t *testing.T) {
		// Wait briefly for prior WS connection cleanup.
		deadline := time.Now().Add(2 * time.Second)
		for hub.ActiveConnections() > 0 && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}

		hdr := http.Header{}
		hdr.Set("apikey", "svc_key")

		c1, _, err := websocket.DefaultDialer.Dial(wsURL+"?table=public_tbl", hdr)
		if err != nil {
			t.Fatalf("dial 1: %v", err)
		}
		c2, _, err := websocket.DefaultDialer.Dial(wsURL+"?table=public_tbl", hdr)
		if err != nil {
			c1.Close()
			t.Fatalf("dial 2: %v", err)
		}

		// 3rd WS from same IP must get 429.
		c3, resp3, err := websocket.DefaultDialer.Dial(wsURL+"?table=public_tbl", hdr)
		if err == nil {
			c3.Close()
			c1.Close()
			c2.Close()
			t.Fatal("expected 3rd WS from same IP to fail with 429")
		}
		if resp3 == nil || resp3.StatusCode != http.StatusTooManyRequests {
			c1.Close()
			c2.Close()
			t.Fatalf("expected 429 on 3rd WS, got resp=%v err=%v", resp3, err)
		}

		// 3rd SSE from same IP must also get 429.
		sseReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/realtime/v1/sse?table=public_tbl", nil)
		sseReq.Header.Set("apikey", "svc_key")
		sseResp, err := http.DefaultClient.Do(sseReq)
		if err != nil {
			c1.Close()
			c2.Close()
			t.Fatalf("SSE request failed: %v", err)
		}
		sseResp.Body.Close()
		if sseResp.StatusCode != http.StatusTooManyRequests {
			c1.Close()
			c2.Close()
			t.Fatalf("expected 429 on SSE when per-IP cap hit, got %d", sseResp.StatusCode)
		}

		// Close both WS connections and verify slots are released cleanly.
		_ = c1.Close()
		_ = c2.Close()
		deadline = time.Now().Add(2 * time.Second)
		for hub.ActiveConnections() > 0 && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		if got := hub.ActiveConnections(); got != 0 {
			t.Fatalf("expected 0 active connections after close, got %d", got)
		}

		// Open an SSE connection now and verify it succeeds and frees its slot on cancel.
		sseCtx, cancel := context.WithCancel(context.Background())
		sseReq2, _ := http.NewRequestWithContext(sseCtx, http.MethodGet, ts.URL+"/realtime/v1/sse?table=public_tbl", nil)
		sseReq2.Header.Set("apikey", "svc_key")
		sseResp2, err := http.DefaultClient.Do(sseReq2)
		if err != nil {
			cancel()
			t.Fatalf("SSE after cleanup failed: %v", err)
		}
		if sseResp2.StatusCode != http.StatusOK {
			sseResp2.Body.Close()
			cancel()
			t.Fatalf("expected 200 SSE after cleanup, got %d", sseResp2.StatusCode)
		}
		sc := bufio.NewScanner(sseResp2.Body)
		sc.Scan() // read first SSE line
		cancel()
		sseResp2.Body.Close()

		deadline = time.Now().Add(2 * time.Second)
		for hub.ActiveConnections() > 0 && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		if got := hub.ActiveConnections(); got != 0 {
			t.Fatalf("expected 0 active connections after SSE cancel, got %d", got)
		}
	})
}

func TestRedTeam_StorageSecurityAndXSS(t *testing.T) {
	srv, _, store, _ := newRedTeamStack(
		t,
		ServerConfig{},
		realtime.HubConfig{},
		auth.Config{ServiceKey: "svc_key", AnonKey: "anon_key"},
	)

	ctx := context.Background()
	if _, err := store.CreateBucket(ctx, "pub", true); err != nil {
		t.Fatalf("CreateBucket pub: %v", err)
	}
	if _, err := store.CreateBucket(ctx, "priv", false); err != nil {
		t.Fatalf("CreateBucket priv: %v", err)
	}
	if _, err := store.Upload(ctx, "priv", "secret.txt", "text/plain", strings.NewReader("top-secret")); err != nil {
		t.Fatalf("Upload priv/secret.txt: %v", err)
	}
	if _, err := store.Upload(ctx, "pub", "readme.txt", "text/plain", strings.NewReader("hello")); err != nil {
		t.Fatalf("Upload pub/readme.txt: %v", err)
	}

	t.Run("path traversal attempts rejected with 400 or 404 (never 2xx or 3xx)", func(t *testing.T) {
		ts := httptest.NewServer(srv.Handler())
		defer ts.Close()
		client := &http.Client{
			CheckRedirect: func(req *http.Request, via []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}

		// Test direct HTTP raw requests (including raw traversal, %2F traversal, backslash, null byte).
		rawTargets := []string{
			"/storage/v1/object/pub/../../etc/passwd",
			"/storage/v1/object/pub/../priv/secret.txt",
			"/storage/v1/object/pub/..%2Fsecret",
			"/storage/v1/object/pub/..%2Fpriv%2Fsecret.txt",
			"/storage/v1/object/pub/a%5Cb",
			"/storage/v1/object/pub/foo%00bar.txt",
		}
		for _, method := range []string{http.MethodGet, http.MethodPost, http.MethodDelete} {
			for _, rawPath := range rawTargets {
				req, err := http.NewRequest(method, ts.URL+rawPath, strings.NewReader("payload"))
				if err != nil {
					t.Fatalf("NewRequest %s %s: %v", method, rawPath, err)
				}
				// Preserve exact raw path so Go client doesn't normalize it away before server sees it.
				req.URL.Opaque = rawPath
				req.Header.Set("apikey", "svc_key")
				resp, err := client.Do(req)
				if err != nil {
					// Go HTTP server itself may reject raw NUL/malformed requests at transport layer.
					continue
				}
				body, _ := io.ReadAll(resp.Body)
				resp.Body.Close()
				if resp.StatusCode != http.StatusBadRequest && resp.StatusCode != http.StatusNotFound {
					t.Fatalf("%s %s returned status %d (body=%q), want 400 or 404", method, rawPath, resp.StatusCode, string(body))
				}
			}
		}

		// Also verify storage.Service directly rejects traversal/backslash/null bytes.
		for _, bad := range []string{"../../etc/passwd", "../secret", "a\\b", "foo\x00bar", "", "/"} {
			if _, err := store.Upload(ctx, "pub", bad, "text/plain", strings.NewReader("x")); !errors.Is(err, types.ErrValidation) {
				t.Fatalf("store.Upload(%q) expected ErrValidation, got %v", bad, err)
			}
			if _, _, err := store.Download(ctx, "pub", bad); !errors.Is(err, types.ErrValidation) {
				t.Fatalf("store.Download(%q) expected ErrValidation, got %v", bad, err)
			}
		}
	})

	t.Run("anon forbidden from upload, overwrite, delete, private download, and bucket list", func(t *testing.T) {
		checks := []struct {
			name   string
			method string
			path   string
			body   string
		}{
			{"upload new", http.MethodPost, "/storage/v1/object/pub/anon.txt", "data"},
			{"overwrite existing", http.MethodPut, "/storage/v1/object/pub/readme.txt", "pwned"},
			{"delete object", http.MethodDelete, "/storage/v1/object/pub/readme.txt", ""},
			{"private download", http.MethodGet, "/storage/v1/object/priv/secret.txt", ""},
			{"list buckets", http.MethodGet, "/storage/v1/bucket", ""},
			{"create bucket", http.MethodPost, "/storage/v1/bucket", `{"name":"evil","public":true}`},
			{"delete bucket", http.MethodDelete, "/storage/v1/bucket/pub", ""},
			{"list private bucket objects", http.MethodGet, "/storage/v1/object/list/priv", ""},
		}
		for _, tc := range checks {
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			req.Header.Set("apikey", "anon_key")
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, req)
			if w.Code != http.StatusForbidden {
				t.Fatalf("anon %s (%s %s): got %d, want 403 (body=%s)", tc.name, tc.method, tc.path, w.Code, w.Body.String())
			}
		}
	})

	t.Run("active HTML and SVG uploads served with nosniff, sandbox CSP, Referrer-Policy, and attachment disposition", func(t *testing.T) {
		cases := []struct {
			path string
			ct   string
			body string
		}{
			{"xss.html", "text/html", "<script>alert(1)</script>"},
			{"xss.svg", "image/svg+xml", "<svg onload=alert(1)></svg>"},
		}
		for _, tc := range cases {
			upReq := httptest.NewRequest(http.MethodPost, "/storage/v1/object/pub/"+tc.path, strings.NewReader(tc.body))
			upReq.Header.Set("apikey", "svc_key")
			upReq.Header.Set("Content-Type", tc.ct)
			upW := httptest.NewRecorder()
			srv.ServeHTTP(upW, upReq)
			if upW.Code != http.StatusCreated {
				t.Fatalf("upload %s: got %d (%s)", tc.path, upW.Code, upW.Body.String())
			}

			dlReq := httptest.NewRequest(http.MethodGet, "/storage/v1/object/pub/"+tc.path, nil)
			dlW := httptest.NewRecorder()
			srv.ServeHTTP(dlW, dlReq)
			if dlW.Code != http.StatusOK {
				t.Fatalf("download %s: got %d (%s)", tc.path, dlW.Code, dlW.Body.String())
			}

			if got := dlW.Header().Get("X-Content-Type-Options"); got != "nosniff" {
				t.Fatalf("%s missing nosniff: got %q", tc.path, got)
			}
			if got := dlW.Header().Get("Content-Security-Policy"); got != "default-src 'none'; sandbox" {
				t.Fatalf("%s wrong CSP: got %q", tc.path, got)
			}
			if got := dlW.Header().Get("Referrer-Policy"); got != "no-referrer" {
				t.Fatalf("%s wrong Referrer-Policy: got %q", tc.path, got)
			}
			if got := dlW.Header().Get("Content-Disposition"); got != "attachment" {
				t.Fatalf("%s wrong Content-Disposition: got %q", tc.path, got)
			}
		}
	})
}

func TestRedTeam_APIAuthDoSAndErrorSanitization(t *testing.T) {
	srv, eng, _, _ := newRedTeamStack(
		t,
		ServerConfig{},
		realtime.HubConfig{},
		auth.Config{
			ServiceKey:       "svc_secret",
			AnonKey:          "anon_secret",
			AllowQueryAPIKey: false,
		},
	)

	ctx := context.Background()
	_, err := eng.CreateTable(ctx, types.TableSchema{
		Name:   "pub_write",
		Strict: false,
		ACL:    types.TableACL{PublicRead: true, PublicWrite: true},
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColInt, PrimaryKey: true},
			{Name: "meta", Type: types.ColJSON},
		},
	})
	if err != nil {
		t.Fatalf("CreateTable pub_write: %v", err)
	}
	_, err = eng.CreateTable(ctx, types.TableSchema{
		Name:   "readonly_tbl",
		Strict: true,
		ACL:    types.TableACL{PublicRead: true, PublicWrite: false},
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColInt, PrimaryKey: true},
			{Name: "note", Type: types.ColString},
		},
	})
	if err != nil {
		t.Fatalf("CreateTable readonly_tbl: %v", err)
	}

	t.Run("query ?apikey rejected with 401 when AllowQueryAPIKey is false", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/admin/v1/tables?apikey=svc_secret", nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		if w.Code != http.StatusUnauthorized {
			t.Fatalf("expected 401 for ?apikey= when disabled, got %d (%s)", w.Code, w.Body.String())
		}
	})

	t.Run("DoS caps: 501 rows insert, limit=1001, in.(501), 1000-level nested JSON", func(t *testing.T) {
		// 501 rows insert -> 400
		var rowsBuf bytes.Buffer
		rowsBuf.WriteByte('[')
		for i := 1; i <= 501; i++ {
			if i > 1 {
				rowsBuf.WriteByte(',')
			}
			fmt.Fprintf(&rowsBuf, `{"id":%d}`, i)
		}
		rowsBuf.WriteByte(']')
		req := httptest.NewRequest(http.MethodPost, "/rest/v1/pub_write", &rowsBuf)
		req.Header.Set("apikey", "svc_secret")
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		if w.Code != http.StatusBadRequest {
			t.Fatalf("501-row insert: got %d, want 400 (%s)", w.Code, w.Body.String())
		}

		// limit=1001 -> 400
		req = httptest.NewRequest(http.MethodGet, "/rest/v1/pub_write?limit=1001", nil)
		req.Header.Set("apikey", "svc_secret")
		w = httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		if w.Code != http.StatusBadRequest {
			t.Fatalf("limit=1001: got %d, want 400 (%s)", w.Code, w.Body.String())
		}

		// in.(1,2,...,501) -> 400
		items := make([]string, 501)
		for i := 0; i < 501; i++ {
			items[i] = strconv.Itoa(i + 1)
		}
		req = httptest.NewRequest(http.MethodGet, "/rest/v1/pub_write?id=in.("+strings.Join(items, ",")+")", nil)
		req.Header.Set("apikey", "svc_secret")
		w = httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		if w.Code != http.StatusBadRequest {
			t.Fatalf("in.(501 items): got %d, want 400 (%s)", w.Code, w.Body.String())
		}

		// Deeply nested JSON (1000 levels) -> graceful 400
		nested := `{"id":1,"meta":` + strings.Repeat(`{"a":`, 1000) + `1` + strings.Repeat(`}`, 1000) + `}`
		req = httptest.NewRequest(http.MethodPost, "/rest/v1/pub_write", strings.NewReader(nested))
		req.Header.Set("apikey", "svc_secret")
		w = httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		if w.Code != http.StatusBadRequest {
			t.Fatalf("1000-level nested JSON insert: got %d, want 400 (%s)", w.Code, w.Body.String())
		}

		// Also verify PATCH and TX reject 1000-level nested JSON with 400.
		nestedPatch := `{"meta":` + strings.Repeat(`[`, 1000) + `1` + strings.Repeat(`]`, 1000) + `}`
		req = httptest.NewRequest(http.MethodPatch, "/rest/v1/pub_write?id=eq.1", strings.NewReader(nestedPatch))
		req.Header.Set("apikey", "svc_secret")
		w = httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		if w.Code != http.StatusBadRequest {
			t.Fatalf("1000-level nested JSON patch: got %d, want 400 (%s)", w.Code, w.Body.String())
		}
	})

	t.Run("tx 51 ops rejected with 400 and anon multi-op ACL bypass rejected with 403 and 0 ops executed", func(t *testing.T) {
		ops := make([]map[string]any, 51)
		for i := range ops {
			ops[i] = map[string]any{
				"op":    "insert",
				"table": "pub_write",
				"rows":  []map[string]any{{"id": i + 1}},
			}
		}
		payload, _ := json.Marshal(map[string]any{"ops": ops})
		req := httptest.NewRequest(http.MethodPost, "/rest/v1/tx", bytes.NewReader(payload))
		req.Header.Set("apikey", "svc_secret")
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		if w.Code != http.StatusBadRequest {
			t.Fatalf("51-op tx: got %d, want 400 (%s)", w.Code, w.Body.String())
		}

		// anon tries to sneak a write to readonly_tbl alongside pub_write in a single tx.
		sneakPayload := `{
			"ops": [
				{"op": "insert", "table": "pub_write", "rows": [{"id": 777}]},
				{"op": "insert", "table": "readonly_tbl", "rows": [{"id": 1, "note": "hacked"}]}
			]
		}`
		req = httptest.NewRequest(http.MethodPost, "/rest/v1/tx", strings.NewReader(sneakPayload))
		req.Header.Set("apikey", "anon_secret")
		w = httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		if w.Code != http.StatusForbidden {
			t.Fatalf("anon sneak tx: got %d, want 403 (%s)", w.Code, w.Body.String())
		}

		// Verify 0 ops executed in pub_write and readonly_tbl.
		resPub, err := eng.Query(ctx, types.QueryPlan{Table: "pub_write"})
		if err != nil {
			t.Fatalf("Query pub_write: %v", err)
		}
		if len(resPub.Rows) != 0 {
			t.Fatalf("ACL bypass side-effect: expected 0 rows in pub_write, got %d", len(resPub.Rows))
		}
		resPriv, err := eng.Query(ctx, types.QueryPlan{Table: "readonly_tbl"})
		if err != nil {
			t.Fatalf("Query readonly_tbl: %v", err)
		}
		if len(resPriv.Rows) != 0 {
			t.Fatalf("ACL bypass: expected 0 rows in readonly_tbl, got %d", len(resPriv.Rows))
		}
	})

	t.Run("simulated 500 error strips bot token and returns sanitized internal_error + request_id", func(t *testing.T) {
		eng.mu.Lock()
		eng.injectQueryErr = errors.New(`Post "https://api.telegram.org/bot123456:SECRET_TOKEN/sendMessage": EOF`)
		eng.mu.Unlock()
		defer func() {
			eng.mu.Lock()
			eng.injectQueryErr = nil
			eng.mu.Unlock()
		}()

		req := httptest.NewRequest(http.MethodGet, "/rest/v1/pub_write", nil)
		req.Header.Set("apikey", "svc_secret")
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)

		if w.Code != http.StatusInternalServerError {
			t.Fatalf("expected 500, got %d", w.Code)
		}
		rawBody := w.Body.String()
		if strings.Contains(rawBody, "SECRET_TOKEN") || strings.Contains(rawBody, "bot123456") {
			t.Fatalf("TOKEN LEAKED IN HTTP RESPONSE: %s", rawBody)
		}
		var eb errorBody
		if err := json.Unmarshal(w.Body.Bytes(), &eb); err != nil {
			t.Fatalf("invalid error JSON: %v", err)
		}
		if eb.Code != "internal_error" {
			t.Fatalf("expected code=internal_error, got %q", eb.Code)
		}
		if eb.RequestID == "" {
			t.Fatalf("expected non-empty request_id in 500 error response")
		}
	})

	t.Run("strict CORS behavior: empty AllowedOrigins denies cross-origin; configured origin matches exact only", func(t *testing.T) {
		// 1. Empty AllowedOrigins
		req := httptest.NewRequest(http.MethodGet, "/health/live", nil)
		req.Header.Set("Origin", "https://evil.com")
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		if got := w.Header().Get("Access-Control-Allow-Origin"); got != "" {
			t.Fatalf("empty AllowedOrigins sent ACAO=%q", got)
		}

		optReq := httptest.NewRequest(http.MethodOptions, "/rest/v1/pub_write", nil)
		optReq.Header.Set("Origin", "https://evil.com")
		optW := httptest.NewRecorder()
		srv.ServeHTTP(optW, optReq)
		if optW.Code != http.StatusForbidden {
			t.Fatalf("empty AllowedOrigins cross-origin OPTIONS: got %d, want 403", optW.Code)
		}
		if got := optW.Header().Get("Access-Control-Allow-Origin"); got != "" {
			t.Fatalf("rejected OPTIONS leaked ACAO=%q", got)
		}

		// 2. Configured AllowedOrigins: exact match only
		srvCORS, _, _, _ := newRedTeamStack(
			t,
			ServerConfig{AllowedOrigins: []string{"https://app.example.com"}},
			realtime.HubConfig{},
			auth.Config{ServiceKey: "svc_secret"},
		)

		goodReq := httptest.NewRequest(http.MethodOptions, "/health/live", nil)
		goodReq.Header.Set("Origin", "https://app.example.com")
		goodW := httptest.NewRecorder()
		srvCORS.ServeHTTP(goodW, goodReq)
		if goodW.Code != http.StatusNoContent {
			t.Fatalf("exact origin OPTIONS: got %d, want 204", goodW.Code)
		}
		if got := goodW.Header().Get("Access-Control-Allow-Origin"); got != "https://app.example.com" {
			t.Fatalf("exact origin ACAO: got %q", got)
		}

		for _, badOrigin := range []string{
			"https://evil.com",
			"https://app.example.com.evil.com",
			"http://app.example.com",
			"https://app.example.com:8443",
			"https://sub.app.example.com",
		} {
			badReq := httptest.NewRequest(http.MethodOptions, "/health/live", nil)
			badReq.Header.Set("Origin", badOrigin)
			badW := httptest.NewRecorder()
			srvCORS.ServeHTTP(badW, badReq)
			if badW.Code != http.StatusForbidden {
				t.Fatalf("bad origin %q OPTIONS: got %d, want 403", badOrigin, badW.Code)
			}
			if got := badW.Header().Get("Access-Control-Allow-Origin"); got != "" {
				t.Fatalf("bad origin %q leaked ACAO=%q", badOrigin, got)
			}
		}
	})
}

// --- Round 2: Tx Fuzzing, LIKE/ILIKE ReDoS, Storage Cross-Bucket Cache Isolation, Realtime Slow-Reader Abuse ---

func FuzzParseTxRequest(f *testing.F) {
	f.Add([]byte(`{"ops":[{"op":"insert","table":"items","rows":[{"id":1,"name":"a"}]}]}`))
	f.Add([]byte(`{"ops":[{"op":"update","table":"items","filters":{"id":"eq.1"},"inc":{"id":1}}]}`))
	f.Add([]byte(`{"ops":[{"op":"update","table":"items","filters":[{"column":"id","op":"in","values":[1,2,3]}],"patch":{"name":"b"}}]}`))
	f.Add([]byte(`{"ops":[{"op":"delete","table":"items","filters":[{"column":"name","op":"is","value":null}]}]}`))
	f.Add([]byte(`{"ops":[]}`))
	f.Add([]byte(`{"ops":[{"op":"bogus","table":"items"}]}`))
	f.Add([]byte(`{"ops":[{"op":"update","table":"items","filters":123}]}`))
	f.Add([]byte(`{"ops":[{"op":"update","table":"items","filters":[{"column":"id","op":"eq","value":"NaN"}]}]}`))
	f.Add([]byte(`{`))
	f.Add([]byte(`null`))
	f.Add([]byte(strings.Repeat(`{"a":`, 100) + `1` + strings.Repeat(`}`, 100)))

	tr := transport.NewMockTransport(1)
	topicID, err := tr.CreateTopic(context.Background(), "#_storage")
	if err != nil {
		f.Fatalf("CreateTopic: %v", err)
	}
	eng := newMockEngine(tr, topicID)
	_, err = eng.CreateTable(context.Background(), types.TableSchema{
		Name:   "items",
		Strict: true,
		ACL:    types.TableACL{PublicRead: true, PublicWrite: true},
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColInt, PrimaryKey: true},
			{Name: "name", Type: types.ColString},
			{Name: "score", Type: types.ColFloat},
		},
	})
	if err != nil {
		f.Fatalf("CreateTable: %v", err)
	}
	srv := NewServerWithConfig(eng, tr, nil, nil, auth.New(auth.Config{ServiceKey: "svc"}), nil, ServerConfig{})

	f.Fuzz(func(t *testing.T, body []byte) {
		req := httptest.NewRequest(http.MethodPost, "/rest/v1/tx", bytes.NewReader(body))
		req.Header.Set("apikey", "svc")
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		// Must never panic and must always produce a valid HTTP status & JSON response.
		if w.Code < 200 || w.Code >= 600 {
			t.Fatalf("invalid HTTP status %d", w.Code)
		}
		if w.Body.Len() > 0 && !json.Valid(w.Body.Bytes()) {
			t.Fatalf("handleRestTx emitted invalid JSON: %q", w.Body.String())
		}
	})
}

func TestRedTeam_LikeILikeNoReDoS(t *testing.T) {
	ctx := context.Background()
	tr := transport.NewMockTransport(2)
	db := engine.New(tr, engine.Config{
		CheckpointInterval:  10 * time.Second,
		AsyncFlushInterval:  20 * time.Millisecond,
		DeleteBatchInterval: 20 * time.Millisecond,
	})
	if err := db.Open(ctx); err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	defer db.Close(ctx)

	_, err := db.CreateTable(ctx, types.TableSchema{
		Name:   "texts",
		Strict: true,
		ACL:    types.TableACL{PublicRead: true, PublicWrite: false},
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColInt, PrimaryKey: true},
			{Name: "col", Type: types.ColString},
		},
	})
	if err != nil {
		t.Fatalf("CreateTable: %v", err)
	}

	// Insert adversarial 200-char string of 'a's ending in 'x'.
	evilText := strings.Repeat("a", 200) + "x"
	if _, err := db.Insert(ctx, "texts", []map[string]any{
		{"id": 1, "col": evilText},
	}, types.WriteOpts{Durability: types.DurabilitySync}); err != nil {
		t.Fatalf("Insert: %v", err)
	}

	srv := NewServer(db, tr, nil, nil, auth.New(auth.Config{ServiceKey: "svc", AnonKey: "anon"}), nil)

	// 40 repeating "%a" followed by "%b" (classic exponential backtracking ReDoS input).
	pattern := "a" + strings.Repeat("%a", 40) + "%b"
	for _, op := range []string{"like", "ilike"} {
		q := url.Values{"col": {op + "." + pattern}}
		req := httptest.NewRequest(http.MethodGet, "/rest/v1/texts?"+q.Encode(), nil)
		req.Header.Set("apikey", "anon")
		w := httptest.NewRecorder()

		start := time.Now()
		srv.ServeHTTP(w, req)
		elapsed := time.Since(start)

		if w.Code != http.StatusOK {
			t.Fatalf("%s query failed: status=%d body=%s", op, w.Code, w.Body.String())
		}
		if elapsed > 10*time.Millisecond {
			t.Fatalf("ALGORITHMIC DoS / ReDoS in %s: took %v (> 10ms) for 40x %%a pattern", op, elapsed)
		}
		if strings.TrimSpace(w.Body.String()) != "[]" {
			t.Fatalf("expected no match ([]), got %s", w.Body.String())
		}
	}
}

func TestRedTeam_StorageCrossBucketCacheACLIsolationAndUploadAbuse(t *testing.T) {
	ctx := context.Background()
	tr := transport.NewMockTransport(2)
	storageTopic, err := tr.CreateTopic(ctx, "#_storage")
	if err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	eng := newMockEngine(tr, storageTopic)
	store := storage.NewServiceWithConfig(eng, tr, storage.ServiceConfig{
		BlobCacheMB:          8,
		MaxCacheItemBytes:    1 << 20,
		MaxUploadConcurrency: 4,
	})
	authn := auth.New(auth.Config{ServiceKey: "svc_key", AnonKey: "anon_key"})
	srv := NewServerWithConfig(eng, tr, store, nil, authn, nil, ServerConfig{})

	if _, err := store.CreateBucket(ctx, "pub", true); err != nil {
		t.Fatalf("CreateBucket pub: %v", err)
	}
	if _, err := store.CreateBucket(ctx, "priv", false); err != nil {
		t.Fatalf("CreateBucket priv: %v", err)
	}

	// Put the EXACT SAME bytes (identical SHA256 & ETag!) into both public and private buckets.
	sharedContent := []byte("shared-secret-identical-bytes-0123456789")
	pubObj, err := store.Upload(ctx, "pub", "shared.txt", "text/plain", bytes.NewReader(sharedContent))
	if err != nil {
		t.Fatalf("Upload pub: %v", err)
	}
	privObj, err := store.Upload(ctx, "priv", "shared.txt", "text/plain", bytes.NewReader(sharedContent))
	if err != nil {
		t.Fatalf("Upload priv: %v", err)
	}
	if pubObj.SHA256 != privObj.SHA256 {
		t.Fatalf("expected identical SHA256, got %s vs %s", pubObj.SHA256, privObj.SHA256)
	}
	etag := `"` + pubObj.SHA256 + `"`

	// 1. Warm the RAM LRU cache by fetching from the public bucket as anon.
	warmReq := httptest.NewRequest(http.MethodGet, "/storage/v1/object/pub/shared.txt", nil)
	warmReq.Header.Set("apikey", "anon_key")
	warmW := httptest.NewRecorder()
	srv.ServeHTTP(warmW, warmReq)
	if warmW.Code != http.StatusOK {
		t.Fatalf("warm public GET: got %d, want 200", warmW.Code)
	}
	_, _, _, entries := store.CacheStats()
	if entries < 1 {
		t.Fatalf("expected RAM LRU cache to be warmed (>=1 entry), got %d", entries)
	}

	// 2. Now attack the PRIVATE bucket with anon (and unauthenticated) across GET, HEAD, and conditional If-None-Match!
	for _, tc := range []struct {
		name       string
		method     string
		apiKey     string
		ifNone     string
		wantStatus int
	}{
		{"anon GET private", http.MethodGet, "anon_key", "", http.StatusForbidden},
		{"anon HEAD private", http.MethodHead, "anon_key", "", http.StatusForbidden},
		{"anon conditional GET with matching ETag", http.MethodGet, "anon_key", etag, http.StatusForbidden},
		{"anon conditional HEAD with matching ETag", http.MethodHead, "anon_key", etag, http.StatusForbidden},
		{"anon conditional GET with wildcard *", http.MethodGet, "anon_key", "*", http.StatusForbidden},
		{"unauth GET private", http.MethodGet, "", "", http.StatusUnauthorized},
		{"unauth conditional GET with matching ETag", http.MethodGet, "", etag, http.StatusUnauthorized},
	} {
		req := httptest.NewRequest(tc.method, "/storage/v1/object/priv/shared.txt", nil)
		if tc.apiKey != "" {
			req.Header.Set("apikey", tc.apiKey)
		}
		if tc.ifNone != "" {
			req.Header.Set("If-None-Match", tc.ifNone)
		}
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		if w.Code != tc.wantStatus {
			t.Fatalf("%s: got status %d (body=%q), want %d (NEVER 200 or 304!)", tc.name, w.Code, w.Body.String(), tc.wantStatus)
		}
	}

	// 3. Upload abuse: spoofed small Content-Length & chunked transfer encoding exceeding MaxBlobBytes.
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	maxBytes := tr.MaxBlobBytes()
	oversized := bytes.Repeat([]byte("A"), maxBytes+1024)

	// 3a. Chunked transfer encoding (ContentLength = -1) exceeding MaxBlobBytes -> MUST return 413.
	chunkedReq, err := http.NewRequest(http.MethodPost, ts.URL+"/storage/v1/object/pub/chunked_big.bin", io.NopCloser(bytes.NewReader(oversized)))
	if err != nil {
		t.Fatalf("NewRequest chunked: %v", err)
	}
	chunkedReq.ContentLength = -1
	chunkedReq.Header.Set("apikey", "svc_key")
	chunkedReq.Header.Set("Content-Type", "application/octet-stream")
	chunkedResp, err := http.DefaultClient.Do(chunkedReq)
	if err != nil {
		t.Fatalf("chunked upload req failed: %v", err)
	}
	chunkedResp.Body.Close()
	if chunkedResp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("chunked oversized upload: got %d, want 413", chunkedResp.StatusCode)
	}

	// 3b. Spoofed Content-Length (lying small Content-Length with huge body in httptest recorder) -> still capped!
	spoofReq := httptest.NewRequest(http.MethodPost, "/storage/v1/object/pub/spoof_big.bin", bytes.NewReader(oversized))
	spoofReq.ContentLength = 10 // spoofed tiny Content-Length
	spoofReq.Header.Set("apikey", "svc_key")
	spoofW := httptest.NewRecorder()
	srv.ServeHTTP(spoofW, spoofReq)
	if spoofW.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("spoofed Content-Length oversized upload: got %d, want 413", spoofW.Code)
	}

	// 3c. Path traversal / NUL / backslash / CR / LF object keys -> 400.
	for _, badKey := range []string{"foo\r\nbar.txt", "a\\b", "foo\x00bar", "../escape.txt"} {
		if _, err := store.Upload(ctx, "pub", badKey, "text/plain", strings.NewReader("x")); !errors.Is(err, types.ErrValidation) {
			t.Fatalf("store.Upload(%q) expected ErrValidation, got %v", badKey, err)
		}
	}
}

func TestRedTeam_RealtimeSlowReaderAndAbuse(t *testing.T) {
	srv, eng, _, hub := newRedTeamStack(
		t,
		ServerConfig{},
		realtime.HubConfig{
			MaxConnections: 10,
			MaxConnsPerIP:  3,
		},
		auth.Config{ServiceKey: "svc_key", AnonKey: "anon_key"},
	)
	hub.PingInterval = 50 * time.Millisecond
	hub.WriteTimeout = 150 * time.Millisecond

	ctx := context.Background()
	_, err := eng.CreateTable(ctx, types.TableSchema{
		Name:   "pub_events",
		Strict: true,
		ACL:    types.TableACL{PublicRead: true, PublicWrite: false},
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColInt, PrimaryKey: true},
			{Name: "payload", Type: types.ColString},
		},
	})
	if err != nil {
		t.Fatalf("CreateTable pub_events: %v", err)
	}
	_, err = eng.CreateTable(ctx, types.TableSchema{
		Name:   "priv_events",
		Strict: true,
		ACL:    types.TableACL{PublicRead: false, PublicWrite: false},
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColInt, PrimaryKey: true},
			{Name: "secret", Type: types.ColString},
		},
	})
	if err != nil {
		t.Fatalf("CreateTable priv_events: %v", err)
	}

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/realtime/v1/ws"

	t.Run("WS subscribe to nonexistent or private table as anon rejected with forbidden", func(t *testing.T) {
		hdr := http.Header{}
		hdr.Set("apikey", "anon_key")
		conn, _, err := websocket.DefaultDialer.Dial(wsURL+"?table=pub_events", hdr)
		if err != nil {
			t.Fatalf("WS dial: %v", err)
		}
		defer conn.Close()

		for _, target := range []string{"does_not_exist", "priv_events", "*"} {
			if err := conn.WriteJSON(map[string]string{"action": "subscribe", "table": target}); err != nil {
				t.Fatalf("WriteJSON: %v", err)
			}
			_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
			var resp map[string]any
			if err := conn.ReadJSON(&resp); err != nil {
				t.Fatalf("ReadJSON(%s): %v", target, err)
			}
			if resp["type"] != "error" || resp["error"] != "forbidden" {
				t.Fatalf("expected forbidden for %q, got %#v", target, resp)
			}
		}
	})

	t.Run("huge WS frame (> 64 KiB read limit) disconnects cleanly and frees slot", func(t *testing.T) {
		deadline := time.Now().Add(2 * time.Second)
		for hub.ActiveConnections() > 0 && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}

		hdr := http.Header{}
		hdr.Set("apikey", "svc_key")
		conn, _, err := websocket.DefaultDialer.Dial(wsURL+"?table=pub_events", hdr)
		if err != nil {
			t.Fatalf("WS dial: %v", err)
		}
		defer conn.Close()

		hugeFrame := bytes.Repeat([]byte("X"), 128*1024)
		_ = conn.WriteMessage(websocket.TextMessage, hugeFrame)

		// Server must drop connection and release active connection count.
		deadline = time.Now().Add(2 * time.Second)
		for hub.ActiveConnections() > 0 && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		if got := hub.ActiveConnections(); got != 0 {
			t.Fatalf("expected slot freed after oversized WS frame, active=%d", got)
		}
	})

	t.Run("stalled SSE reader disconnects on write deadline without blocking publisher or leaking goroutines", func(t *testing.T) {
		beforeG := runtime.NumGoroutine()

		// Open raw TCP connection, send SSE request, and NEVER read from socket!
		rawConn, err := net.DialTimeout("tcp", ts.Listener.Addr().String(), 2*time.Second)
		if err != nil {
			t.Fatalf("raw dial: %v", err)
		}
		defer rawConn.Close()
		if tc, ok := rawConn.(*net.TCPConn); ok {
			_ = tc.SetReadBuffer(1024)
		}
		reqStr := "GET /realtime/v1/sse?table=pub_events HTTP/1.1\r\nHost: localhost\r\napikey: svc_key\r\n\r\n"
		if _, err := rawConn.Write([]byte(reqStr)); err != nil {
			t.Fatalf("write raw SSE req: %v", err)
		}

		// Wait until hub registers the SSE client.
		deadline := time.Now().Add(2 * time.Second)
		for hub.ActiveConnections() == 0 && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}

		// Flood large events so kernel TCP send buffer fills and triggers ServeSSE write deadline!
		// Publisher must NOT block even while client is completely stalled.
		bigPayload := strings.Repeat("Z", 128*1024)
		pubStart := time.Now()
		for i := 1; i <= 256; i++ {
			if hub.ActiveConnections() == 0 {
				break
			}
			_, _ = eng.Insert(ctx, "pub_events", []map[string]any{
				{"id": 1000 + i, "payload": bigPayload},
			}, types.WriteOpts{})
			time.Sleep(2 * time.Millisecond)
		}
		if elapsed := time.Since(pubStart); elapsed > 2*time.Second {
			t.Fatalf("publisher blocked on slow SSE reader: elapsed=%v", elapsed)
		}

		// Stalled SSE handler MUST hit WriteTimeout and exit cleanly, releasing its slot!
		deadline = time.Now().Add(3 * time.Second)
		for hub.ActiveConnections() > 0 && time.Now().Before(deadline) {
			time.Sleep(20 * time.Millisecond)
		}
		if got := hub.ActiveConnections(); got != 0 {
			t.Fatalf("stalled SSE client was NOT disconnected after WriteTimeout: active=%d", got)
		}
		_ = rawConn.Close()
		time.Sleep(50 * time.Millisecond)
		afterG := runtime.NumGoroutine()
		if afterG > beforeG+15 {
			t.Fatalf("possible goroutine leak after stalled SSE: before=%d after=%d", beforeG, afterG)
		}
	})

	t.Run("stalled WS reader disconnects on write deadline without blocking publisher", func(t *testing.T) {
		hdr := http.Header{}
		hdr.Set("apikey", "svc_key")
		conn, _, err := websocket.DefaultDialer.Dial(wsURL+"?table=pub_events", hdr)
		if err != nil {
			t.Fatalf("WS dial: %v", err)
		}
		defer conn.Close()
		if tc, ok := conn.UnderlyingConn().(*net.TCPConn); ok {
			_ = tc.SetReadBuffer(1024)
		}

		// Never read from WS conn; flood large events to fill TCP buffer and trigger WriteTimeout!
		bigPayload := strings.Repeat("W", 32*1024)
		pubStart := time.Now()
		for i := 1; i <= 256; i++ {
			if hub.ActiveConnections() == 0 {
				break
			}
			_, _ = eng.Insert(ctx, "pub_events", []map[string]any{
				{"id": 2000 + i, "payload": bigPayload},
			}, types.WriteOpts{})
		}
		if elapsed := time.Since(pubStart); elapsed > 2*time.Second {
			t.Fatalf("publisher blocked on slow WS reader: elapsed=%v", elapsed)
		}

		deadline := time.Now().Add(3 * time.Second)
		for hub.ActiveConnections() > 0 && time.Now().Before(deadline) {
			time.Sleep(20 * time.Millisecond)
		}
		if got := hub.ActiveConnections(); got != 0 {
			t.Fatalf("stalled WS client was NOT disconnected after WriteTimeout: active=%d", got)
		}
	})
}
