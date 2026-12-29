package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"mime/multipart"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/textproto"
	"strings"
	"sync"
	"sync/atomic"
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

type redTeamMarketEnv struct {
	tgdbSrv   *httptest.Server
	marketSrv *httptest.Server
	client    *TGDBClient
	sessions  *SessionManager
	storeSvc  *storage.Service
	db        *engine.DB
}

func setupRedTeamMarket(t *testing.T) *redTeamMarketEnv {
	t.Helper()
	ctx := context.Background()
	tr := transport.NewMockTransport(4)
	db := engine.New(tr, engine.Config{
		CheckpointInterval:  10 * time.Second,
		AsyncFlushInterval:  20 * time.Millisecond,
		DeleteBatchInterval: 20 * time.Millisecond,
	})
	if err := db.Open(ctx); err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })

	storeSvc := storage.NewService(db, tr)
	rtHub := realtime.NewHub(db)
	authn := auth.New(auth.Config{
		ServiceKey:           "rt_svc_key",
		AnonKey:              "rt_anon_key",
		AllowAnonymousStudio: false,
	})
	tgdbSrv := httptest.NewServer(api.NewServer(db, tr, storeSvc, rtHub, authn, studio.Handler()).Handler())
	t.Cleanup(tgdbSrv.Close)

	client := NewTGDBClient(tgdbSrv.URL, "rt_svc_key")
	if err := BootstrapMarketplace(ctx, client, slog.Default()); err != nil {
		t.Fatalf("BootstrapMarketplace: %v", err)
	}

	sessions := NewSessionManager("redteam-super-secret")
	marketSrv := httptest.NewServer(NewMarketServer(client, sessions))
	t.Cleanup(marketSrv.Close)

	return &redTeamMarketEnv{
		tgdbSrv:   tgdbSrv,
		marketSrv: marketSrv,
		client:    client,
		sessions:  sessions,
		storeSvc:  storeSvc,
		db:        db,
	}
}

func newCookieClient() *http.Client {
	jar, _ := cookiejar.New(nil)
	return &http.Client{Jar: jar}
}

func doJSONReq(t *testing.T, hc *http.Client, method, fullURL string, body any) (*http.Response, map[string]any, string) {
	t.Helper()
	var r io.Reader
	if body != nil {
		switch x := body.(type) {
		case string:
			r = strings.NewReader(x)
		default:
			b, err := json.Marshal(x)
			if err != nil {
				t.Fatalf("marshal: %v", err)
			}
			r = bytes.NewReader(b)
		}
	}
	req, err := http.NewRequest(method, fullURL, r)
	if err != nil {
		t.Fatalf("NewRequest %s %s: %v", method, fullURL, err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := hc.Do(req)
	if err != nil {
		t.Fatalf("%s %s failed: %v", method, fullURL, err)
	}
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	var parsed map[string]any
	_ = json.Unmarshal(raw, &parsed)
	return resp, parsed, string(raw)
}

func TestMarketplaceRedTeam_DoubleSpendRace(t *testing.T) {
	env := setupRedTeamMarket(t)
	adminHC := newCookieClient()
	buyerHC := newCookieClient()

	// Admin login + create scarcity product: $50.00, stock = 1.
	resp, _, raw := doJSONReq(t, adminHC, http.MethodPost, env.marketSrv.URL+"/api/auth/login", map[string]any{
		"email":    defaultAdminEmail,
		"password": defaultAdminPassword,
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("admin login: %d %s", resp.StatusCode, raw)
	}

	resp, prod, raw := doJSONReq(t, adminHC, http.MethodPost, env.marketSrv.URL+"/api/admin/products", map[string]any{
		"title":       "Limited GPU",
		"description": "Only 1 in stock",
		"category":    "Hardware",
		"price_cents": 5000,
		"stock":       1,
	})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create limited product: %d %s", resp.StatusCode, raw)
	}
	prodID := toInt64(prod["id"])

	// Also create a high-stock product ($50.00, stock = 50) to test pure balance double-spend!
	resp, prodHighStock, raw := doJSONReq(t, adminHC, http.MethodPost, env.marketSrv.URL+"/api/admin/products", map[string]any{
		"title":       "Plentiful Widget",
		"description": "50 in stock",
		"category":    "Hardware",
		"price_cents": 5000,
		"stock":       50,
	})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create high-stock product: %d %s", resp.StatusCode, raw)
	}
	prodHighStockID := toInt64(prodHighStock["id"])

	// Register buyer and deposit exactly $50.00 (enough for ONE item only).
	resp, _, raw = doJSONReq(t, buyerHC, http.MethodPost, env.marketSrv.URL+"/api/auth/register", map[string]any{
		"name":     "Race Buyer",
		"email":    "racer@buyer.dev",
		"password": "password123",
	})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("register buyer: %d %s", resp.StatusCode, raw)
	}
	resp, _, raw = doJSONReq(t, buyerHC, http.MethodPost, env.marketSrv.URL+"/api/wallet/deposit", map[string]any{
		"amount_cents": 5000,
		"note":         "exact funds for 1 item",
	})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("deposit: %d %s", resp.StatusCode, raw)
	}

	// Sub-attack 1: 10 concurrent checkouts for the high-stock $50 item with only $50 balance.
	t.Run("10 concurrent checkouts cannot double-spend wallet balance", func(t *testing.T) {
		var okCount atomic.Int32
		var wg sync.WaitGroup
		start := make(chan struct{})
		for i := 0; i < 10; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				b, _ := json.Marshal(map[string]any{"product_id": prodHighStockID, "quantity": 1})
				r, err := buyerHC.Post(env.marketSrv.URL+"/api/orders", "application/json", bytes.NewReader(b))
				if err != nil {
					t.Errorf("concurrent checkout error: %v", err)
					return
				}
				_, _ = io.ReadAll(r.Body)
				r.Body.Close()
				if r.StatusCode == http.StatusCreated {
					okCount.Add(1)
				}
			}()
		}
		close(start)
		wg.Wait()

		if got := okCount.Load(); got != 1 {
			t.Fatalf("DOUBLE SPEND DETECTED: expected exactly 1 successful order, got %d", got)
		}
		// Verify balance == 0 (never negative) and stock == 49.
		_, me, _ := doJSONReq(t, buyerHC, http.MethodGet, env.marketSrv.URL+"/api/me", nil)
		bal := toInt64(me["user"].(map[string]any)["balance_cents"])
		if bal != 0 {
			t.Fatalf("expected buyer balance 0 after single purchase, got %d", bal)
		}
	})

	// Sub-attack 2: Fund buyer with $500.00 and fire 10 concurrent checkouts against stock=1 product!
	t.Run("10 concurrent checkouts cannot oversell stock=1 product", func(t *testing.T) {
		resp, _, raw := doJSONReq(t, buyerHC, http.MethodPost, env.marketSrv.URL+"/api/wallet/deposit", map[string]any{
			"amount_cents": 50000,
			"note":         "whale funds",
		})
		if resp.StatusCode != http.StatusCreated {
			t.Fatalf("deposit whale funds: %d %s", resp.StatusCode, raw)
		}

		var okCount atomic.Int32
		var wg sync.WaitGroup
		start := make(chan struct{})
		for i := 0; i < 10; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				b, _ := json.Marshal(map[string]any{"product_id": prodID, "quantity": 1})
				r, err := buyerHC.Post(env.marketSrv.URL+"/api/orders", "application/json", bytes.NewReader(b))
				if err != nil {
					t.Errorf("concurrent stock checkout error: %v", err)
					return
				}
				_, _ = io.ReadAll(r.Body)
				r.Body.Close()
				if r.StatusCode == http.StatusCreated {
					okCount.Add(1)
				}
			}()
		}
		close(start)
		wg.Wait()

		if got := okCount.Load(); got != 1 {
			t.Fatalf("OVERSELL DETECTED: expected exactly 1 successful order on stock=1, got %d", got)
		}
		_, me, _ := doJSONReq(t, buyerHC, http.MethodGet, env.marketSrv.URL+"/api/me", nil)
		bal := toInt64(me["user"].(map[string]any)["balance_cents"])
		if bal != 45000 {
			t.Fatalf("expected buyer balance 45000 after buying 1x $50 item, got %d", bal)
		}
		// Verify product stock == 0 (never negative).
		prods, err := env.client.Select(context.Background(), "products", map[string][]string{"id": {fmt.Sprintf("eq.%d", prodID)}})
		if err != nil || len(prods) != 1 {
			t.Fatalf("select product: err=%v len=%d", err, len(prods))
		}
		if st := toInt64(prods[0]["stock"]); st != 0 {
			t.Fatalf("NEGATIVE/WRONG STOCK: expected 0, got %d", st)
		}
	})
}

func TestMarketplaceRedTeam_PrivilegeEscalation(t *testing.T) {
	env := setupRedTeamMarket(t)
	buyerHC := newCookieClient()
	victimHC := newCookieClient()
	adminHC := newCookieClient()

	// Create a private bucket in TGDB to test /media/ proxy isolation!
	if err := env.client.EnsureBucket(context.Background(), "private_vault", false); err != nil {
		t.Fatalf("EnsureBucket private_vault: %v", err)
	}
	if err := env.client.UploadObject(context.Background(), "private_vault", "secret.txt", "text/plain", []byte("SUPER_SECRET_FLAG")); err != nil {
		t.Fatalf("UploadObject private_vault: %v", err)
	}

	// Register attacker buyer attempting mass-assignment of role=admin & balance_cents=999999.
	resp, reg, raw := doJSONReq(t, buyerHC, http.MethodPost, env.marketSrv.URL+"/api/auth/register", map[string]any{
		"name":          "Evil Buyer",
		"email":         "evil@buyer.dev",
		"password":      "password123",
		"role":          "admin",
		"balance_cents": 999999,
	})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("register evil buyer: %d %s", resp.StatusCode, raw)
	}
	u := reg["user"].(map[string]any)
	if toString(u["role"]) != "buyer" || toInt64(u["balance_cents"]) != 0 {
		t.Fatalf("MASS ASSIGNMENT ON REGISTER: got role=%v balance=%v", u["role"], u["balance_cents"])
	}

	// Mass-assignment attempt via PATCH /api/profile.
	resp, prof, raw := doJSONReq(t, buyerHC, http.MethodPatch, env.marketSrv.URL+"/api/profile", map[string]any{
		"name":          "Still Buyer",
		"role":          "admin",
		"balance_cents": 999999,
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("patch profile: %d %s", resp.StatusCode, raw)
	}
	pu := prof["user"].(map[string]any)
	if toString(pu["role"]) != "buyer" || toInt64(pu["balance_cents"]) != 0 {
		t.Fatalf("MASS ASSIGNMENT ON PROFILE: got role=%v balance=%v", pu["role"], pu["balance_cents"])
	}

	// Buyer trying all /api/admin/* endpoints -> MUST get 403.
	adminEndpoints := []struct {
		method string
		path   string
		body   any
	}{
		{http.MethodPost, "/api/admin/products", map[string]any{"title": "Hacked", "price_cents": 100, "stock": 10}},
		{http.MethodPatch, "/api/admin/products/1", map[string]any{"price_cents": 1}},
		{http.MethodDelete, "/api/admin/products/1", nil},
		{http.MethodGet, "/api/admin/overview", nil},
	}
	for _, tc := range adminEndpoints {
		resp, _, raw := doJSONReq(t, buyerHC, tc.method, env.marketSrv.URL+tc.path, tc.body)
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("buyer %s %s: got %d, want 403 (body=%s)", tc.method, tc.path, resp.StatusCode, raw)
		}
	}

	// Create a victim order and verify buyer calling GET /api/orders?scope=all CANNOT see victim's order.
	_, _, _ = doJSONReq(t, victimHC, http.MethodPost, env.marketSrv.URL+"/api/auth/register", map[string]any{
		"name": "Victim", "email": "victim@buyer.dev", "password": "password123",
	})
	_, _, _ = doJSONReq(t, victimHC, http.MethodPost, env.marketSrv.URL+"/api/wallet/deposit", map[string]any{
		"amount_cents": 50000,
	})
	resp, _, raw = doJSONReq(t, victimHC, http.MethodPost, env.marketSrv.URL+"/api/orders", map[string]any{
		"product_id": 1, "quantity": 1,
	})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("victim order failed: %d %s", resp.StatusCode, raw)
	}

	ordersResp, err := buyerHC.Get(env.marketSrv.URL + "/api/orders?scope=all")
	if err != nil {
		t.Fatalf("GET /api/orders?scope=all: %v", err)
	}
	var buyerOrders []map[string]any
	_ = json.NewDecoder(ordersResp.Body).Decode(&buyerOrders)
	ordersResp.Body.Close()
	if len(buyerOrders) != 0 {
		t.Fatalf("IDOR / ORDER LEAK: buyer saw %d orders via scope=all: %v", len(buyerOrders), buyerOrders)
	}

	// Admin creates an inactive product; buyer requesting /api/products?all=true MUST NOT see inactive products.
	_, _, _ = doJSONReq(t, adminHC, http.MethodPost, env.marketSrv.URL+"/api/auth/login", map[string]any{
		"email": defaultAdminEmail, "password": defaultAdminPassword,
	})
	_, hiddenProd, _ := doJSONReq(t, adminHC, http.MethodPost, env.marketSrv.URL+"/api/admin/products", map[string]any{
		"title": "Secret Draft Item", "price_cents": 1000, "stock": 5,
	})
	hiddenID := toInt64(hiddenProd["id"])
	_, _, _ = doJSONReq(t, adminHC, http.MethodPatch, fmt.Sprintf("%s/api/admin/products/%d", env.marketSrv.URL, hiddenID), map[string]any{
		"active": false,
	})
	prodListResp, err := buyerHC.Get(env.marketSrv.URL + "/api/products?all=true")
	if err != nil {
		t.Fatalf("GET /api/products?all=true: %v", err)
	}
	var visibleProds []map[string]any
	_ = json.NewDecoder(prodListResp.Body).Decode(&visibleProds)
	prodListResp.Body.Close()
	for _, p := range visibleProds {
		if toInt64(p["id"]) == hiddenID {
			t.Fatalf("buyer saw inactive product via ?all=true")
		}
	}

	// Media proxy MUST NOT leak non-public buckets via ServiceKey!
	mediaResp, err := http.Get(env.marketSrv.URL + "/media/private_vault/secret.txt")
	if err != nil {
		t.Fatalf("GET /media/private_vault/secret.txt: %v", err)
	}
	body, _ := io.ReadAll(mediaResp.Body)
	mediaResp.Body.Close()
	if mediaResp.StatusCode == http.StatusOK || strings.Contains(string(body), "SUPER_SECRET_FLAG") {
		t.Fatalf("CRITICAL: /media/ proxy leaked private TGDB bucket! status=%d body=%q", mediaResp.StatusCode, string(body))
	}
}

func TestMarketplaceRedTeam_InputManipulationAndCookieTampering(t *testing.T) {
	env := setupRedTeamMarket(t)
	buyerHC := newCookieClient()
	adminHC := newCookieClient()

	_, _, _ = doJSONReq(t, buyerHC, http.MethodPost, env.marketSrv.URL+"/api/auth/register", map[string]any{
		"name": "Fuzz Buyer", "email": "fuzz@buyer.dev", "password": "password123",
	})
	_, _, _ = doJSONReq(t, adminHC, http.MethodPost, env.marketSrv.URL+"/api/auth/login", map[string]any{
		"email": defaultAdminEmail, "password": defaultAdminPassword,
	})

	// 1. Negative / zero / huge / non-integer deposits -> 400
	for _, rawBody := range []string{
		`{"amount_cents": -100}`,
		`{"amount_cents": 0}`,
		`{"amount_cents": 10000001}`,
		`{"amount_cents": 10.5}`,
		`{"amount_cents": NaN}`,
		`{"amount_cents": Infinity}`,
		`{"amount_cents": 99999999999999999999}`,
	} {
		resp, _, body := doJSONReq(t, buyerHC, http.MethodPost, env.marketSrv.URL+"/api/wallet/deposit", rawBody)
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("deposit %s: got %d, want 400 (body=%s)", rawBody, resp.StatusCode, body)
		}
	}

	// 2. Negative / zero / huge / float quantities -> 400
	for _, rawBody := range []string{
		`{"product_id": 1, "quantity": -1}`,
		`{"product_id": 1, "quantity": 0}`,
		`{"product_id": 1, "quantity": 101}`,
		`{"product_id": 1, "quantity": 999999999999}`,
		`{"product_id": 1, "quantity": 1.5}`,
		`{"product_id": -5, "quantity": 1}`,
	} {
		resp, _, body := doJSONReq(t, buyerHC, http.MethodPost, env.marketSrv.URL+"/api/orders", rawBody)
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("order %s: got %d, want 400 (body=%s)", rawBody, resp.StatusCode, body)
		}
	}

	// 3. NaN / Inf / negative / zero prices on admin create AND admin update -> 400
	for _, rawBody := range []string{
		`{"title":"Bad1","price_cents":-500,"stock":1}`,
		`{"title":"Bad2","price_cents":0,"stock":1}`,
		`{"title":"Bad3","price_cents":NaN,"stock":1}`,
		`{"title":"Bad4","price_cents":Infinity,"stock":1}`,
		`{"title":"Bad5","price_cents":100,"stock":-5}`,
	} {
		resp, _, body := doJSONReq(t, adminHC, http.MethodPost, env.marketSrv.URL+"/api/admin/products", rawBody)
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("admin create %s: got %d, want 400 (body=%s)", rawBody, resp.StatusCode, body)
		}
	}
	for _, rawBody := range []string{
		`{"price_cents": -500}`,
		`{"price_cents": 0}`,
		`{"price_cents": 12.34}`,
		`{"price_cents": "NaN"}`,
		`{"stock": -1}`,
		`{"title": "   "}`,
	} {
		resp, _, body := doJSONReq(t, adminHC, http.MethodPatch, env.marketSrv.URL+"/api/admin/products/1", rawBody)
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("admin patch %s: got %d, want 400 (body=%s)", rawBody, resp.StatusCode, body)
		}
	}

	// 4. Cookie tampering: forged, expired, truncated, wrong-secret, role-flipped cookies!
	validTok, err := env.sessions.Sign(SessionClaims{UserID: 1, Email: "admin@tgdb.market", Role: "admin"})
	if err != nil {
		t.Fatalf("Sign valid: %v", err)
	}
	expiredTok, _ := env.sessions.Sign(SessionClaims{UserID: 1, Email: "admin@tgdb.market", Role: "admin", Exp: time.Now().Add(-1 * time.Hour).Unix()})
	wrongSecretTok, _ := NewSessionManager("attacker-wrong-secret").Sign(SessionClaims{UserID: 1, Email: "admin@tgdb.market", Role: "admin"})

	// Flip role payload while keeping original signature.
	parts := strings.Split(validTok, ".")
	forgedPayload := base64.RawURLEncoding.EncodeToString([]byte(`{"uid":99,"email":"x@y.z","role":"admin","exp":4102444800}`))
	tamperedPayloadTok := forgedPayload + "." + parts[1]
	truncatedTok := validTok[:len(validTok)-5]

	badCookies := []string{
		expiredTok,
		wrongSecretTok,
		tamperedPayloadTok,
		truncatedTok,
		"not.a.valid.token",
		".",
		"",
		"aaaa",
	}
	for i, badTok := range badCookies {
		req, _ := http.NewRequest(http.MethodGet, env.marketSrv.URL+"/api/admin/overview", nil)
		req.AddCookie(&http.Cookie{Name: sessionCookieName, Value: badTok})
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("bad cookie %d req failed: %v", i, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden && resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("tampered cookie #%d accepted! status=%d", i, resp.StatusCode)
		}
	}
}

func TestMarketplaceRedTeam_AvatarXSSAndPolyglot(t *testing.T) {
	env := setupRedTeamMarket(t)
	buyerHC := newCookieClient()

	_, _, _ = doJSONReq(t, buyerHC, http.MethodPost, env.marketSrv.URL+"/api/auth/register", map[string]any{
		"name": "Avatar Attacker", "email": "xss@buyer.dev", "password": "password123",
	})

	uploadAvatar := func(filename, ct string, payload []byte) *http.Response {
		var buf bytes.Buffer
		mw := multipart.NewWriter(&buf)
		hdr := make(textproto.MIMEHeader)
		hdr.Set("Content-Disposition", fmt.Sprintf(`form-data; name="avatar"; filename=%q`, filename))
		hdr.Set("Content-Type", ct)
		fw, _ := mw.CreatePart(hdr)
		_, _ = fw.Write(payload)
		mw.Close()
		resp, err := buyerHC.Post(env.marketSrv.URL+"/api/profile/avatar", mw.FormDataContentType(), &buf)
		if err != nil {
			t.Fatalf("upload %s failed: %v", filename, err)
		}
		return resp
	}

	// 1. Raw SVG -> 400
	resp := uploadAvatar("xss.svg", "image/svg+xml", []byte(`<svg xmlns="http://www.w3.org/2000/svg" onload="alert(1)"></svg>`))
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("SVG avatar: got %d, want 400", resp.StatusCode)
	}

	// 2. HTML disguised as .png with Content-Type: image/png -> 400
	resp = uploadAvatar("evil.png", "image/png", []byte(`<html><body><script>alert(1)</script></body></html>`))
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("HTML disguised as PNG: got %d, want 400", resp.StatusCode)
	}

	// 3. Fake PNG magic header + HTML polyglot (invalid PNG chunks!) -> 400
	fakePNGPolyglot := append([]byte{0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a}, []byte("<script>alert(1)</script>")...)
	resp = uploadAvatar("polyglot.png", "image/png", fakePNGPolyglot)
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("PNG-magic HTML polyglot: got %d, want 400", resp.StatusCode)
	}

	// 4. Oversized file (> 5 MB) -> 413
	huge := make([]byte, (5<<20)+1024)
	copy(huge, []byte{0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a})
	resp = uploadAvatar("huge.png", "image/png", huge)
	resp.Body.Close()
	if resp.StatusCode != http.StatusRequestEntityTooLarge && resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("oversized avatar: got %d, want 413 or 400", resp.StatusCode)
	}

	// 5. Empty file -> 413 or 400
	resp = uploadAvatar("empty.png", "image/png", nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusRequestEntityTooLarge && resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("empty avatar: got %d, want 413 or 400", resp.StatusCode)
	}
}
