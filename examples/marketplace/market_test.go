package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"mime/multipart"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/textproto"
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

func TestMarketplaceFullFlowOverTGDB(t *testing.T) {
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
	defer db.Close(ctx)

	storeSvc := storage.NewService(db, tr)
	rtHub := realtime.NewHub(db)
	authn := auth.New(auth.Config{ServiceKey: "test_svc", AnonKey: "test_anon", AllowAnonymousStudio: true})
	tgdbSrv := httptest.NewServer(api.NewServer(db, tr, storeSvc, rtHub, authn, studio.Handler()).Handler())
	defer tgdbSrv.Close()

	client := NewTGDBClient(tgdbSrv.URL, "test_svc")
	if err := BootstrapMarketplace(ctx, client, slog.Default()); err != nil {
		t.Fatalf("BootstrapMarketplace: %v", err)
	}

	marketSrv := httptest.NewServer(NewMarketServer(client, NewSessionManager("secret")))
	defer marketSrv.Close()

	newClient := func() *http.Client {
		jar, _ := cookiejar.New(nil)
		return &http.Client{Jar: jar}
	}
	buyerHTTP := newClient()
	adminHTTP := newClient()

	postJSON := func(hc *http.Client, path string, body any) (*http.Response, map[string]any) {
		b, _ := json.Marshal(body)
		resp, err := hc.Post(marketSrv.URL+path, "application/json", bytes.NewReader(b))
		if err != nil {
			t.Fatalf("POST %s: %v", path, err)
		}
		var out map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&out)
		resp.Body.Close()
		return resp, out
	}

	// 1. Register buyer (no verification needed, starts with $0.00).
	resp, reg := postJSON(buyerHTTP, "/api/auth/register", map[string]any{
		"name":     "Alice Buyer",
		"email":    "alice@buyer.dev",
		"password": "password123",
	})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("register status=%d body=%v", resp.StatusCode, reg)
	}

	// 2. Trying to buy before depositing MUST fail with 402 Payment Required!
	resp, failOrd := postJSON(buyerHTTP, "/api/orders", map[string]any{"product_id": 1, "quantity": 1})
	if resp.StatusCode != http.StatusPaymentRequired {
		t.Fatalf("expected 402 before deposit, got %d body=%v", resp.StatusCode, failOrd)
	}

	// 3a. SVG avatar upload MUST be rejected (stored XSS defense).
	{
		var svgBuf bytes.Buffer
		mw := multipart.NewWriter(&svgBuf)
		hdr := make(textproto.MIMEHeader)
		hdr.Set("Content-Disposition", `form-data; name="avatar"; filename="evil.svg"`)
		hdr.Set("Content-Type", "image/svg+xml")
		fw, _ := mw.CreatePart(hdr)
		_, _ = fw.Write([]byte(`<svg xmlns="http://www.w3.org/2000/svg" onload="alert(1)"></svg>`))
		mw.Close()
		svgResp, err := buyerHTTP.Post(marketSrv.URL+"/api/profile/avatar", mw.FormDataContentType(), &svgBuf)
		if err != nil {
			t.Fatalf("svg avatar req failed: %v", err)
		}
		svgResp.Body.Close()
		if svgResp.StatusCode != http.StatusBadRequest {
			t.Fatalf("expected 400 rejecting SVG avatar, got %d", svgResp.StatusCode)
		}
	}

	// 3b. Upload valid raster PNG avatar -> stored in TGDB #_storage & served at /media/avatars/... with security headers.
	// Minimal valid 1x1 transparent PNG.
	pngBytes := []byte{
		0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a,
		0x00, 0x00, 0x00, 0x0d, 0x49, 0x48, 0x44, 0x52,
		0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01,
		0x08, 0x06, 0x00, 0x00, 0x00, 0x1f, 0x15, 0xc4,
		0x89, 0x00, 0x00, 0x00, 0x0a, 0x49, 0x44, 0x41,
		0x54, 0x78, 0x9c, 0x63, 0x00, 0x01, 0x00, 0x00,
		0x05, 0x00, 0x01, 0x0d, 0x0a, 0x2d, 0xb4, 0x00,
		0x00, 0x00, 0x00, 0x49, 0x45, 0x4e, 0x44, 0xae,
		0x42, 0x60, 0x82,
	}
	var avBuf bytes.Buffer
	mw := multipart.NewWriter(&avBuf)
	hdr := make(textproto.MIMEHeader)
	hdr.Set("Content-Disposition", `form-data; name="avatar"; filename="me.png"`)
	hdr.Set("Content-Type", "image/png")
	fw, _ := mw.CreatePart(hdr)
	_, _ = fw.Write(pngBytes)
	mw.Close()
	avResp, err := buyerHTTP.Post(marketSrv.URL+"/api/profile/avatar", mw.FormDataContentType(), &avBuf)
	if err != nil || avResp.StatusCode != http.StatusOK {
		t.Fatalf("avatar upload failed: err=%v resp=%v", err, avResp)
	}
	var avOut map[string]any
	_ = json.NewDecoder(avResp.Body).Decode(&avOut)
	avResp.Body.Close()
	avURL := toString(avOut["avatar_url"])
	if !strings.HasPrefix(avURL, "/media/avatars/") || !strings.HasSuffix(avURL, ".png") {
		t.Fatalf("unexpected avatar_url: %q", avURL)
	}
	imgResp, err := http.Get(marketSrv.URL + avURL)
	if err != nil || imgResp.StatusCode != http.StatusOK {
		t.Fatalf("fetch uploaded avatar failed: err=%v status=%v", err, imgResp)
	}
	if imgResp.Header.Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("missing nosniff header on /media/: %q", imgResp.Header.Get("X-Content-Type-Options"))
	}
	if imgResp.Header.Get("Content-Security-Policy") != "default-src 'none'; sandbox" {
		t.Fatalf("missing CSP sandbox header on /media/: %q", imgResp.Header.Get("Content-Security-Policy"))
	}
	imgBytes, _ := io.ReadAll(imgResp.Body)
	imgResp.Body.Close()
	if !bytes.Equal(imgBytes, pngBytes) {
		t.Fatalf("unexpected avatar bytes length: got %d want %d", len(imgBytes), len(pngBytes))
	}

	// 4. Deposit $200.00 into buyer wallet.
	resp, dep := postJSON(buyerHTTP, "/api/wallet/deposit", map[string]any{"amount_cents": 20000, "note": "Initial deposit"})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("deposit status=%d body=%v", resp.StatusCode, dep)
	}

	// 5. Admin logs in and lists a new product ($35.00, stock 3).
	resp, _ = postJSON(adminHTTP, "/api/auth/login", map[string]any{
		"email":    defaultAdminEmail,
		"password": defaultAdminPassword,
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("admin login status=%d", resp.StatusCode)
	}
	resp, newProd := postJSON(adminHTTP, "/api/admin/products", map[string]any{
		"title":       "Mechanical Switch Pack",
		"description": "90x tactile switches",
		"category":    "Hardware",
		"price_cents": 3500,
		"stock":       3,
	})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("admin create product status=%d body=%v", resp.StatusCode, newProd)
	}
	newProdID := toInt64(newProd["id"])

	// 6. Buyer buys 2x of the new product ($70.00 total) -> balance $130.00, stock 1!
	resp, ord := postJSON(buyerHTTP, "/api/orders", map[string]any{
		"product_id": newProdID,
		"quantity":   2,
	})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("checkout status=%d body=%v", resp.StatusCode, ord)
	}
	userAfter := ord["user"].(map[string]any)
	prodAfter := ord["product"].(map[string]any)
	if toInt64(userAfter["balance_cents"]) != 13000 {
		t.Fatalf("expected balance 13000, got %v", userAfter["balance_cents"])
	}
	if toInt64(prodAfter["stock"]) != 1 {
		t.Fatalf("expected stock 1, got %v", prodAfter["stock"])
	}
}
