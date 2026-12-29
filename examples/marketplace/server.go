package main

import (
	"bytes"
	"embed"
	"encoding/json"
	"fmt"
	"image"
	_ "image/gif"
	_ "image/jpeg"
	_ "image/png"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

const maxMarketJSONBytes = 1 << 20 // 1 MiB cap on JSON request bodies

var allowedAvatarTypes = map[string]string{
	"image/png":  ".png",
	"image/jpeg": ".jpg",
	"image/webp": ".webp",
	"image/gif":  ".gif",
}

var publicMediaBuckets = map[string]bool{
	"avatars":  true,
	"products": true,
}

// validateRasterImage sniffs magic bytes and verifies the image header can be
// decoded as a genuine raster image, blocking SVG/HTML and fake-magic polyglots.
func validateRasterImage(data []byte) (string, string, bool) {
	ct := http.DetectContentType(data)
	ext, ok := allowedAvatarTypes[ct]
	if !ok {
		return "", "", false
	}
	switch ct {
	case "image/png", "image/jpeg", "image/gif":
		cfg, _, err := image.DecodeConfig(bytes.NewReader(data))
		if err != nil || cfg.Width <= 0 || cfg.Height <= 0 {
			return "", "", false
		}
	case "image/webp":
		// Verify RIFF....WEBP container and minimum chunk header length.
		if len(data) < 16 || string(data[0:4]) != "RIFF" || string(data[8:12]) != "WEBP" {
			return "", "", false
		}
	}
	return ct, ext, true
}

//go:embed web/*
var webFS embed.FS

type MarketServer struct {
	db       *TGDBClient
	sessions *SessionManager
	mux      *http.ServeMux

	// txMu serializes wallet deposits and purchases so concurrent checkouts
	// cannot double-spend a user's balance or oversell product stock.
	txMu sync.Mutex
}

func NewMarketServer(db *TGDBClient, sessions *SessionManager) *MarketServer {
	s := &MarketServer{
		db:       db,
		sessions: sessions,
		mux:      http.NewServeMux(),
	}
	s.registerRoutes()
	return s
}

func (s *MarketServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

func (s *MarketServer) registerRoutes() {
	// Auth
	s.mux.HandleFunc("POST /api/auth/register", s.handleRegister)
	s.mux.HandleFunc("POST /api/auth/login", s.handleLogin)
	s.mux.HandleFunc("POST /api/auth/logout", s.handleLogout)
	s.mux.HandleFunc("GET /api/me", s.handleMe)

	// Profile & Wallet
	s.mux.HandleFunc("PATCH /api/profile", s.handleUpdateProfile)
	s.mux.HandleFunc("POST /api/profile/avatar", s.handleUploadAvatar)
	s.mux.HandleFunc("POST /api/wallet/deposit", s.handleDeposit)
	s.mux.HandleFunc("GET /api/wallet/transactions", s.handleTransactions)

	// Storefront & Orders
	s.mux.HandleFunc("GET /api/products", s.handleListProducts)
	s.mux.HandleFunc("POST /api/orders", s.handleCreateOrder)
	s.mux.HandleFunc("GET /api/orders", s.handleListOrders)

	// Admin Seller
	s.mux.HandleFunc("POST /api/admin/products", s.handleAdminCreateProduct)
	s.mux.HandleFunc("PATCH /api/admin/products/{id}", s.handleAdminUpdateProduct)
	s.mux.HandleFunc("DELETE /api/admin/products/{id}", s.handleAdminDeleteProduct)
	s.mux.HandleFunc("GET /api/admin/overview", s.handleAdminOverview)

	// Media proxy from TGDB Storage (#_storage)
	s.mux.HandleFunc("GET /media/{bucket}/{path...}", s.handleMediaProxy)

	// Embedded Web UI
	sub, err := fs.Sub(webFS, "web")
	if err != nil {
		panic(err)
	}
	fileSrv := http.FileServer(http.FS(sub))
	s.mux.Handle("/", fileSrv)
}

// --- Helpers ---

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func decodeMarketJSON(r *http.Request, dst any) (int, error) {
	if r.Body == nil {
		return http.StatusBadRequest, fmt.Errorf("empty request body")
	}
	data, err := io.ReadAll(io.LimitReader(r.Body, maxMarketJSONBytes+1))
	if err != nil {
		return http.StatusBadRequest, fmt.Errorf("failed to read body")
	}
	if len(data) > maxMarketJSONBytes {
		return http.StatusRequestEntityTooLarge, fmt.Errorf("request body exceeds 1 MiB limit")
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := dec.Decode(dst); err != nil {
		return http.StatusBadRequest, fmt.Errorf("invalid JSON")
	}
	return http.StatusOK, nil
}

func sanitizeUser(row map[string]any) map[string]any {
	out := make(map[string]any, len(row))
	for k, v := range row {
		if k == "password_hash" {
			continue
		}
		out[k] = v
	}
	return out
}

func toInt64(v any) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case int:
		return int64(x)
	case float64:
		return int64(x)
	case json.Number:
		n, _ := x.Int64()
		return n
	case string:
		n, _ := strconv.ParseInt(x, 10, 64)
		return n
	default:
		return 0
	}
}

func toString(v any) string {
	if v == nil {
		return ""
	}
	if s, ok := v.(string); ok {
		return s
	}
	return fmt.Sprint(v)
}

func toBool(v any) bool {
	if b, ok := v.(bool); ok {
		return b
	}
	return false
}

func (s *MarketServer) currentUser(r *http.Request) (map[string]any, error) {
	claims, err := s.sessions.FromRequest(r)
	if err != nil {
		return nil, err
	}
	rows, err := s.db.Select(r.Context(), "users", url.Values{
		"id": {"eq." + strconv.FormatInt(claims.UserID, 10)},
	})
	if err != nil || len(rows) == 0 {
		return nil, fmt.Errorf("user not found")
	}
	return rows[0], nil
}

// --- Auth Handlers ---

func (s *MarketServer) handleRegister(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Email    string `json:"email"`
		Password string `json:"password"`
		Name     string `json:"name"`
	}
	if status, err := decodeMarketJSON(r, &body); err != nil {
		writeErr(w, status, err.Error())
		return
	}
	body.Email = strings.ToLower(strings.TrimSpace(body.Email))
	body.Name = strings.TrimSpace(body.Name)
	if !strings.Contains(body.Email, "@") || len(body.Email) < 5 {
		writeErr(w, http.StatusBadRequest, "please enter a valid email address")
		return
	}
	if len(body.Password) < 6 {
		writeErr(w, http.StatusBadRequest, "password must be at least 6 characters")
		return
	}
	if body.Name == "" {
		body.Name = strings.Split(body.Email, "@")[0]
	}

	pwHash, err := hashPassword(body.Password)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "failed to hash password")
		return
	}

	created, err := s.db.Insert(r.Context(), "users", map[string]any{
		"email":         body.Email,
		"password_hash": pwHash,
		"name":          body.Name,
		"bio":           "",
		"avatar_url":    "",
		"role":          "buyer",
		"balance_cents": 0,
	})
	if err != nil {
		if te, ok := err.(*TGDBError); ok && te.Status == http.StatusConflict {
			writeErr(w, http.StatusConflict, "an account with this email already exists")
			return
		}
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}

	_ = s.sessions.SetCookie(w, SessionClaims{
		UserID: toInt64(created["id"]),
		Email:  body.Email,
		Role:   "buyer",
	})
	writeJSON(w, http.StatusCreated, map[string]any{"user": sanitizeUser(created)})
}

func (s *MarketServer) handleLogin(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Email    string `json:"email"`
		Password string `json:"password"`
	}
	if status, err := decodeMarketJSON(r, &body); err != nil {
		writeErr(w, status, err.Error())
		return
	}
	email := strings.ToLower(strings.TrimSpace(body.Email))
	rows, err := s.db.Select(r.Context(), "users", url.Values{"email": {"eq." + email}})
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	if len(rows) == 0 || !verifyPassword(body.Password, toString(rows[0]["password_hash"])) {
		writeErr(w, http.StatusUnauthorized, "invalid email or password")
		return
	}
	user := rows[0]
	_ = s.sessions.SetCookie(w, SessionClaims{
		UserID: toInt64(user["id"]),
		Email:  toString(user["email"]),
		Role:   toString(user["role"]),
	})
	writeJSON(w, http.StatusOK, map[string]any{"user": sanitizeUser(user)})
}

func (s *MarketServer) handleLogout(w http.ResponseWriter, _ *http.Request) {
	s.sessions.ClearCookie(w)
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *MarketServer) handleMe(w http.ResponseWriter, r *http.Request) {
	user, err := s.currentUser(r)
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]any{"user": nil})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"user": sanitizeUser(user)})
}

// --- Profile & Wallet Handlers ---

func (s *MarketServer) handleUpdateProfile(w http.ResponseWriter, r *http.Request) {
	user, err := s.currentUser(r)
	if err != nil {
		writeErr(w, http.StatusUnauthorized, "please sign in")
		return
	}
	var body struct {
		Name *string `json:"name"`
		Bio  *string `json:"bio"`
	}
	if status, err := decodeMarketJSON(r, &body); err != nil {
		writeErr(w, status, err.Error())
		return
	}
	patch := map[string]any{}
	if body.Name != nil {
		name := strings.TrimSpace(*body.Name)
		if name == "" {
			writeErr(w, http.StatusBadRequest, "name cannot be empty")
			return
		}
		patch["name"] = name
	}
	if body.Bio != nil {
		patch["bio"] = strings.TrimSpace(*body.Bio)
	}
	if len(patch) == 0 {
		writeJSON(w, http.StatusOK, map[string]any{"user": sanitizeUser(user)})
		return
	}
	uid := strconv.FormatInt(toInt64(user["id"]), 10)
	updated, err := s.db.Update(r.Context(), "users", url.Values{"id": {"eq." + uid}}, patch)
	if err != nil || len(updated) == 0 {
		writeErr(w, http.StatusInternalServerError, "failed to update profile")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"user": sanitizeUser(updated[0])})
}

func (s *MarketServer) handleUploadAvatar(w http.ResponseWriter, r *http.Request) {
	user, err := s.currentUser(r)
	if err != nil {
		writeErr(w, http.StatusUnauthorized, "please sign in")
		return
	}
	if err := r.ParseMultipartForm(6 << 20); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid multipart upload")
		return
	}
	file, _, err := r.FormFile("avatar")
	if err != nil {
		writeErr(w, http.StatusBadRequest, "missing avatar file")
		return
	}
	defer file.Close()

	data, err := io.ReadAll(io.LimitReader(file, (5<<20)+1))
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "read upload failed")
		return
	}
	if len(data) == 0 || len(data) > 5<<20 {
		writeErr(w, http.StatusRequestEntityTooLarge, "avatar must be between 1 byte and 5 MB")
		return
	}
	// Strictly sniff content type from magic bytes and validate image header (no SVG/HTML/polyglots).
	ct, ext, ok := validateRasterImage(data)
	if !ok {
		writeErr(w, http.StatusBadRequest, "avatar must be a valid PNG, JPEG, WebP, or GIF image")
		return
	}
	uid := toInt64(user["id"])
	objPath := fmt.Sprintf("u%d_%d%s", uid, time.Now().UnixNano(), ext)
	if err := s.db.UploadObject(r.Context(), "avatars", objPath, ct, data); err != nil {
		writeErr(w, http.StatusInternalServerError, "telegram storage upload failed: "+err.Error())
		return
	}

	avatarURL := "/media/avatars/" + objPath
	updated, err := s.db.Update(r.Context(), "users", url.Values{"id": {"eq." + strconv.FormatInt(uid, 10)}}, map[string]any{
		"avatar_url": avatarURL,
	})
	if err != nil || len(updated) == 0 {
		writeErr(w, http.StatusInternalServerError, "failed to save avatar url")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"user": sanitizeUser(updated[0]), "avatar_url": avatarURL})
}

func (s *MarketServer) handleDeposit(w http.ResponseWriter, r *http.Request) {
	claims, err := s.sessions.FromRequest(r)
	if err != nil {
		writeErr(w, http.StatusUnauthorized, "please sign in")
		return
	}
	var body struct {
		AmountCents int64  `json:"amount_cents"`
		Note        string `json:"note"`
	}
	if status, err := decodeMarketJSON(r, &body); err != nil {
		writeErr(w, status, err.Error())
		return
	}
	if body.AmountCents <= 0 || body.AmountCents > 10_000_000 {
		writeErr(w, http.StatusBadRequest, "deposit must be between $0.01 and $100,000.00")
		return
	}
	if strings.TrimSpace(body.Note) == "" {
		body.Note = "Wallet top-up"
	}

	s.txMu.Lock()
	defer s.txMu.Unlock()

	uidStr := strconv.FormatInt(claims.UserID, 10)
	rows, err := s.db.Select(r.Context(), "users", url.Values{"id": {"eq." + uidStr}})
	if err != nil || len(rows) == 0 {
		writeErr(w, http.StatusNotFound, "user not found")
		return
	}
	curBalance := toInt64(rows[0]["balance_cents"])
	newBalance := curBalance + body.AmountCents

	txRes, err := s.db.Tx(r.Context(), []map[string]any{
		{
			"op":    "update",
			"table": "users",
			"filters": []map[string]any{
				{"column": "id", "op": "eq", "value": claims.UserID},
				{"column": "balance_cents", "op": "eq", "value": curBalance},
			},
			"inc":          map[string]int64{"balance_cents": body.AmountCents},
			"min_affected": 1,
			"max_affected": 1,
		},
		{
			"op":    "insert",
			"table": "transactions",
			"rows": []map[string]any{
				{
					"user_id":             claims.UserID,
					"type":                "deposit",
					"amount_cents":        body.AmountCents,
					"balance_after_cents": newBalance,
					"note":                strings.TrimSpace(body.Note),
				},
			},
		},
	})
	if err != nil {
		if te, ok := err.(*TGDBError); ok && te.Status == http.StatusConflict {
			writeErr(w, http.StatusConflict, "wallet balance changed concurrently; please retry")
			return
		}
		writeErr(w, http.StatusInternalServerError, "failed to credit balance: "+err.Error())
		return
	}
	if len(txRes.Results) < 2 || len(txRes.Results[0].Rows) == 0 || len(txRes.Results[1].Rows) == 0 {
		writeErr(w, http.StatusInternalServerError, "unexpected empty transaction result")
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{
		"user":        sanitizeUser(txRes.Results[0].Rows[0]),
		"transaction": txRes.Results[1].Rows[0],
	})
}

func (s *MarketServer) handleTransactions(w http.ResponseWriter, r *http.Request) {
	claims, err := s.sessions.FromRequest(r)
	if err != nil {
		writeErr(w, http.StatusUnauthorized, "please sign in")
		return
	}
	rows, err := s.db.Select(r.Context(), "transactions", url.Values{
		"user_id": {"eq." + strconv.FormatInt(claims.UserID, 10)},
		"order":   {"id.desc"},
		"limit":   {"50"},
	})
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	if rows == nil {
		rows = []map[string]any{}
	}
	writeJSON(w, http.StatusOK, rows)
}

// --- Storefront & Checkout Handlers ---

func (s *MarketServer) handleListProducts(w http.ResponseWriter, r *http.Request) {
	params := url.Values{"order": {"id.desc"}}
	includeAll := r.URL.Query().Get("all") == "true"
	if includeAll {
		if claims, err := s.sessions.FromRequest(r); err != nil || claims.Role != "admin" {
			includeAll = false
		}
	}
	if !includeAll {
		params.Set("active", "eq.true")
	}
	if cat := strings.TrimSpace(r.URL.Query().Get("category")); cat != "" && cat != "All" {
		params.Set("category", "eq."+cat)
	}
	rows, err := s.db.Select(r.Context(), "products", params)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	q := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("q")))
	if q != "" {
		filtered := make([]map[string]any, 0, len(rows))
		for _, p := range rows {
			if strings.Contains(strings.ToLower(toString(p["title"])), q) ||
				strings.Contains(strings.ToLower(toString(p["description"])), q) ||
				strings.Contains(strings.ToLower(toString(p["category"])), q) {
				filtered = append(filtered, p)
			}
		}
		rows = filtered
	}
	if rows == nil {
		rows = []map[string]any{}
	}
	writeJSON(w, http.StatusOK, rows)
}

func (s *MarketServer) handleCreateOrder(w http.ResponseWriter, r *http.Request) {
	claims, err := s.sessions.FromRequest(r)
	if err != nil {
		writeErr(w, http.StatusUnauthorized, "please sign in to purchase items")
		return
	}
	var body struct {
		ProductID int64 `json:"product_id"`
		Quantity  int64 `json:"quantity"`
	}
	if status, err := decodeMarketJSON(r, &body); err != nil {
		writeErr(w, status, err.Error())
		return
	}
	if body.ProductID <= 0 || body.Quantity <= 0 || body.Quantity > 100 {
		writeErr(w, http.StatusBadRequest, "invalid product_id or quantity (1..100)")
		return
	}

	s.txMu.Lock()
	defer s.txMu.Unlock()

	uidStr := strconv.FormatInt(claims.UserID, 10)
	pidStr := strconv.FormatInt(body.ProductID, 10)

	userRows, err := s.db.Select(r.Context(), "users", url.Values{"id": {"eq." + uidStr}})
	if err != nil || len(userRows) == 0 {
		writeErr(w, http.StatusNotFound, "buyer account not found")
		return
	}
	buyer := userRows[0]

	prodRows, err := s.db.Select(r.Context(), "products", url.Values{"id": {"eq." + pidStr}})
	if err != nil || len(prodRows) == 0 {
		writeErr(w, http.StatusNotFound, "product not found")
		return
	}
	prod := prodRows[0]

	if !toBool(prod["active"]) {
		writeErr(w, http.StatusBadRequest, "this product is no longer available")
		return
	}
	stock := toInt64(prod["stock"])
	if stock < body.Quantity {
		writeErr(w, http.StatusConflict, fmt.Sprintf("not enough stock (only %d left)", stock))
		return
	}

	unitPrice := toInt64(prod["price_cents"])
	if unitPrice <= 0 {
		writeErr(w, http.StatusBadRequest, "product has invalid price")
		return
	}
	total := unitPrice * body.Quantity
	if total/body.Quantity != unitPrice || total <= 0 {
		writeErr(w, http.StatusBadRequest, "order total overflow")
		return
	}
	balance := toInt64(buyer["balance_cents"])
	if balance < total {
		writeJSON(w, http.StatusPaymentRequired, map[string]any{
			"error":          fmt.Sprintf("insufficient balance ($%.2f available, $%.2f required) — please deposit funds first", float64(balance)/100, float64(total)/100),
			"balance_cents":  balance,
			"required_cents": total,
		})
		return
	}

	// Execute buyer debit, stock decrement, order insert, buyer ledger, and optional seller credit
	// in ONE single atomic multi-table TGDB transaction (/rest/v1/tx).
	newBalance := balance - total
	ops := []map[string]any{
		{
			"op":    "update",
			"table": "users",
			"filters": []map[string]any{
				{"column": "id", "op": "eq", "value": claims.UserID},
				{"column": "balance_cents", "op": "gte", "value": total},
			},
			"inc":          map[string]int64{"balance_cents": -total},
			"min_affected": 1,
			"max_affected": 1,
		},
		{
			"op":    "update",
			"table": "products",
			"filters": []map[string]any{
				{"column": "id", "op": "eq", "value": body.ProductID},
				{"column": "active", "op": "eq", "value": true},
				{"column": "stock", "op": "gte", "value": body.Quantity},
			},
			"inc":          map[string]int64{"stock": -body.Quantity},
			"min_affected": 1,
			"max_affected": 1,
		},
		{
			"op":    "insert",
			"table": "orders",
			"rows": []map[string]any{
				{
					"buyer_id":         claims.UserID,
					"buyer_email":      toString(buyer["email"]),
					"product_id":       body.ProductID,
					"product_title":    toString(prod["title"]),
					"quantity":         body.Quantity,
					"unit_price_cents": unitPrice,
					"total_cents":      total,
					"status":           "paid",
				},
			},
		},
		{
			"op":    "insert",
			"table": "transactions",
			"rows": []map[string]any{
				{
					"user_id":             claims.UserID,
					"type":                "purchase",
					"amount_cents":        -total,
					"balance_after_cents": newBalance,
					"note":                fmt.Sprintf("Bought %dx %s", body.Quantity, toString(prod["title"])),
				},
			},
		},
	}

	// Credit seller atomically inside the same transaction if seller != buyer.
	sellerID := toInt64(prod["seller_id"])
	if sellerID > 0 && sellerID != claims.UserID {
		sellerStr := strconv.FormatInt(sellerID, 10)
		if sRows, err := s.db.Select(r.Context(), "users", url.Values{"id": {"eq." + sellerStr}}); err == nil && len(sRows) > 0 {
			sNewBal := toInt64(sRows[0]["balance_cents"]) + total
			ops = append(ops,
				map[string]any{
					"op":    "update",
					"table": "users",
					"filters": []map[string]any{
						{"column": "id", "op": "eq", "value": sellerID},
					},
					"inc":          map[string]int64{"balance_cents": total},
					"min_affected": 1,
					"max_affected": 1,
				},
				map[string]any{
					"op":    "insert",
					"table": "transactions",
					"rows": []map[string]any{
						{
							"user_id":             sellerID,
							"type":                "sale",
							"amount_cents":        total,
							"balance_after_cents": sNewBal,
							"note":                fmt.Sprintf("Sold %dx %s to %s", body.Quantity, toString(prod["title"]), toString(buyer["email"])),
						},
					},
				},
			)
		}
	}

	txRes, err := s.db.Tx(r.Context(), ops)
	if err != nil {
		if te, ok := err.(*TGDBError); ok && te.Status == http.StatusConflict {
			writeErr(w, http.StatusConflict, "checkout conflict: balance or stock changed, please retry")
			return
		}
		writeErr(w, http.StatusInternalServerError, "checkout transaction failed: "+err.Error())
		return
	}
	if len(txRes.Results) < 3 || len(txRes.Results[0].Rows) == 0 || len(txRes.Results[1].Rows) == 0 || len(txRes.Results[2].Rows) == 0 {
		writeErr(w, http.StatusInternalServerError, "unexpected empty transaction result")
		return
	}

	writeJSON(w, http.StatusCreated, map[string]any{
		"order":   txRes.Results[2].Rows[0],
		"user":    sanitizeUser(txRes.Results[0].Rows[0]),
		"product": txRes.Results[1].Rows[0],
	})
}

func (s *MarketServer) handleListOrders(w http.ResponseWriter, r *http.Request) {
	claims, err := s.sessions.FromRequest(r)
	if err != nil {
		writeErr(w, http.StatusUnauthorized, "please sign in")
		return
	}
	params := url.Values{"order": {"id.desc"}, "limit": {"100"}}
	if !(claims.Role == "admin" && r.URL.Query().Get("scope") == "all") {
		params.Set("buyer_id", "eq."+strconv.FormatInt(claims.UserID, 10))
	}
	rows, err := s.db.Select(r.Context(), "orders", params)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	if rows == nil {
		rows = []map[string]any{}
	}
	writeJSON(w, http.StatusOK, rows)
}

// --- Admin Seller Handlers ---

func (s *MarketServer) requireAdmin(r *http.Request) (*SessionClaims, error) {
	claims, err := s.sessions.FromRequest(r)
	if err != nil {
		return nil, err
	}
	if claims.Role != "admin" {
		return nil, fmt.Errorf("admin access required")
	}
	return claims, nil
}

func (s *MarketServer) handleAdminCreateProduct(w http.ResponseWriter, r *http.Request) {
	claims, err := s.requireAdmin(r)
	if err != nil {
		writeErr(w, http.StatusForbidden, err.Error())
		return
	}

	var title, desc, cat, imageURL string
	var priceCents, stock int64

	ct := r.Header.Get("Content-Type")
	if strings.HasPrefix(ct, "multipart/form-data") {
		if err := r.ParseMultipartForm(8 << 20); err != nil {
			writeErr(w, http.StatusBadRequest, "invalid multipart form")
			return
		}
		title = strings.TrimSpace(r.FormValue("title"))
		desc = strings.TrimSpace(r.FormValue("description"))
		cat = strings.TrimSpace(r.FormValue("category"))
		priceStr := strings.TrimSpace(r.FormValue("price_cents"))
		parsedPrice, pErr := strconv.ParseInt(priceStr, 10, 64)
		if pErr != nil {
			writeErr(w, http.StatusBadRequest, "invalid price_cents")
			return
		}
		priceCents = parsedPrice
		stockStr := strings.TrimSpace(r.FormValue("stock"))
		if stockStr != "" {
			parsedStock, sErr := strconv.ParseInt(stockStr, 10, 64)
			if sErr != nil {
				writeErr(w, http.StatusBadRequest, "invalid stock")
				return
			}
			stock = parsedStock
		}

		if file, _, err := r.FormFile("image"); err == nil {
			defer file.Close()
			data, err := io.ReadAll(io.LimitReader(file, (6<<20)+1))
			if err != nil || len(data) == 0 || len(data) > 6<<20 {
				writeErr(w, http.StatusRequestEntityTooLarge, "image must be between 1 byte and 6 MB")
				return
			}
			imgCT, ext, ok := validateRasterImage(data)
			if !ok {
				writeErr(w, http.StatusBadRequest, "product image must be a valid PNG, JPEG, WebP, or GIF image")
				return
			}
			objPath := fmt.Sprintf("p_%d%s", time.Now().UnixNano(), ext)
			if err := s.db.UploadObject(r.Context(), "products", objPath, imgCT, data); err != nil {
				writeErr(w, http.StatusInternalServerError, "telegram storage upload failed: "+err.Error())
				return
			}
			imageURL = "/media/products/" + objPath
		}
	} else {
		var body struct {
			Title       string `json:"title"`
			Description string `json:"description"`
			Category    string `json:"category"`
			PriceCents  int64  `json:"price_cents"`
			Stock       int64  `json:"stock"`
			ImageURL    string `json:"image_url"`
		}
		if status, err := decodeMarketJSON(r, &body); err != nil {
			writeErr(w, status, err.Error())
			return
		}
		title = strings.TrimSpace(body.Title)
		desc = strings.TrimSpace(body.Description)
		cat = strings.TrimSpace(body.Category)
		priceCents = body.PriceCents
		stock = body.Stock
		imageURL = strings.TrimSpace(body.ImageURL)
	}

	if title == "" {
		writeErr(w, http.StatusBadRequest, "title is required")
		return
	}
	if priceCents <= 0 {
		writeErr(w, http.StatusBadRequest, "price must be greater than 0")
		return
	}
	if stock < 0 {
		writeErr(w, http.StatusBadRequest, "stock cannot be negative")
		return
	}
	if cat == "" {
		cat = "General"
	}
	if imageURL == "" {
		// Auto-generate a sleek SVG product thumbnail and store it in Telegram #_storage!
		code := strings.ToUpper(title)
		if len(code) > 4 {
			code = code[:4]
		}
		svg := makeProductSVG(title, "#0ea5e9", "#0f172a", code)
		objPath := fmt.Sprintf("auto_%d.svg", time.Now().UnixNano())
		if err := s.db.UploadObject(r.Context(), "products", objPath, "image/svg+xml", []byte(svg)); err == nil {
			imageURL = "/media/products/" + objPath
		}
	}

	created, err := s.db.Insert(r.Context(), "products", map[string]any{
		"seller_id":   claims.UserID,
		"title":       title,
		"description": desc,
		"category":    cat,
		"price_cents": priceCents,
		"stock":       stock,
		"image_url":   imageURL,
		"active":      true,
	})
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, created)
}

func (s *MarketServer) handleAdminUpdateProduct(w http.ResponseWriter, r *http.Request) {
	if _, err := s.requireAdmin(r); err != nil {
		writeErr(w, http.StatusForbidden, err.Error())
		return
	}
	id := r.PathValue("id")
	var patch map[string]any
	if status, err := decodeMarketJSON(r, &patch); err != nil {
		writeErr(w, status, err.Error())
		return
	}
	allowed := map[string]bool{
		"title": true, "description": true, "category": true,
		"price_cents": true, "stock": true, "active": true, "image_url": true,
	}
	clean := map[string]any{}
	for k, v := range patch {
		if !allowed[k] {
			continue
		}
		switch k {
		case "title":
			s, ok := v.(string)
			if !ok || strings.TrimSpace(s) == "" {
				writeErr(w, http.StatusBadRequest, "title must be a non-empty string")
				return
			}
			clean[k] = strings.TrimSpace(s)
		case "price_cents":
			n, ok := strictInt64(v)
			if !ok || n <= 0 {
				writeErr(w, http.StatusBadRequest, "price_cents must be a positive integer")
				return
			}
			clean[k] = n
		case "stock":
			n, ok := strictInt64(v)
			if !ok || n < 0 {
				writeErr(w, http.StatusBadRequest, "stock must be a non-negative integer")
				return
			}
			clean[k] = n
		default:
			clean[k] = v
		}
	}
	if len(clean) == 0 {
		writeErr(w, http.StatusBadRequest, "no updatable fields provided")
		return
	}
	updated, err := s.db.Update(r.Context(), "products", url.Values{"id": {"eq." + id}}, clean)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	if len(updated) == 0 {
		writeErr(w, http.StatusNotFound, "product not found")
		return
	}
	writeJSON(w, http.StatusOK, updated[0])
}

func (s *MarketServer) handleAdminDeleteProduct(w http.ResponseWriter, r *http.Request) {
	if _, err := s.requireAdmin(r); err != nil {
		writeErr(w, http.StatusForbidden, err.Error())
		return
	}
	id := r.PathValue("id")
	// Try hard delete; if referenced by existing orders (FK RESTRICT!), cleanly archive active=false.
	_, err := s.db.Delete(r.Context(), "products", url.Values{"id": {"eq." + id}})
	if err != nil {
		if te, ok := err.(*TGDBError); ok && te.Status == http.StatusConflict {
			updated, uErr := s.db.Update(r.Context(), "products", url.Values{"id": {"eq." + id}}, map[string]any{"active": false})
			if uErr != nil {
				writeErr(w, http.StatusInternalServerError, uErr.Error())
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{"archived": true, "product": updated})
			return
		}
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": true})
}

func (s *MarketServer) handleAdminOverview(w http.ResponseWriter, r *http.Request) {
	if _, err := s.requireAdmin(r); err != nil {
		writeErr(w, http.StatusForbidden, err.Error())
		return
	}
	users, _ := s.db.Select(r.Context(), "users", nil)
	products, _ := s.db.Select(r.Context(), "products", nil)
	orders, _ := s.db.Select(r.Context(), "orders", nil)
	stats, _ := s.db.Stats(r.Context())

	var revenue int64
	for _, o := range orders {
		revenue += toInt64(o["total_cents"])
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"users_count":    len(users),
		"products_count": len(products),
		"orders_count":   len(orders),
		"revenue_cents":  revenue,
		"tgdb_stats":     stats,
	})
}

// --- Media Proxy ---

// strictInt64 extracts an exact integer from decoded JSON (rejecting floats/strings/bools).
func strictInt64(v any) (int64, bool) {
	switch x := v.(type) {
	case json.Number:
		n, err := strconv.ParseInt(x.String(), 10, 64)
		return n, err == nil
	case int64:
		return x, true
	case int:
		return int64(x), true
	default:
		return 0, false
	}
}

func (s *MarketServer) handleMediaProxy(w http.ResponseWriter, r *http.Request) {
	bucket := r.PathValue("bucket")
	objPath := r.PathValue("path")
	if !publicMediaBuckets[bucket] {
		http.NotFound(w, r)
		return
	}
	if objPath == "" || strings.ContainsRune(objPath, '\\') || strings.ContainsRune(objPath, 0) {
		http.Error(w, "invalid path", http.StatusBadRequest)
		return
	}
	for _, seg := range strings.Split(objPath, "/") {
		if seg == ".." {
			http.Error(w, "invalid path", http.StatusBadRequest)
			return
		}
	}
	ct, rc, err := s.db.DownloadObject(r.Context(), bucket, objPath)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	defer rc.Close()
	if ct != "" {
		w.Header().Set("Content-Type", ct)
	}
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Security-Policy", "default-src 'none'; sandbox")
	w.Header().Set("Referrer-Policy", "no-referrer")
	w.Header().Set("Cache-Control", "public, max-age=3600")
	_, _ = io.Copy(w, rc)
}
