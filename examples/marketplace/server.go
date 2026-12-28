package main

import (
	"embed"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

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
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON")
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
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON")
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
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON")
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
	file, hdr, err := r.FormFile("avatar")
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
	ct := hdr.Header.Get("Content-Type")
	if ct == "" || ct == "application/octet-stream" {
		ct = http.DetectContentType(data)
	}
	if !strings.HasPrefix(ct, "image/") {
		writeErr(w, http.StatusBadRequest, "avatar must be an image file")
		return
	}
	ext := strings.ToLower(filepath.Ext(hdr.Filename))
	if ext == "" {
		ext = ".png"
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
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON")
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
	newBalance := toInt64(rows[0]["balance_cents"]) + body.AmountCents
	updated, err := s.db.Update(r.Context(), "users", url.Values{"id": {"eq." + uidStr}}, map[string]any{
		"balance_cents": newBalance,
	})
	if err != nil || len(updated) == 0 {
		writeErr(w, http.StatusInternalServerError, "failed to credit balance")
		return
	}
	txRow, err := s.db.Insert(r.Context(), "transactions", map[string]any{
		"user_id":             claims.UserID,
		"type":                "deposit",
		"amount_cents":        body.AmountCents,
		"balance_after_cents": newBalance,
		"note":                strings.TrimSpace(body.Note),
	})
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "balance credited but ledger insert failed: "+err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{
		"user":        sanitizeUser(updated[0]),
		"transaction": txRow,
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
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON")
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
	total := unitPrice * body.Quantity
	balance := toInt64(buyer["balance_cents"])
	if balance < total {
		writeJSON(w, http.StatusPaymentRequired, map[string]any{
			"error":          fmt.Sprintf("insufficient balance ($%.2f available, $%.2f required) — please deposit funds first", float64(balance)/100, float64(total)/100),
			"balance_cents":  balance,
			"required_cents": total,
		})
		return
	}

	// Deduct buyer balance + decrement product stock + create order + record ledger entry.
	newBalance := balance - total
	updatedUser, err := s.db.Update(r.Context(), "users", url.Values{"id": {"eq." + uidStr}}, map[string]any{
		"balance_cents": newBalance,
	})
	if err != nil || len(updatedUser) == 0 {
		writeErr(w, http.StatusInternalServerError, "failed to deduct balance")
		return
	}

	updatedProd, err := s.db.Update(r.Context(), "products", url.Values{"id": {"eq." + pidStr}}, map[string]any{
		"stock": stock - body.Quantity,
	})
	if err != nil || len(updatedProd) == 0 {
		// Roll back buyer balance on failure.
		_, _ = s.db.Update(r.Context(), "users", url.Values{"id": {"eq." + uidStr}}, map[string]any{"balance_cents": balance})
		writeErr(w, http.StatusInternalServerError, "failed to update product stock")
		return
	}

	orderRow, err := s.db.Insert(r.Context(), "orders", map[string]any{
		"buyer_id":         claims.UserID,
		"buyer_email":      toString(buyer["email"]),
		"product_id":       body.ProductID,
		"product_title":    toString(prod["title"]),
		"quantity":         body.Quantity,
		"unit_price_cents": unitPrice,
		"total_cents":      total,
		"status":           "paid",
	})
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "order record failed: "+err.Error())
		return
	}

	_, _ = s.db.Insert(r.Context(), "transactions", map[string]any{
		"user_id":             claims.UserID,
		"type":                "purchase",
		"amount_cents":        -total,
		"balance_after_cents": newBalance,
		"note":                fmt.Sprintf("Bought %dx %s", body.Quantity, toString(prod["title"])),
	})

	// Credit seller if seller != buyer.
	sellerID := toInt64(prod["seller_id"])
	if sellerID > 0 && sellerID != claims.UserID {
		sellerStr := strconv.FormatInt(sellerID, 10)
		if sRows, err := s.db.Select(r.Context(), "users", url.Values{"id": {"eq." + sellerStr}}); err == nil && len(sRows) > 0 {
			sNewBal := toInt64(sRows[0]["balance_cents"]) + total
			_, _ = s.db.Update(r.Context(), "users", url.Values{"id": {"eq." + sellerStr}}, map[string]any{
				"balance_cents": sNewBal,
			})
			_, _ = s.db.Insert(r.Context(), "transactions", map[string]any{
				"user_id":             sellerID,
				"type":                "sale",
				"amount_cents":        total,
				"balance_after_cents": sNewBal,
				"note":                fmt.Sprintf("Sold %dx %s to %s", body.Quantity, toString(prod["title"]), toString(buyer["email"])),
			})
		}
	}

	writeJSON(w, http.StatusCreated, map[string]any{
		"order":   orderRow,
		"user":    sanitizeUser(updatedUser[0]),
		"product": updatedProd[0],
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
		priceCents, _ = strconv.ParseInt(strings.TrimSpace(r.FormValue("price_cents")), 10, 64)
		stock, _ = strconv.ParseInt(strings.TrimSpace(r.FormValue("stock")), 10, 64)

		if file, hdr, err := r.FormFile("image"); err == nil {
			defer file.Close()
			data, err := io.ReadAll(io.LimitReader(file, (6<<20)+1))
			if err != nil || len(data) > 6<<20 {
				writeErr(w, http.StatusRequestEntityTooLarge, "image must be <= 6 MB")
				return
			}
			imgCT := hdr.Header.Get("Content-Type")
			if imgCT == "" || imgCT == "application/octet-stream" {
				imgCT = http.DetectContentType(data)
			}
			if !strings.HasPrefix(imgCT, "image/") {
				writeErr(w, http.StatusBadRequest, "product image must be an image file")
				return
			}
			ext := strings.ToLower(filepath.Ext(hdr.Filename))
			if ext == "" {
				ext = ".png"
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
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			writeErr(w, http.StatusBadRequest, "invalid JSON")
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
	if err := json.NewDecoder(r.Body).Decode(&patch); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	allowed := map[string]bool{
		"title": true, "description": true, "category": true,
		"price_cents": true, "stock": true, "active": true, "image_url": true,
	}
	clean := map[string]any{}
	for k, v := range patch {
		if allowed[k] {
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

func (s *MarketServer) handleMediaProxy(w http.ResponseWriter, r *http.Request) {
	bucket := r.PathValue("bucket")
	objPath := r.PathValue("path")
	ct, rc, err := s.db.DownloadObject(r.Context(), bucket, objPath)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	defer rc.Close()
	if ct != "" {
		w.Header().Set("Content-Type", ct)
	}
	w.Header().Set("Cache-Control", "public, max-age=3600")
	_, _ = io.Copy(w, rc)
}
