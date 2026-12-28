package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/url"
)

const (
	defaultAdminEmail    = "admin@tgdb.market"
	defaultAdminPassword = "admin123"
)

// BootstrapMarketplace ensures all 4 marketplace tables, 2 public storage buckets,
// a default Admin seller account, and starter catalog items exist in TGDB.
func BootstrapMarketplace(ctx context.Context, db *TGDBClient, logger *slog.Logger) error {
	logger.Info("bootstrapping marketplace schema in TGDB...")

	tables := []map[string]any{
		{
			"name":   "users",
			"strict": true,
			"acl":    map[string]bool{"public_read": false, "public_write": false},
			"columns": []map[string]any{
				{"name": "id", "type": "serial", "primary_key": true},
				{"name": "email", "type": "string", "not_null": true, "unique": true},
				{"name": "password_hash", "type": "string", "not_null": true},
				{"name": "name", "type": "string", "not_null": true},
				{"name": "bio", "type": "string", "default": ""},
				{"name": "avatar_url", "type": "string", "default": ""},
				{"name": "role", "type": "string", "not_null": true, "default": "buyer", "index": true},
				{"name": "balance_cents", "type": "int", "not_null": true, "default": 0},
				{"name": "created_at", "type": "timestamp", "default": "now"},
			},
		},
		{
			"name":   "products",
			"strict": true,
			"acl":    map[string]bool{"public_read": true, "public_write": false},
			"columns": []map[string]any{
				{"name": "id", "type": "serial", "primary_key": true},
				{"name": "seller_id", "type": "int", "not_null": true, "references": "users.id", "index": true},
				{"name": "title", "type": "string", "not_null": true},
				{"name": "description", "type": "string", "default": ""},
				{"name": "category", "type": "string", "default": "General", "index": true},
				{"name": "price_cents", "type": "int", "not_null": true, "index": true},
				{"name": "stock", "type": "int", "not_null": true, "default": 1},
				{"name": "image_url", "type": "string", "default": ""},
				{"name": "active", "type": "bool", "not_null": true, "default": true, "index": true},
				{"name": "created_at", "type": "timestamp", "default": "now"},
			},
		},
		{
			"name":   "orders",
			"strict": true,
			"acl":    map[string]bool{"public_read": false, "public_write": false},
			"columns": []map[string]any{
				{"name": "id", "type": "serial", "primary_key": true},
				{"name": "buyer_id", "type": "int", "not_null": true, "references": "users.id", "index": true},
				{"name": "buyer_email", "type": "string", "not_null": true},
				{"name": "product_id", "type": "int", "not_null": true, "references": "products.id", "index": true},
				{"name": "product_title", "type": "string", "not_null": true},
				{"name": "quantity", "type": "int", "not_null": true},
				{"name": "unit_price_cents", "type": "int", "not_null": true},
				{"name": "total_cents", "type": "int", "not_null": true},
				{"name": "status", "type": "string", "not_null": true, "default": "paid"},
				{"name": "created_at", "type": "timestamp", "default": "now"},
			},
		},
		{
			"name":   "transactions",
			"strict": true,
			"acl":    map[string]bool{"public_read": false, "public_write": false},
			"columns": []map[string]any{
				{"name": "id", "type": "serial", "primary_key": true},
				{"name": "user_id", "type": "int", "not_null": true, "references": "users.id", "index": true},
				{"name": "type", "type": "string", "not_null": true, "index": true}, // "deposit" | "purchase" | "sale"
				{"name": "amount_cents", "type": "int", "not_null": true},
				{"name": "balance_after_cents", "type": "int", "not_null": true},
				{"name": "note", "type": "string", "default": ""},
				{"name": "created_at", "type": "timestamp", "default": "now"},
			},
		},
	}

	for _, tbl := range tables {
		if err := db.EnsureTable(ctx, tbl); err != nil {
			return fmt.Errorf("ensure table %v: %w", tbl["name"], err)
		}
	}

	if err := db.EnsureBucket(ctx, "avatars", true); err != nil {
		return fmt.Errorf("ensure avatars bucket: %w", err)
	}
	if err := db.EnsureBucket(ctx, "products", true); err != nil {
		return fmt.Errorf("ensure products bucket: %w", err)
	}

	// Ensure default admin exists.
	adminRows, err := db.Select(ctx, "users", url.Values{"email": {"eq." + defaultAdminEmail}})
	if err != nil {
		return err
	}
	var adminID int64
	if len(adminRows) == 0 {
		pwHash, err := hashPassword(defaultAdminPassword)
		if err != nil {
			return err
		}
		adminAvatar := makeProductSVG("ADMIN", "#22c55e", "#0f172a", "TG")
		_ = db.UploadObject(ctx, "avatars", "admin.svg", "image/svg+xml", []byte(adminAvatar))

		created, err := db.Insert(ctx, "users", map[string]any{
			"email":         defaultAdminEmail,
			"password_hash": pwHash,
			"name":          "TGDB Store Admin",
			"bio":           "Official marketplace seller powered by Telegram Supergroups.",
			"avatar_url":    "/media/avatars/admin.svg",
			"role":          "admin",
			"balance_cents": 0,
		})
		if err != nil {
			return fmt.Errorf("seed admin: %w", err)
		}
		adminID = toInt64(created["id"])
		logger.Info("seeded default admin account", "email", defaultAdminEmail, "id", adminID)
	} else {
		adminID = toInt64(adminRows[0]["id"])
	}

	// Seed 3 starter products if catalog is empty.
	prodRows, err := db.Select(ctx, "products", url.Values{"limit": {"1"}})
	if err != nil {
		return err
	}
	if len(prodRows) == 0 {
		starters := []struct {
			file     string
			title    string
			desc     string
			cat      string
			price    int64
			stock    int64
			c1, c2   string
			badgeTxt string
		}{
			{
				file: "mech-keyboard.svg", title: "TGDB Mechanical Keyboard 75%",
				desc: "Hot-swappable aluminum 75% mechanical keyboard with tactile switches and RGB backlight.",
				cat: "Hardware", price: 12900, stock: 8, c1: "#38bdf8", c2: "#1e1b4b", badgeTxt: "KEY75",
			},
			{
				file: "gopher-hoodie.svg", title: "Gopher Dark-Mode Hoodie",
				desc: "Heavyweight 420gsm cotton hoodie engineered for late-night Go hacking sessions.",
				cat: "Apparel", price: 6500, stock: 15, c1: "#a855f7", c2: "#1e1b4b", badgeTxt: "GO",
			},
			{
				file: "mtproto-mug.svg", title: "Telegram-as-a-DB Mug",
				desc: "Ceramic 12oz coffee mug celebrating zero-bill databases running inside chat topics.",
				cat: "Merch", price: 2400, stock: 25, c1: "#10b981", c2: "#064e3b", badgeTxt: "TGDB",
			},
		}
		for _, p := range starters {
			svg := makeProductSVG(p.title, p.c1, p.c2, p.badgeTxt)
			_ = db.UploadObject(ctx, "products", p.file, "image/svg+xml", []byte(svg))
			_, err := db.Insert(ctx, "products", map[string]any{
				"seller_id":   adminID,
				"title":       p.title,
				"description": p.desc,
				"category":    p.cat,
				"price_cents": p.price,
				"stock":       p.stock,
				"image_url":   "/media/products/" + p.file,
				"active":      true,
			})
			if err != nil {
				return fmt.Errorf("seed product %s: %w", p.title, err)
			}
		}
		logger.Info("seeded 3 starter marketplace products")
	}

	return nil
}

func makeProductSVG(title, accent, bg, code string) string {
	return fmt.Sprintf(`<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 640 420">
  <defs>
    <linearGradient id="g" x1="0" y1="0" x2="1" y2="1">
      <stop offset="0%%" stop-color="%s"/>
      <stop offset="100%%" stop-color="%s"/>
    </linearGradient>
  </defs>
  <rect width="640" height="420" rx="24" fill="url(#g)"/>
  <circle cx="540" cy="80" r="110" fill="#ffffff" fill-opacity="0.08"/>
  <circle cx="110" cy="360" r="140" fill="#ffffff" fill-opacity="0.06"/>
  <rect x="240" y="105" width="160" height="160" rx="32" fill="#0f172a" fill-opacity="0.55" stroke="#ffffff" stroke-opacity="0.25" stroke-width="2"/>
  <text x="320" y="200" text-anchor="middle" fill="#ffffff" font-family="ui-sans-serif,system-ui,sans-serif" font-size="42" font-weight="800">%s</text>
  <text x="320" y="330" text-anchor="middle" fill="#e2e8f0" font-family="ui-sans-serif,system-ui,sans-serif" font-size="22" font-weight="600">%s</text>
</svg>`, accent, bg, code, escapeXML(title))
}

func escapeXML(s string) string {
	out := ""
	for _, r := range s {
		switch r {
		case '&':
			out += "&amp;"
		case '<':
			out += "&lt;"
		case '>':
			out += "&gt;"
		case '"':
			out += "&quot;"
		default:
			out += string(r)
		}
	}
	return out
}
