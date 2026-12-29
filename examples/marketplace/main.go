package main

import (
	"bufio"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

func main() {
	// Load .env from current dir or repo root (never overwrites existing env).
	_ = loadDotEnv(".env")
	_ = loadDotEnv("../../.env")

	var (
		addr          = flag.String("addr", envOr("MARKET_ADDR", ":3000"), "Marketplace HTTP listen address")
		tgdbURL       = flag.String("tgdb-url", envOr("TGDB_URL", "http://127.0.0.1:8080"), "TGDB server base URL")
		tgdbKey       = flag.String("tgdb-key", os.Getenv("TGDB_SERVICE_KEY"), "TGDB service_role API key")
		sessionSecret = flag.String("session-secret", os.Getenv("MARKET_SESSION_SECRET"), "HMAC secret for session cookies")
		cookieSecure  = flag.Bool("cookie-secure", strings.EqualFold(os.Getenv("MARKET_COOKIE_SECURE"), "true"), "Set Secure flag on session cookies")
	)
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	if *tgdbKey == "" {
		logger.Error("missing TGDB_SERVICE_KEY (set in .env or pass --tgdb-key)")
		os.Exit(1)
	}
	if *sessionSecret == "" {
		logger.Warn("MARKET_SESSION_SECRET not set; deriving dedicated session secret from TGDB_SERVICE_KEY (set MARKET_SESSION_SECRET in production)")
		mac := hmac.New(sha256.New, []byte(*tgdbKey))
		mac.Write([]byte("tgdb-marketplace-derived-session-secret-v1"))
		*sessionSecret = hex.EncodeToString(mac.Sum(nil))
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	client := NewTGDBClient(*tgdbURL, *tgdbKey)
	logger.Info("waiting for TGDB backend to finish booting...", "url", *tgdbURL)
	waitCtx, waitCancel := context.WithTimeout(ctx, 5*time.Minute)
	if err := client.WaitReady(waitCtx); err != nil {
		waitCancel()
		logger.Error("TGDB backend not reachable", "url", *tgdbURL, "err", err)
		os.Exit(1)
	}
	waitCancel()

	if err := BootstrapMarketplace(ctx, client, logger); err != nil {
		logger.Error("failed to bootstrap marketplace tables in TGDB", "err", err)
		os.Exit(1)
	}

	srv := NewMarketServer(client, NewSessionManagerWithOptions(*sessionSecret, *cookieSecure))
	httpSrv := &http.Server{
		Addr:              *addr,
		Handler:           srv,
		ReadHeaderTimeout: 15 * time.Second,
	}

	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(shutCtx)
	}()

	fmt.Printf("\n")
	fmt.Printf("  ╔══════════════════════════════════════════════════════════╗\n")
	fmt.Printf("  ║       TGDB Market — Powered by Telegram Database        ║\n")
	fmt.Printf("  ╠══════════════════════════════════════════════════════════╣\n")
	fmt.Printf("  ║  Storefront   : http://localhost%-24s ║\n", *addr)
	fmt.Printf("  ║  TGDB Backend : %-40s ║\n", *tgdbURL)
	fmt.Printf("  ║  Admin Login  : %s / %-16s ║\n", defaultAdminEmail, defaultAdminPassword)
	fmt.Printf("  ╚══════════════════════════════════════════════════════════╝\n\n")

	if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Error("marketplace server error", "err", err)
		os.Exit(1)
	}
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func loadDotEnv(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if strings.HasPrefix(line, "export ") {
			line = strings.TrimSpace(strings.TrimPrefix(line, "export "))
		}
		eq := strings.IndexByte(line, '=')
		if eq <= 0 {
			continue
		}
		k := strings.TrimSpace(line[:eq])
		v := strings.TrimSpace(line[eq+1:])
		if len(v) >= 2 && ((v[0] == '"' && v[len(v)-1] == '"') || (v[0] == '\'' && v[len(v)-1] == '\'')) {
			v = v[1 : len(v)-1]
		}
		if _, ok := os.LookupEnv(k); !ok {
			_ = os.Setenv(k, v)
		}
	}
	return sc.Err()
}
