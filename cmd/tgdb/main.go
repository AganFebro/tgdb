package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"tgdb/internal/api"
	"tgdb/internal/auth"
	"tgdb/internal/engine"
	"tgdb/internal/realtime"
	"tgdb/internal/storage"
	"tgdb/internal/studio"
	"tgdb/internal/transport"
	"tgdb/internal/transport/telegram"
	"tgdb/internal/types"
)

func main() {
	// Auto-load .env if present (never overwrites already-exported shell env vars).
	_ = loadDotEnv(".env")

	var (
		addr               = flag.String("addr", envOr("TGDB_ADDR", ":8080"), "HTTP listen address")
		mockMode           = flag.Bool("mock", envBool("TGDB_MOCK", false), "Run with in-memory multi-bot mock transport (no Telegram tokens needed)")
		mockBots           = flag.Int("mock-bots", envInt("TGDB_MOCK_BOTS", 5), "Number of simulated bots in --mock mode")
		seedDemo           = flag.Bool("seed", envBool("TGDB_SEED", false), "Seed demo tables and rows on empty DB")
		tokensFlag         = flag.String("tokens", os.Getenv("TGDB_BOT_TOKENS"), "Comma-separated Telegram Bot API tokens")
		chatIDFlag         = flag.Int64("chat-id", envInt64("TGDB_CHAT_ID", 0), "Telegram Supergroup chat ID (e.g. -1001234567890)")
		botAPIURL          = flag.String("bot-api-url", os.Getenv("TGDB_BOT_API_URL"), "Optional custom Telegram Bot API base URL (e.g. local server for 2GB blobs)")
		serviceKey         = flag.String("service-key", os.Getenv("TGDB_SERVICE_KEY"), "Admin service_role API key")
		anonKey            = flag.String("anon-key", os.Getenv("TGDB_ANON_KEY"), "Public anon API key")
		checkpointInterval = flag.Duration("checkpoint-interval", envDuration("TGDB_CHECKPOINT_INTERVAL", 30*time.Second), "Periodic checkpoint interval")
		checkpointMsgID    = flag.Int64("checkpoint-msg-id", envInt64("TGDB_CHECKPOINT_MSG_ID", 0), "Optional explicit pinned manifest msg_id override for pin-clobber recovery")
	)
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	if *serviceKey == "" {
		*serviceKey = "tgdb_service_" + randomHex(16)
		logger.Warn("generated ephemeral TGDB_SERVICE_KEY (set TGDB_SERVICE_KEY in production)")
	}
	if *anonKey == "" {
		*anonKey = "tgdb_anon_" + randomHex(16)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var tr transport.Transport
	var err error
	if *mockMode {
		tr = transport.NewMockTransport(*mockBots)
	} else {
		tokens := splitCSV(*tokensFlag)
		if len(tokens) == 0 || *chatIDFlag == 0 {
			logger.Error("missing Telegram configuration: pass --tokens & --chat-id (or set TGDB_BOT_TOKENS & TGDB_CHAT_ID), or run with --mock")
			os.Exit(1)
		}
		tr, err = telegram.NewBotPool(ctx, telegram.Config{
			Tokens:  tokens,
			ChatID:  *chatIDFlag,
			BaseURL: *botAPIURL,
			Logger:  logger,
		})
		if err != nil {
			logger.Error("failed to initialize Telegram bot pool", "err", err)
			os.Exit(1)
		}
	}

	db := engine.New(tr, engine.Config{
		CheckpointInterval: *checkpointInterval,
		CheckpointMsgID:    *checkpointMsgID,
		Logger:             logger,
	})
	if err := db.Open(ctx); err != nil {
		logger.Error("failed to open TGDB engine", "err", err)
		os.Exit(1)
	}

	storeSvc := storage.NewService(db, tr)
	rtHub := realtime.NewHub(db)
	authn := auth.New(auth.Config{
		ServiceKey:           *serviceKey,
		AnonKey:              *anonKey,
		AllowAnonymousStudio: true,
	})

	if *seedDemo && len(db.ListTables()) == 0 {
		if err := seedDemoData(ctx, db); err != nil {
			logger.Warn("demo seed skipped/failed", "err", err)
		}
	}

	srv := api.NewServer(db, tr, storeSvc, rtHub, authn, studio.Handler())
	httpServer := &http.Server{
		Addr:              *addr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 15 * time.Second,
	}

	go func() {
		<-ctx.Done()
		logger.Info("shutting down TGDB gracefully...")
		shutCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_ = httpServer.Shutdown(shutCtx)
		if err := db.Close(shutCtx); err != nil {
			logger.Error("engine close/checkpoint failed", "err", err)
		}
	}()

	stats := db.Stats()
	fmt.Printf("\n")
	fmt.Printf("  ╔══════════════════════════════════════════════════════════╗\n")
	fmt.Printf("  ║              TGDB — Telegram as a Database              ║\n")
	fmt.Printf("  ╠══════════════════════════════════════════════════════════╣\n")
	fmt.Printf("  ║  API & Studio : http://localhost%-24s ║\n", *addr)
	fmt.Printf("  ║  Studio UI    : http://localhost%-24s ║\n", *addr+"/studio/")
	fmt.Printf("  ║  Transport    : %-40s ║\n", fmt.Sprintf("%s (%d bots)", stats.TransportName, len(stats.Bots)))
	fmt.Printf("  ║  Epoch / Ckpt : epoch=%d seq=%d tables=%-18d ║\n", stats.Epoch, stats.CheckpointSeq, len(stats.Tables))
	fmt.Printf("  ╠══════════════════════════════════════════════════════════╣\n")
	fmt.Printf("  ║  service_role : %-40s ║\n", *serviceKey)
	fmt.Printf("  ║  anon key     : %-40s ║\n", *anonKey)
	fmt.Printf("  ╚══════════════════════════════════════════════════════════╝\n\n")

	if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Error("HTTP server error", "err", err)
		os.Exit(1)
	}
}

func seedDemoData(ctx context.Context, db types.Engine) error {
	_, err := db.CreateTable(ctx, types.TableSchema{
		Name:   "users",
		Strict: true,
		ACL:    types.TableACL{PublicRead: true, PublicWrite: false},
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColSerial, PrimaryKey: true},
			{Name: "email", Type: types.ColString, NotNull: true, Unique: true},
			{Name: "name", Type: types.ColString, NotNull: true},
			{Name: "role", Type: types.ColString, Default: "member", Index: true},
			{Name: "age", Type: types.ColInt, Index: true, Default: 20},
			{Name: "created_at", Type: types.ColTimestamp, Default: "now"},
		},
	})
	if err != nil {
		return err
	}
	_, err = db.Insert(ctx, "users", []map[string]any{
		{"email": "febrian@tgdb.dev", "name": "Febrian", "role": "admin", "age": 24},
		{"email": "alice@tgdb.dev", "name": "Alice", "role": "member", "age": 28},
		{"email": "bob@tgdb.dev", "name": "Bob", "role": "member", "age": 19},
	}, types.WriteOpts{Durability: types.DurabilitySync})
	return err
}

func splitCSV(s string) []string {
	var out []string
	for _, part := range strings.Split(s, ",") {
		p := strings.TrimSpace(part)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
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
		key := strings.TrimSpace(line[:eq])
		val := strings.TrimSpace(line[eq+1:])
		if len(val) >= 2 && ((val[0] == '"' && val[len(val)-1] == '"') || (val[0] == '\'' && val[len(val)-1] == '\'')) {
			val = val[1 : len(val)-1]
		}
		if _, exists := os.LookupEnv(key); !exists {
			_ = os.Setenv(key, val)
		}
	}
	return sc.Err()
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envBool(key string, def bool) bool {
	if v := os.Getenv(key); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			return b
		}
	}
	return def
}

func envInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func envInt64(key string, def int64) int64 {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			return n
		}
	}
	return def
}

func envDuration(key string, def time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return def
}
