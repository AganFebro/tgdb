# TGDB — Telegram as a Database ("Supagram")

A single-binary, **Supabase-like Database Server** written in **Go**, backed by a **Telegram Supergroup (with Forum Topics)** and a **multi-bot worker pool**.

> Every table is a Forum Topic, every row is a real JSON message you can browse in Telegram, and TGDB layers a real schema engine, lock-free Copy-on-Write B-Tree indexes, PostgREST-style REST API, Realtime SSE/WebSockets, Object Storage buckets, and an embedded dark-mode Web Studio UI on top.

---

## Architecture at a Glance

| Database Concept | Telegram Primitive |
| --- | --- |
| **Database** | Private Supergroup (Forum Topics ON) |
| **Table** | Forum Topic (`#users`, `#products`, `#orders`, ...) |
| **Row / Document** | JSON Message in Table Topic (auto-overflows `>4096` UTF-16 chars to `.json` doc) |
| **System Metadata** | `#_sys` (Pinned Root Manifest, `<=15 MB` gzipped shards, compact delta WAL) |
| **Schema Registry** | `#_schema` + table header in each topic |
| **Object Storage** | `#_storage` (files up to 15 MB via standard Bot API, or 2 GB via local Bot API server) |

### Key Capabilities

- **Multi-Bot Worker Pool (1..N Bots):** Parallel writes across multiple bots in the same Supergroup with per-bot token buckets, supergroup AIMD governor, `429 Retry-After` circuit breaker, immutable numeric `BotID` ownership, Hybrid In-Place Edit + Copy-on-Write Re-home, and cross-bot `file_id` rescue.
- **Telegram Bot-to-Bot Isolation Aware:** Handles Telegram's supergroup bot isolation natively (same-bot `PinManifest`, parallel all-bot `LoadManifest`, `msgID → ownerBotID` routing for reads/deletes, and multi-bot `ScanGap` with service-message short-circuiting).
- **Real Schema & Query Engine:** 8 typed columns (`string`, `int` with full int64 precision, `float`, `bool`, `uuid` UUIDv7, `serial`, `timestamp`, `json`), `strict` vs schemaless tables, `primary_key`, `not_null`, `unique` (SQL NULL semantics), `default`, `index`, `references` (`RESTRICT`), and lazy `_sv` schema evolution.
- **Lock-Free Reads & Fast Cold Boot:** Copy-on-Write `tidwall/btree` snapshots for lock-free `SELECT`s, incremental per-table gzipped shards (reusing clean shards across restarts), `#_sys` delta WAL + `ScanGap` crash recovery, epoch split-brain fence, and pin-clobber guard.
- **Supabase-Style APIs & Embedded Studio:**
  - PostgREST-compatible `/rest/v1/{table}` (`eq, neq, gt, gte, lt, lte, like, ilike, in, is`, `select`, `order`, `limit`, `offset`, `sync|async` durability, `If-Match` optimistic locking)
  - Admin DDL & Ops (`/admin/v1/tables`, `/admin/v1/checkpoint`, `/admin/v1/stats`, `/health`)
  - Realtime streaming (`/realtime/v1/sse` & `/realtime/v1/ws`)
  - Object Storage buckets (`/storage/v1/bucket`, `/storage/v1/object/{bucket}/{path}`)
  - Single-binary offline **Web Studio UI** at `/studio/`

---

## Documentation

- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) — Engine internals, CoW B-Tree snapshots, checkpointing, crash recovery, and Telegram Bot API constraints.
- [docs/API.md](docs/API.md) — Complete HTTP/SSE/WebSocket reference for REST, Admin, Storage, Realtime, Auth, and error codes.
- [docs/TELEGRAM_SETUP.md](docs/TELEGRAM_SETUP.md) — Step-by-step setup for `@BotFather`, Forum Supergroups, admin permissions, scaling bots, and pin recovery.
- [AGENTS.md](AGENTS.md) — Engineering conventions, invariants, and verification commands for AI coding agents & contributors.

---

## Quick Start

### Option 1: Instant Local Playground (`--mock` Mode, Zero Telegram Setup)

```bash
go run ./cmd/tgdb --mock --seed --service-key dev_service --anon-key dev_anon
```

Open **http://localhost:8080/studio/** and paste `dev_service` as your API key.

```bash
# Query seeded users
curl -H "apikey: dev_anon" "http://localhost:8080/rest/v1/users?age=gte.20&order=age.desc"

# Insert a new row (sync mode)
curl -X POST http://localhost:8080/rest/v1/users \
  -H "Authorization: Bearer dev_service" \
  -H "Content-Type: application/json" \
  -d '{"email":"neo@tgdb.dev","name":"Neo","age":30,"role":"admin"}'

# Stream live realtime events (SSE)
curl -N "http://localhost:8080/realtime/v1/sse?table=users&apikey=dev_anon"
```

### Option 2: Live Against a Real Telegram Supergroup

1. Copy `.env.example` to `.env` and fill in `TGDB_BOT_TOKENS` (1–5 bots) and `TGDB_CHAT_ID` (`-100...`):
   ```bash
   cp .env.example .env
   ```
   See [docs/TELEGRAM_SETUP.md](docs/TELEGRAM_SETUP.md) for the required bot admin permissions (`can_manage_topics`, `can_delete_messages`, `can_pin_messages`).
2. Build and launch (`./tgdb` auto-loads `.env`):
   ```bash
   go build -o tgdb ./cmd/tgdb
   ./tgdb
   ```

---

## Included Full-Stack Example: TGDB Marketplace

[`examples/marketplace`](examples/marketplace) is a complete working e-commerce web app backed 100% by TGDB (storing `#users`, `#products`, `#orders`, `#transactions` as Telegram Forum Topics, and user avatars + product photos in Telegram `#_storage`):

- **Buyers:** Register & log in with email + password (no email verification), upload profile avatars, deposit wallet balance (`$0.00` initial balance enforced with `402 Payment Required` before checkout), purchase items, and inspect order/transaction ledgers.
- **Admin Seller:** List/publish products with photos, restock, archive/delete inventory, monitor orders, and view live multi-bot TGDB pool health (`admin@tgdb.market` / `admin123`).

### Run TGDB + Marketplace Together

```bash
go build -o tgdb ./cmd/tgdb
go build -o marketplace ./examples/marketplace
./scripts/dev-marketplace.sh
```

- **Marketplace UI:** http://localhost:3000
- **TGDB Studio UI:** http://localhost:8080/studio/

---

## Project Layout

```text
tgdb/
├── cmd/tgdb/                  # TGDB server CLI, .env auto-loader, end-to-end tests
├── docs/                      # ARCHITECTURE.md, API.md, TELEGRAM_SETUP.md
├── examples/marketplace/      # Full-stack Marketplace web app powered by TGDB
├── internal/
│   ├── types/                 # Canonical Value, Envelope, RowRef, TableSchema, Query AST, Engine iface
│   ├── schema/                # Schema validation, coercion, defaults, lazy _sv projection
│   ├── engine/                # CoW B-Tree snapshots, indexes, query planner, WAL, sharded checkpointer
│   ├── transport/             # Transport interface + fault-injectable MockTransport
│   │   └── telegram/          # Multi-bot BotPool, rate governor, Hybrid Edit/CoW, ScanGap, pin watcher
│   ├── auth/                  # Constant-time service_role / anon key auth & table ACLs
│   ├── realtime/              # SSE & WebSocket pub/sub hub
│   ├── storage/               # /storage/v1 buckets & blobs backed by #_storage
│   ├── api/                   # PostgREST /rest/v1, /admin/v1, /storage/v1, /realtime/v1 HTTP server
│   └── studio/                # go:embed offline dark-mode Web Studio SPA
└── scripts/dev-marketplace.sh # Convenience runner for TGDB + Marketplace
```

## Build & Test

```bash
go vet ./...
go test -race ./...
go build -o tgdb ./cmd/tgdb
go build -o marketplace ./examples/marketplace
```
