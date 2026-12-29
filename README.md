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

- **Zero Local SSD/HDD Wear:** 0 bytes/day written to local disk — lock-free RAM CoW B-Trees, pooled zero-map `AppendRowJSON`, and a **RAM-only LRU blob cache** (`ETag`/`304` + `singleflight`) serve reads & images in **sub-millisecond** latency while Telegram acts as the durable cloud store.
- **Multi-Bot Worker Pool (1..N Bots):** Parallel writes across multiple bots in one Supergroup with HTTP/2 connection pooling, streaming multipart uploads, per-bot token buckets, AIMD write governor, `429` circuit breaker, token error scrubbing, Hybrid Edit + CoW Re-home, and cross-bot `file_id` rescue.
- **Zero-Knowledge Encryption at Rest:** Optional `TGDB_ENCRYPTION_KEYS` key ring using per-record random-salt **HKDF + AES-256-GCM** (AAD-bound headers, 64 KiB-padded gzipped shards, encrypted `#_storage` blobs, and `POST /admin/v1/rekey` rotation).
- **Atomic Multi-Table Transactions (`POST /rest/v1/tx`):** Commits multi-table `insert`/`update` (with atomic `inc` & guards)/`delete` as **one single `tx_v1` WAL message** in `#_sys` for true all-or-nothing crash recovery.
- **Real Schema & Fast Query Engine:** 8 typed columns (`string`, int64-safe `int`, `float`, `bool`, `uuid` UUIDv7, `serial`, `timestamp`, `json`), numeric/typed PK B-Tree ordering, `ORDER BY ... LIMIT N` B-Tree early-stop, `UNIQUE` (SQL NULL semantics), `REFERENCES` (`RESTRICT`), lazy `_sv` schema evolution, and batched `#_sys` `wal_v1` async outbox with `429` backpressure.
- **Production Hardening & Observability:** Fail-stop split-brain `Epoch` fencing, WS dynamic-subscribe ACLs, strict `nosniff` + sandbox CSP on storage downloads, strict CORS allowlist, bounded proxy-aware IP rate limiter, `/health/live`, `/health/ready`, Prometheus `/metrics`, and embedded **Web Studio UI** at `/studio/`.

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
│   ├── types/                 # Canonical Value, AppendRowJSON, Envelope, RowRef, TableSchema, Tx, Engine iface
│   ├── crypto/                # HKDF + AES-256-GCM key ring, 64 KiB shard padding & key rotation
│   ├── schema/                # Schema validation, coercion, defaults, lazy _sv projection
│   ├── engine/                # CoW B-Tree snapshots, typed PKs, tx_v1 atomic tx, batched WAL, sharded checkpointer
│   ├── transport/             # Transport interface + fault-injectable MockTransport
│   │   └── telegram/          # Multi-bot BotPool, HTTP/2 pooling, streaming multipart, token scrubbing, ScanGap
│   ├── auth/                  # SHA-256 constant-time service_role / anon key auth & table ACLs
│   ├── realtime/              # SSE & WebSocket pub/sub hub (dynamic ACL + origin + conn caps)
│   ├── storage/               # /storage/v1 buckets & blobs + RAM LRU cache + singleflight + encryption
│   ├── metrics/               # Zero-dep Prometheus /metrics exporter
│   ├── api/                   # PostgREST /rest/v1, /rest/v1/tx, /admin/v1, /storage/v1, /realtime/v1, rate limiter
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
