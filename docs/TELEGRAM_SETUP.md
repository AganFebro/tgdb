# Telegram Supergroup & Multi-Bot Production Setup Guide

This guide walks through configuring a real Telegram Supergroup with **1 to 5 bots**, optional **zero-knowledge encryption at rest**, and production hardening for TGDB.

---

## 1. Create 1–5 Bots with `@BotFather`

1. Open [@BotFather](https://t.me/BotFather) in Telegram and run `/newbot` for each worker bot (e.g. 2–5 bots).
2. Save each bot's HTTP API token (`123456789:AA...`).
3. **2–5 bots** distribute parallel writes & uploads across per-bot rate limiters and provide automatic `429 Retry-After` failover.

> **Never commit bot tokens or encryption keys to git.** Keep them in `.env` (git-ignored) or a secret manager.

---

## 2. Create a Private Supergroup with Topics Enabled

1. Create a new private **Group** in Telegram.
2. Open **Group Settings → Edit → Topics** and toggle **Topics ON** (converts it into a Forum Supergroup).
3. TGDB leaves **General** untouched and automatically creates `#_sys`, `#_schema`, `#_storage`, and one topic per table.

---

## 3. Promote All Bots to Administrator

Add every bot to the group and promote each to **Administrator** with these 3 permissions:
- ✅ **Manage Topics** (`can_manage_topics`)
- ✅ **Delete Messages** (`can_delete_messages`)
- ✅ **Pin Messages** (`can_pin_messages`)

---

## 4. Find `TGDB_CHAT_ID` & Configure `.env`

Supergroup IDs start with `-100...` (find it via Telegram Web URL or `https://api.telegram.org/bot<TOKEN>/getUpdates`).

```bash
cp .env.example .env
```

Recommended production `.env`:
```env
TGDB_ADDR=:8080
TGDB_MOCK=false
TGDB_SEED=false
TGDB_BOT_TOKENS=BOT1_TOKEN,BOT2_TOKEN,BOT3_TOKEN,BOT4_TOKEN
TGDB_CHAT_ID=-1001234567890

TGDB_SERVICE_KEY=tgdb_service_<random-48-hex>
TGDB_ANON_KEY=tgdb_anon_<random-48-hex>

# Zero-knowledge HKDF + AES-256-GCM encryption at rest (generate with: openssl rand -hex 32)
TGDB_ENCRYPTION_KEYS=k1:<64-hex-chars>

# Zero-disk-wear RAM LRU blob cache
TGDB_BLOB_CACHE_MB=64

# Hardening & observability
TGDB_CORS_ORIGINS=https://your-app.example.com
TGDB_RATE_LIMIT_RPS=60
TGDB_RATE_LIMIT_BURST=120
TGDB_DISABLE_STUDIO=true
TGDB_ALLOW_QUERY_APIKEY=false
TGDB_METRICS_ADDR=127.0.0.1:9090
TGDB_CHECKPOINT_INTERVAL=30s
```

Build and run:
```bash
go build -o tgdb ./cmd/tgdb
./tgdb
```

---

## 5. Key Rotation (Zero Downtime)

1. Generate a new 32-byte key: `openssl rand -hex 32`
2. Prepend it to `TGDB_ENCRYPTION_KEYS` while keeping the old key for decryption:
   ```env
   TGDB_ENCRYPTION_KEYS=k2:<new-64-hex>,k1:<old-64-hex>
   ```
3. Restart TGDB and call `POST /admin/v1/rekey` with `service_role` to re-encrypt all table shards under `k2`.

---

## 6. Operational Notes & Recovery

- **Zero SSD/HDD Wear:** TGDB performs **0 local disk writes** — reads hit RAM CoW B-Trees, images hit the RAM LRU cache (`ETag`/`304`), normal writes can use `X-TGDB-Durability: async` (batched into `#_sys` `wal_v1`), and money-critical writes use `sync` or atomic `POST /rest/v1/tx`.
- **Single-Writer Split-Brain Fencing:** Only run **one** TGDB instance per Supergroup. If a second instance starts and bumps `Epoch`, the stale instance automatically self-fences (`503` on writes & `/health/ready`) to protect data integrity.
- **2 GB Blobs:** Standard `api.telegram.org` caps `getFile` at 20 MB (TGDB defaults to 15 MB). Point `TGDB_BOT_API_URL` at a self-hosted [`telegram-bot-api`](https://github.com/tdlib/telegram-bot-api) server to unlock 2 GB files.
- **Pin-Clobber Recovery:** If a human pins an unrelated message while TGDB is offline, TGDB fails closed (`ErrCheckpointPinClobbered`). Recover by passing `--checkpoint-msg-id <MANIFEST_MSG_ID>`.
