# Telegram Supergroup & Multi-Bot Setup Guide

This guide walks through configuring a real Telegram Supergroup with **1 to 5 bots** for TGDB.

---

## 1. Create 1–5 Bots with `@BotFather`

1. Open [@BotFather](https://t.me/BotFather) in Telegram and run `/newbot` for each worker bot you want in your pool (e.g. `my_tgdb_1_bot`, `my_tgdb_2_bot`, `my_tgdb_3_bot`, `my_tgdb_4_bot`).
2. Save each bot's HTTP API token (`123456789:AA...`).
3. Having **2–5 bots** spreads parallel writes & uploads across multiple per-bot rate limiters and gives immediate `429 Retry-After` failover.

> **Do not commit bot tokens to git.** Keep them strictly in `.env` (git-ignored) or secret environment variables.

---

## 2. Create a Private Supergroup with Topics Enabled

1. In Telegram, create a new private **Group** (e.g., `tgdb`).
2. Open **Group Settings → Edit → Topics** and toggle **Topics ON**.
   - Enabling Topics automatically upgrades the group into a **Forum Supergroup**.
   - TGDB leaves the default **General** topic untouched and automatically creates `#_sys`, `#_schema`, `#_storage`, and one topic per table (`#users`, `#products`, etc.).

---

## 3. Add All Bots as Administrators

Add every bot from Step 1 to the group, then promote **each** bot to **Administrator** with at least these 3 permissions enabled:

- ✅ **Manage Topics** (`can_manage_topics`) — lets bots create and drop table topics
- ✅ **Delete Messages** (`can_delete_messages`) — lets bots clean up stale rows, forwards, and old shards
- ✅ **Pin Messages** (`can_pin_messages`) — lets the leader bot pin the `#_sys` checkpoint manifest

*(Being an Admin also automatically bypasses Telegram's Bot Privacy Mode.)*

---

## 4. Find Your Supergroup `TGDB_CHAT_ID`

Supergroup chat IDs are negative 13-digit numbers starting with `-100` (for example `-1001234567890`).

Quick ways to get it:
- **Telegram Web:** Open the group in Telegram Web (`web.telegram.org/a/#-1001234567890`) — the number after `#` is your `chat_id` (prepend `-100` if only the positive channel digits appear).
- **Bot `getUpdates`:** Send a test message in the group, then visit `https://api.telegram.org/bot<BOT1_TOKEN>/getUpdates` and read `message.chat.id`.

---

## 5. Configure `.env` & Launch

```bash
cp .env.example .env
```

Edit `.env`:
```env
TGDB_ADDR=:8080
TGDB_MOCK=false
TGDB_SEED=false
TGDB_BOT_TOKENS=BOT1_TOKEN,BOT2_TOKEN,BOT3_TOKEN,BOT4_TOKEN
TGDB_CHAT_ID=-1001234567890
TGDB_SERVICE_KEY=tgdb_service_your_random_secret
TGDB_ANON_KEY=tgdb_anon_your_random_public_key
TGDB_CHECKPOINT_INTERVAL=30s
```

Run TGDB:
```bash
go build -o tgdb ./cmd/tgdb
./tgdb
```

On first boot, TGDB automatically creates `#_sys`, `#_schema`, and `#_storage` and pins the initial `tgdb_ckpt_v1` manifest.

---

## 6. Operational Notes & Troubleshooting

### Rate Limits & Throughput
- Standard Bot API allows roughly `~20 msgs/min` per bot per group (`~30 msgs/sec` globally).
- TGDB paces group writes at `18 msgs/min` per bot (burst 5) with an AIMD supergroup governor and automatic `429` circuit breaking, while serving all `SELECT` reads lock-free from RAM in microseconds.
- For bulk inserts, pass header `X-TGDB-Durability: async` to acknowledge immediately and flush in the background.

### Unlocking 2 GB Blobs (Self-Hosted Local Bot API Server)
Standard `api.telegram.org` caps `getFile` downloads at **20 MB** (TGDB caps uploads at **15 MB** safely underneath).  
If you want up to **2 GB** files, run Telegram's official open-source [`telegram-bot-api`](https://github.com/tdlib/telegram-bot-api) server locally and point TGDB to it:
```env
TGDB_BOT_API_URL=http://localhost:8081
```

### Recovering from an Accidental Pin Clobber
`getChat().pinned_message` returns only the single newest pinned message across the entire supergroup. If a human pins a random message while TGDB is offline, TGDB **refuses to boot** (`ErrCheckpointPinClobbered`) rather than initializing empty.

To recover:
1. Find the latest `tgdb_ckpt_v1` message ID in `#_sys` (or re-pin it in Telegram), OR
2. Boot once with the explicit manifest message ID:
   ```bash
   ./tgdb --checkpoint-msg-id <MANIFEST_MSG_ID>
   ```
TGDB will hydrate from that manifest, replay `ScanGap`, and re-pin a fresh manifest automatically.
