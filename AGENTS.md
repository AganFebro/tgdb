# AGENTS.md — Contributor & AI Agent Guide for TGDB

This file documents the architecture boundaries, critical invariants, and verification workflows for anyone (human or AI agent) working in the `tgdb` repository.

---

## 1. Repository & Package Boundaries

- `internal/types/` — Shared data model and interfaces (`Value`, `AppendRowJSON`, `CompareValue`, `TableSchema`, `RowRef`, `Envelope`, `QueryPlan`, `TxRequest`, `Engine` interface, sentinel `Err*` errors). Must stay dependency-light (stdlib only) so every package can import it without cycles.
- `internal/crypto/` — HKDF-SHA256 + AES-256-GCM key ring (`KeyRing`), per-record random salts, AAD binding, and 64 KiB shard padding.
- `internal/schema/` — Schema validation, type coercion (`json.UseNumber()` int64 preservation), defaults (`now`, `uuidv7`, `serial`), lazy `_sv` projection, and `ALTER TABLE` patch diffing.
- `internal/transport/` — Storage `Transport` interface and deterministic `MockTransport` (with fault injection: `KillBot`, `FailNextWrites`, `ClobberPin`).
- `internal/transport/telegram/` — Production multi-bot Telegram Bot API driver (`BotPool`, `botClient`). All Telegram HTTP quirks, token scrubbing, and streaming multipart stay isolated here.
- `internal/engine/` — Core CoW B-Tree database (`DB`), typed PK ordering, secondary indexes, B-Tree early-stop planner, two-phase sync/async writers, bounded batched `#_sys` WAL outbox, atomic `tx_v1` transactions (`tx.go`), streaming sharded checkpointer, fail-stop Epoch fencing, and `MsgID`-ordered `ScanGap` recovery. **Zero direct Telegram HTTP dependencies** — always code against `transport.Transport`.
- `internal/auth/` — SHA-256 constant-time `service_role` / `anon` key verification and table ACL helpers.
- `internal/realtime/` — SSE and WebSocket (`gorilla/websocket`) hub with dynamic subscribe ACL callback, origin checks, and global/per-IP connection caps.
- `internal/storage/` — `/storage/v1` buckets and objects backed by `#_storage` blobs, RAM-only LRU cache (`cache.go`) + `singleflight`, optional blob encryption, and upload concurrency semaphore.
- `internal/metrics/` — Stdlib Prometheus 0.0.4 `/metrics` exporter.
- `internal/api/` — Hardened HTTP server exposing `/rest/v1`, `/rest/v1/tx`, `/admin/v1`, `/storage/v1`, `/realtime/v1`, `/metrics`, `/health/{live,ready}`, and `/studio/` with strict CORS and bounded proxy-aware IP rate limiting.
- `internal/studio/` — Single-binary `//go:embed` offline Web Studio SPA (vanilla HTML/CSS/JS, zero Node build step).
- `cmd/tgdb/` — Server CLI entrypoint, `.env` auto-loader, graceful shutdown, and full-stack integration tests.
- `examples/marketplace/` — Full-stack Marketplace web application consuming TGDB strictly over HTTP (`/admin/v1`, `/rest/v1`, `/storage/v1`).

---

## 2. Critical Engineering Invariants (Do Not Break!)

### Database Engine (`internal/engine`)
1. **Never hold `writeMu` across Telegram network I/O.** `sync` writes use a three-phase pattern (microsecond lock to validate & reserve `RowPendingInsert` → unlock during `Transport` call → microsecond relock to commit or roll back).
2. **Never call `BTreeG.Set` or `BTreeG.Delete` inside `BTreeG.Scan` on the same `tidwall/btree` instance.** `Scan` holds the tree's internal `RLock`; mutating inside the callback deadlocks immediately. Always collect items during `Scan` and mutate after `Scan` returns.
3. **Preserve clean table `DirtyVer` across restarts.** In `recoverOrBootstrap`, restore each table's `DirtyVer` from its loaded `ShardRef` and only bump `DirtyVer` for tables actually mutated during `ScanGap` replay. Otherwise every restart redundantly re-uploads every table shard.
4. **Never lose `int64` precision.** Always decode user JSON payloads with `json.Decoder.UseNumber()` (see `types.DecodeJSONMap`).
5. **Freeze `SafeScanFrom` at T0 & replay in ascending `MsgID` order.** In `CheckpointNow`, freeze `SafeScanFrom` at T0 before uploading shards so concurrent writes are never skipped, and replay `ScanGap` envelopes/`wal_v1`/`tx_v1` in ascending `MsgID` order so delete+re-insert sequences never lose rows.
6. **Never leak tokens or bypass dynamic WS/Storage ACLs.** Always scrub `/bot[^/]+/` tokens in `botClient`, pass `authorizeTable` to `ServeWS`, require `RoleService` on storage writes/deletes/private reads, and set `nosniff` + sandbox CSP on all blob downloads.

### Telegram Bot API (`internal/transport/telegram`)
1. **Bot-to-Bot Isolation in Supergroups:** Telegram hides Bot A's messages from Bot B across `getUpdates`, `getChat().pinned_message`, `pinChatMessage`, `forwardMessage`, and `deleteMessage`.
   - `PinManifest` MUST send and pin with the **same bot**.
   - `LoadManifest` MUST query `getChat` across **all healthy bots** in parallel and pick the highest `message_id`.
   - `BotPool` tracks `msgID → ownerBotID` (`msgOwners`) to route fetches/deletes to the owning bot and fans out deletes for unknown historical IDs.
   - `ScanGap` probes across pool bots until the owning bot finds the message, and short-circuits immediately on `"can't be forwarded"` (service messages).
2. **Immutable Bot Identity:** Always key `_bot` / `RowRef.BotID` by Telegram's numeric bot UID (`int64` from `getMe`), never by pool slice index.
3. **Bot-Scoped `file_id`s & 20 MB `getFile` Cap:** Bot API `file_id`s are private to the uploading bot, and `getFile` hard-caps downloads at 20 MB (even though `sendDocument` accepts 50 MB). Keep checkpoint shards and default `MaxBlobBytes` at `<= 15 MB`.
4. **4,096 UTF-16 Text Limit & Immutable Media Class:** Count text length in UTF-16 code units (`transport.UTF16Len`). Telegram forbids converting text ↔ document via `editMessage*`; `UpdateRow` must CoW re-home when crossing the boundary or when the owning bot is unavailable.
5. **Separate Read vs Group-Write Rate Limiters:** Use `waitReadLimiter` (`globalLimiter`) for read-only/probe calls (`getChat`, `getFile`, `ScanGap` probes), reserving `chatLimiter` (`~18/min` per bot) for actual group writes.
6. **External Pin Watcher Safety:** Always flush stale pre-boot `getUpdates` (`offset=-1, timeout=0`) and ignore pin events where `ev.MsgID <= curPin` or the text contains `tgdb_ckpt_v1` to avoid self-repin loops.

---

## 3. Security & Secret Hygiene

- **Never commit `.env`, `.env.local`, `putingitignore.txt`, bot tokens, or live `TGDB_SERVICE_KEY` values.**
- **Never store plaintext API keys inside Telegram messages** (chat members can read the supergroup).
- Always run a secret check on `git diff --cached` before committing.

---

## 4. Build & Verification Commands

```bash
# Static analysis + full race-detector test suite (uses MockTransport & httptest — zero live Telegram calls)
go vet ./...
go test -race ./...

# Build binaries
go build -o tgdb ./cmd/tgdb
go build -o marketplace ./examples/marketplace

# Quick local smoke run without Telegram tokens
./tgdb --mock --seed --service-key dev_service --anon-key dev_anon
```

When changing `internal/engine` or `internal/transport/telegram`, always verify:
- `TestCrashRecoveryGapReplayAndSerialHighWater`
- `TestDeadOwnerBotCoWRehomeAndLargeDocOverflow`
- `TestSyncInsertRollbackAndPinClobberGuard`
- `TestBotPoolFailoverCoWOverflowAndCrossBotRescue`
- `TestEndToEndFullStackAndColdRestart`
- `TestMarketplaceFullFlowOverTGDB`
