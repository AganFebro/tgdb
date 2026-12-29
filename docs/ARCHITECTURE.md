# TGDB Architecture Specification (v1.1 — Production Hardened)

**TGDB** ("Supagram") is a standalone, single-binary **Supabase-like Database Server** written in **Go**, backed by a **Telegram Supergroup (with Forum Topics)** and a **multi-bot worker pool**. It is engineered for **zero local SSD/HDD wear** (pure RAM working set + RAM-only LRU blob cache, with Telegram as the durable cloud store).

---

## 1. Storage Mapping (Telegram Primitives → Database Primitives)

| Database Concept | Telegram Primitive | Notes |
| --- | --- | --- |
| **Database** | Private Supergroup (Topics ON) | 1 Supergroup = 1 Database |
| **Table** | Forum Topic (`#users`, `#products`, ...) | Auto-created via `createForumTopic` |
| **System Metadata** | `#_sys` Topic | Pinned Root Manifest, `<= 15 MB` gzipped (optionally encrypted) shards, `wal_v1` & `tx_v1` logs |
| **Schema Registry** | `#_schema` Topic | Table schema messages + schema header posted in each table topic |
| **Object Storage** | `#_storage` Topic | File blobs (`<= 15 MB` Bot API safe limit; `2 GB` with local Bot API server) |
| **Row / Document** | Message in Table Topic | JSON envelope (`<= 4096` UTF-16 code units) or `.json` document overflow |
| **Primary Key** | Typed PK (`uuid`, `serial`, `string`, `int`) | Ordered by canonical `types.Value` in CoW B-Trees (`2 < 10`, not `"10" < "2"`) |

---

## 2. Wire Format, Encryption at Rest & Atomic Transactions

### Row Envelope
```json
{
  "_t": "users",
  "_id": "1",
  "_v": 3,
  "_sv": 1,
  "_bot": 9071052437,
  "_c": 1798309200000000000,
  "_u": 1798309260000000000,
  "d": { "email": "febrian@tgdb.dev", "age": 24, "role": "admin" }
}
```
When `TGDB_ENCRYPTION_KEYS` is configured (`enc: 1`, `kid: "k2"`), `d` is omitted and replaced with `"ct": "<base64(salt||nonce||AES-256-GCM(d))>"`:
- **Per-Record HKDF DEK:** Each record derives a unique one-time 256-bit key via `HKDF-SHA256(masterKey, 16-byte random salt, "tgdb-v1:<domain>")`, eliminating GCM nonce-reuse risk even under brief split-brain.
- **AAD Binding:** Routing headers (`row_v1|table|id|v|sv|kid`, `shard_v1|table|part|dirtyVer|kid`, `blob_v1|bucket|path`, `wal_v1|epoch|txID|kid`) are authenticated as AEAD AAD to prevent cross-table/cross-row swapping.
- **Compress → Pad (64 KiB) → Encrypt for Shards:** Checkpoint shards are streamed directly into `gzip.Writer`, padded to a 64 KiB boundary (CRIME/BREACH mitigation), and encrypted before upload.
- **Zero-Downtime Key Rotation:** Supply `TGDB_ENCRYPTION_KEYS="k2:<hex>,k1:<hex>"` (first encrypts, all decrypt) and invoke `POST /admin/v1/rekey`.

### Single-Record Atomic Multi-Table Transactions (`tx_v1`)
- `POST /rest/v1/tx` stages multi-table `insert`, `update` (supporting `patch`, atomic `inc`, `expected_version`, `min_affected`/`max_affected`), and `delete` (with `RESTRICT` FKs) against CoW table copies under a microsecond lock without exposing uncommitted state to readers.
- The entire transaction commits to `#_sys` as **one single atomic `tx_v1` WAL message** (1 Telegram `PutRow` = true all-or-nothing crash recovery across tables), then merges only touched keys onto the live snapshot in Phase 3.

---

## 3. Multi-Bot Transport Layer (`internal/transport`)

All Telegram interactions sit behind `transport.Transport`:
1. **`MockTransport`**: In-memory monotonic `msg_id` simulator with fault injection (`KillBot`, `FailNextWrites`, `ClobberPin`) for deterministic `-race` tests and `--mock` mode.
2. **`telegram.BotPool`**: Multi-bot Bot API driver (1..N bots in one Supergroup) with:
   - **Bot-to-Bot Isolation Handling:** Same-bot `PinManifest`, parallel all-bot `LoadManifest` ranked by `(Epoch, Seq, MsgID)`, bounded `msgOwners` map (`msgID → ownerBotID`) for routing fetches/deletes, and multi-bot `ScanGap` with retry-on-429 and loud error propagation (never silently skips gap messages).
   - **HTTP/2 Connection Pooling & Streaming Multipart:** Separate pooled `apiClient` (`Timeout: 30s`, `ForceAttemptHTTP2: true`) and `streamClient` (`Timeout: 0`, ctx-governed for 15 MB downloads & `getUpdates` long-polls), plus `io.Pipe` streaming multipart uploads (eliminates 3× RAM buffering).
   - **Token Error Scrubbing:** Redacts `/bot<TOKEN>` from every returned transport/URL error before it can reach logs or HTTP responses.
   - **Hybrid Edit + CoW Re-home & Cross-Bot `file_id` Rescue:** In-place `editMessage*` via owner bot when healthy & same media class; transparent CoW `PutRow` + batch `deleteMessages` (`<=100` IDs/call) otherwise.
   - **Split Write vs Read Rate Limiters:** Group writes use per-bot `chatLimiter` (`~18/min`) + AIMD `groupLimiter` (additive recovery on writes only!) + per-bot `429` circuit breaker; reads (`getChat`, `getFile`) use `globalLimiter`.
   - **Leader Watcher Failover & Chat Filtering:** `WatchExternal` fails over across healthy bots, filters strictly to `Chat.ID == p.chatID`, flushes stale pre-boot updates, and surfaces both `Text` and `Caption` for >4 KB doc manifests.

---

## 4. Database Engine (`internal/engine` & `internal/schema`)

### Lock-Free Reads & B-Tree Fast Paths
- Primary rows (`PKVal -> RowRecord`) and secondary indexes (`(Value, PKVal, PK)`) live in **Copy-on-Write B-Trees (`tidwall/btree`)**.
- Readers load `atomic.Pointer[DBSnapshot]` with **zero locks** and stream responses with pooled zero-map `types.AppendRowJSON`.
- Single-column `ORDER BY ... LIMIT N` on PK or indexed columns uses `Ascend`/`Reverse` early-stop (`O(log N + K)`), `CommittedRowCount()` is `O(1)`, exact `X-Total-Count` is gated behind `Prefer: count=exact`, and scans periodically check `ctx.Err()`.

### Two-Phase Writes, Batched Async Outbox & Crash Recovery
- **Never hold `writeMu` across Telegram I/O.** Per-row `pendingRows` prevents concurrent `sync` write races; `sync` `Update` and `Delete` never expose uncommitted state or lose data on Telegram/WAL errors.
- **Bounded Batched Async Outbox:** Capped by `MaxOutboxItems` (default `2000`) & `MaxOutboxBytes` (default `16 MiB`, returning `429 ErrRateLimited` under backpressure). Background workers flush up to 40 async upserts/deletes per single `#_sys` `wal_v1` message (~40× higher durable throughput on the same rate limit).
- **Streaming Incremental Checkpoints & Fail-Stop Fencing:**
  - `SafeScanFrom` is strictly frozen at T0 (never jumps past writes that ran during shard uploads).
  - `uploadTableShards` streams directly into `gzip.Writer` without full-table RAM allocations, reusing clean shards across checkpoints and cold restarts.
  - `CheckpointOpsThreshold` triggers debounced checkpoints (`CheckpointCooldown: 5s`).
  - Pre-pin + post-pin `LoadManifest` epoch checks + `WatchExternal` immediately **self-fence** (`ErrFenced` → HTTP `503`) if a higher `Epoch` is ever detected.
  - `Close()` skips per-row outbox drain and checkpoints directly so shutdown finishes within deadline.
  - `replayGapMessages` replays envelopes, `wal_v1`, and `tx_v1` strictly in **ascending `MsgID` order** (handles delete + re-insert accurately).

---

## 5. Zero-Disk-Wear Blob Cache, Security & Observability

- **RAM-Only LRU Blob Cache (`internal/storage`):** Keyed by immutable `(sha256, key_id)` (`TGDB_BLOB_CACHE_MB=64`, `<= 2 MiB` single-item admission cap), with built-in `singleflight` miss deduplication, concurrent upload semaphore (`8`), and O(1) `HeadObject` for early `ETag`/`304 Not Modified` (checked *after* bucket ACL).
- **Hardened Security (`internal/auth`, `internal/realtime`, `internal/api`):**
  - SHA-256 constant-time key comparison; `?apikey=` disabled by default (`TGDB_ALLOW_QUERY_APIKEY`).
  - Dynamic WebSocket subscribe ACL enforcement + origin allowlist + global/per-IP connection caps.
  - Storage uploads/deletes/bucket listing & private downloads restricted to `service_role`; strict `nosniff`, `CSP: default-src 'none'; sandbox`, and `Content-Disposition: attachment` for active types (HTML/SVG/JS/XML).
  - Strict CORS allowlist (`TGDB_CORS_ORIGINS`), bounded 4,096-IP proxy-aware rate limiter (`TGDB_RATE_LIMIT_RPS`, `TGDB_TRUSTED_PROXIES`), query/batch DoS caps (`limit <= 1000`, `in <= 500`, `POST <= 500`), Studio gating (`TGDB_DISABLE_STUDIO`), and sanitized 5xx errors with `request_id`.
- **Observability (`internal/metrics`):** `/health/live`, `/health/ready` (`503` when fenced), and Prometheus `/metrics` (`service_role`-gated or dedicated `--metrics-addr 127.0.0.1:9090`).
