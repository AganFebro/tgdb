# TGDB Architecture Specification (v1)

**TGDB** ("Supagram") is a standalone, single-binary **Supabase-like Database Server** written in **Go** that uses a **Telegram Supergroup (with Forum Topics)** as its durable storage layer.

---

## 1. Storage Mapping (Telegram Primitives → Database Primitives)

| Database Concept | Telegram Primitive | Notes |
| --- | --- | --- |
| **Database** | Private Supergroup (Topics ON) | 1 Supergroup = 1 Database |
| **Table** | Forum Topic (`#users`, `#products`, ...) | Auto-created via `createForumTopic` |
| **System Metadata** | `#_sys` Topic | Pinned Root Manifest, per-table checkpoint shards, compact delta WAL |
| **Schema Registry** | `#_schema` Topic | Table schema messages + schema header posted in each table topic |
| **Object Storage** | `#_storage` Topic | File blobs (`<= 15 MB` Bot API safe limit; `2 GB` with local Bot API / future MTProto) |
| **Row / Document** | Message in Table Topic | JSON envelope (`<= 4096` UTF-16 code units) or `.json` document overflow |
| **Primary Key** | User PK (`uuid`, `serial`, `string`, `int`) | Mapped to `RowRef{TopicID, MsgID, BotID, FileID, IsDoc}` |

---

## 2. Wire Format & Row Envelope

Every row stored in a table topic uses a compact, self-describing JSON envelope:

```json
{
  "_t": "users",
  "_id": "1",
  "_v": 3,
  "_sv": 1,
  "_bot": 9071052437,
  "_c": 1798309200000000000,
  "_u": 1798309260000000000,
  "d": {
    "email": "febrian@tgdb.dev",
    "age": 24,
    "role": "admin"
  }
}
```

- `_t`: Table name (embedded because `forwardMessage` strips `message_thread_id`).
- `_id`: Canonical string representation of Primary Key.
- `_v`: Monotonic per-row version for optimistic concurrency control & deterministic crash recovery (highest `_v` wins, tie-broken by highest `msg_id`).
- `_sv`: Schema version used when the row was written (enables zero-downtime lazy schema evolution).
- `_bot`: Immutable Telegram numeric Bot UID (`int64` from `getMe`), **never** pool slice index.
- `_c`, `_u`: Created/updated UTC timestamps (unix nanoseconds).
- `d`: User column map, completely isolated from internal system metadata.
- **4096 UTF-16 Overflow:** If serialized payload exceeds 4,096 UTF-16 code units, `Transport` automatically uploads a `.json` document with a compact header caption `{"_t":...,"_id":...,"_v":...,"_sv":...,"_doc":true}`.

---

## 3. Multi-Bot Transport Layer (`internal/transport`)

All Telegram interactions sit behind a minimal `Transport` interface, enabling:
1. **`MockTransport`**: In-memory monotonic `msg_id` log with fault injection (`KillBot`, `FailNextWrites`, `ClobberPin`) for deterministic CI tests and `--mock` local server mode.
2. **`telegram.BotPool`**: Multi-bot Bot API driver (1 to N bots in the same Supergroup).
3. **Future `gotd/td` MTProto driver**: Drop-in replacement unlocking native `getHistory` and 2 GB files without changing the engine.

### Real-World Telegram Bot API Constraints & Protections

- **Bot-to-Bot Isolation in Supergroups:**
  - Telegram isolates bots from seeing each other's messages in supergroups across `getUpdates`, `getChat().pinned_message`, `pinChatMessage`, `forwardMessage`, and `deleteMessage`.
  - **`PinManifest`** sends and pins the manifest using the **same bot** (preferring leader `bots[0]`).
  - **`LoadManifest`** queries `getChat` across **all healthy bots in parallel** and selects the pinned manifest with the highest `message_id`.
  - **`msgOwners` Map:** `BotPool` tracks `msgID → ownerBotID` for every sent message so `FetchPayload`, `DeleteRow`, and `DeleteMessages` route directly to the owning bot (with safe fan-out for unknown historical IDs).
  - **`ScanGap`:** Probes gap message IDs across pool bots until the owning bot finds each message, short-circuiting immediately on `"can't be forwarded"` service messages, and having each bot batch-delete its own forwarded copies.
- **Hybrid In-Place Edit + Copy-on-Write (CoW) Re-home:**
  - `UpdateRow` calls `editMessageText` / `editMessageMedia` using the row's owning `BotID` when healthy and staying in the same storage class (text vs doc).
  - If the owner bot is dead/revoked/quarantined OR the row crosses the 4,096 UTF-16 text↔document boundary, `UpdateRow` transparently sends a fresh message via any healthy bot (`rehomed = true`) and schedules the old `msg_id` for Bot API 7.0 batch `deleteMessages` (up to 100 IDs per call).
- **Cross-Bot `file_id` Rescue:**
  - Bot API `file_id`s are scoped to the uploading bot. `DownloadBlob` tries `ownerBot.getFile(fileID)` first; if `ownerBot` is unavailable, a healthy bot rescues the blob via `forwardMessage` → `getFile` → `deleteMessage`.
- **Two-Tier Rate Governor (Write vs Read Separation):**
  - **Group writes** pass through a per-bot `chatLimiter` (`~18 msg/min`, burst `5`) + supergroup-wide adaptive AIMD `groupLimiter` (halves rate if `>= 2` bots hit `429` within 10s) + per-bot `429 Retry-After` circuit breaker.
  - **Read-only / probe calls** (`getChat`, `getFile`, `ScanGap` probes) use `waitReadLimiter` (`globalLimiter`, `~25/sec`) so cold boots complete in seconds instead of being throttled by the `18/min` group-send budget.
- **Global Pin-Clobber Guard & Epoch Split-Brain Fence:**
  - `getChat().pinned_message` returns only the single newest pin in the entire supergroup.
  - The `#_sys` Root Manifest carries magic `"_tgdb": "tgdb_ckpt_v1"` (auto-overflowing to a `.json` document if >4KB when many tables exist).
  - On cold start, if a pinned message exists without `tgdb_ckpt_v1`, TGDB fails closed (`ErrCheckpointPinClobbered`) unless `--checkpoint-msg-id` is provided.
  - At runtime, the leader bot flushes stale pre-boot `getUpdates` (`offset=-1, timeout=0`) and watches for newer external `pinned_message` events (`ev.MsgID > curPin` and not a `tgdb_ckpt_v1` manifest) to auto-repin `#_sys`.
  - Manifest `Epoch` increments on every clean boot to detect accidental dual-instance runs.

---

## 4. Database Engine (`internal/engine` & `internal/schema`)

### Schema & Types
- **Core Types:** `string`, `int` (`int64`, decoded via `json.UseNumber()`), `float` (`float64`), `bool`, `uuid` (UUIDv7), `serial` (persisted high-water mark), `timestamp`, `json`.
- **Canonical Total Order (`CompareValue`):** `Null < Bool < Int/Float (numeric) < String < UUID < Time < JSON`, ensuring panic-free sorting & B-Tree indexing even in `strict: false` tables.
- **Constraints:** `primary_key`, `not_null`, `unique` (SQL NULL semantics: multiple NULLs allowed), `default` (static, `now`, `uuidv7`, `serial`), `index`, `references` (`RESTRICT` in v1).
- **Lazy Schema Evolution (`_sv`):** Adding nullable/defaulted columns or dropping columns bumps `_sv` without rewriting Telegram messages; tightening constraints (`NOT NULL` without default, adding `UNIQUE`) eagerly validates all in-memory rows before committing DDL.

### Lock-Free Reads & Copy-on-Write Snapshots
- Primary rows (`PK -> RowRecord`) and secondary indexes (`(Value, PK)`) live in **Copy-on-Write B-Trees (`tidwall/btree`)**.
- Readers load `atomic.Pointer[DBSnapshot]` with **zero locks**.
- Taking a consistent cross-table checkpoint snapshot is O(1) (`btree.Copy()` on dirty tables only), taking microseconds with zero write stalls.

### Two-Phase Writes, Fast Cold Boot & Crash Recovery
- **Never hold locks during Telegram I/O.**
  - **`sync` mode:** Microsecond lock to validate schema/`UNIQUE`/`FK`, allocate `serial`, reserve `RowPendingInsert` slot (blocks duplicate `UNIQUE` with `409` while staying invisible to readers) → release lock → Telegram I/O → microsecond relock to commit (or rollback reservation on error).
  - **`async` mode:** Pre-validate everything locally (including max row size), commit in-memory, enqueue into a **per-row ordered coalescing outbox** (collapsing rapid `PATCH`es to the same row) flushed by background workers.
- **Minimal `#_sys` Delta WAL + `ScanGap`:**
  - `INSERT` & CoW `UPDATE` (`rehomed=true`): **0 WAL messages** (directly recovered by `ScanGap`).
  - In-place `UPDATE` (`rehomed=false`): compact `{"op":"upd","t":...,"id":...,"v":...,"msg":...}` entry in `#_sys`.
  - `DELETE`: compact `{"op":"del","t":...,"id":...,"v":...,"msg":...}` entry in `#_sys` + message delete.
  - `DDL`: triggers an immediate incremental manifest checkpoint.
- **Incremental Sharded Checkpoints & Parallel Hydration (`<= 15 MB` per shard):**
  - Clean tables reuse existing `ShardRef`s both across runtime checkpoints AND across cold restarts (preserving `DirtyVer` from loaded shards so unchanged tables aren't re-uploaded on boot!).
  - Cold boot hydrates all table shards **in parallel** across goroutines.
  - Checkpoint records `safe_scan_from = min(min(in_flight_watermarks), max_committed_msg_id)` (advancing past newly uploaded shards when idle so the next boot skips scanning its own shards).

---

## 5. APIs, Auth, Realtime, Storage, Studio & Reference App

- **Auth (`internal/auth`):** Env-configured `service_role` (full DDL + DML + admin) and `anon` (DML governed by per-table `public_read` / `public_write` ACLs). Accepted via `Authorization: Bearer <key>`, `apikey: <key>`, or `?apikey=<key>` (never stored in Telegram).
- **REST, Admin, Storage, Realtime (`internal/api`, `internal/storage`, `internal/realtime`):** See [docs/API.md](API.md).
- **Embedded Web Studio (`internal/studio`):** Single-binary `go:embed` offline SPA mounted at `/studio/`.
- **Reference Application (`examples/marketplace`):** Full-stack Marketplace BFF + SPA consuming TGDB exclusively via HTTP REST & Storage APIs (`#users`, `#products`, `#orders`, `#transactions`, `avatars` & `products` buckets).
