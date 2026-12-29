# TGDB HTTP, Storage, Transactions & Realtime API Reference

Base URL defaults to `http://localhost:8080`. All JSON responses use `Content-Type: application/json`, and error payloads follow:

```json
{
  "error": "human-readable message",
  "code": "conflict"
}
```
5xx internal errors are always sanitized and include a `request_id` for server log correlation (raw transport/bot tokens are never returned).

---

## 1. Authentication

Pass your API key using:
- `Authorization: Bearer <key>`
- `apikey: <key>`
- `?apikey=<key>` — **disabled by default** in production; enable explicitly via `TGDB_ALLOW_QUERY_APIKEY=true` (auto-enabled in `--mock` mode) for browser `EventSource` SSE clients.

| Role | Key Env Var | Permissions |
| --- | --- | --- |
| `service_role` | `TGDB_SERVICE_KEY` | Full access to `/admin/v1/*`, `/rest/v1/*`, `/storage/v1/*`, `/realtime/v1/*`, `/metrics` |
| `anon` | `TGDB_ANON_KEY` | `/rest/v1/{table}` governed by each table's `acl.public_read` / `acl.public_write`; public storage bucket reads; realtime subscriptions on public-read tables only |

Unauthenticated endpoints: `GET /health`, `GET /health/live`, `GET /health/ready`, `GET /` (redirects to `/studio/`), `GET /studio/*` (unless `TGDB_DISABLE_STUDIO=true`), and `GET /storage/v1/object/{bucket}/{path}` when the bucket has `public: true`.

---

## 2. Health, Metrics & Admin DDL (`/admin/v1/*`)

### Health & Probes
- `GET /health` — basic status (`{"status":"ok","tables":6,"transport":"telegram-bot-pool"}`)
- `GET /health/live` — liveness probe (`200 OK`)
- `GET /health/ready` — readiness probe (`200 OK`, or **`503 Service Unavailable`** if split-brain fenced!)

### Prometheus Metrics
- `GET /metrics` — Prometheus text exposition (`0.0.4`), requires `service_role` on the main port (when `TGDB_EXPOSE_METRICS=true`), or bind unauthenticated to a loopback-only admin port via `TGDB_METRICS_ADDR=127.0.0.1:9090`.
- Exports: `tgdb_epoch`, `tgdb_checkpoint_seq`, `tgdb_fenced`, `tgdb_outbox_items`, `tgdb_outbox_bytes`, `tgdb_table_rows`, `tgdb_bot_healthy`, `tgdb_bot_requests_total`, `tgdb_bot_rate_limit_hits_total`, `tgdb_blob_cache_hits_total`, `tgdb_blob_cache_misses_total`, `tgdb_blob_cache_bytes`, `tgdb_http_requests_total`, `tgdb_http_request_duration_ms_{sum,count}`.

### Admin DDL & Ops (Requires `service_role`)
- `GET /admin/v1/tables` — list all table schemas
- `POST /admin/v1/tables` — create table (auto-creates Telegram Forum Topic + DDL checkpoint)
- `GET /admin/v1/tables/{name}` — get single table schema
- `PATCH /admin/v1/tables/{name}` — alter table (`add_columns`, `drop_columns`, `strict`, `acl`)
- `DELETE /admin/v1/tables/{name}` — drop table & delete Forum Topic (`_storage_buckets` / `_storage_objects` protected)
- `POST /admin/v1/checkpoint` — trigger immediate incremental sharded checkpoint
- `POST /admin/v1/rekey` — mark all tables dirty and re-encrypt all shards under `TGDB_ENCRYPTION_KEYS`'s primary key ID
- `GET /admin/v1/stats` — engine, encryption, outbox, table, and bot pool telemetry

---

## 3. PostgREST-Style Data API (`/rest/v1/{table}`)

### `GET /rest/v1/{table}`
Queries rows lock-free from the in-memory CoW B-Tree snapshot via zero-map streaming JSON serialization.

- **Filters:** `<col>=<op>.<value>` (`eq`, `neq`, `gt`, `gte`, `lt`, `lte`, `like`, `ilike`, `in.(a,b,c)` [max 500 values], `is.null|true|false`)
- **Projection:** `select=id,email,name`
- **Sorting:** `order=price_cents.desc,id.asc` (single-column indexed/PK `ORDER BY ... LIMIT N` uses O(log N + K) B-Tree early-stop)
- **Pagination:** `limit=N` (default `100`, max `1000`), `offset=M`
- **Exact Count:** Pass header `Prefer: count=exact` (or `?count=exact`) to compute and return `X-Total-Count` and `Content-Range`.

### `POST /rest/v1/{table}`
Inserts 1 JSON object or an array of up to **500 rows**. Returns `201 Created`.
- `X-TGDB-Durability: sync` (default) or `async` (returns in `<0.2ms`, batched into `#_sys` `wal_v1`)
- `Prefer: return=representation` (default) or `return=minimal`

### `PATCH /rest/v1/{table}?<filters>`
Updates matching rows (requires at least one filter unless `?all=true`).
- `If-Match: <ver>` or `X-TGDB-Version: <ver>` — optimistic concurrency lock (`409` on mismatch)
- `X-TGDB-Durability: sync | async`

### `DELETE /rest/v1/{table}?<filters>`
Deletes matching rows (enforces `RESTRICT` foreign keys; requires filter unless `?all=true`).

---

## 4. Atomic Multi-Table Transactions (`POST /rest/v1/tx`)

Executes up to **50 operations** atomically across multiple tables and commits them in **one single `tx_v1` message** to `#_sys` (true all-or-nothing durability on crash). Requires write permission on every referenced table.

```json
{
  "ops": [
    {
      "op": "update",
      "table": "users",
      "filters": [
        { "column": "id", "op": "eq", "value": 2 },
        { "column": "balance_cents", "op": "gte", "value": 2400 }
      ],
      "inc": { "balance_cents": -2400 },
      "min_affected": 1
    },
    {
      "op": "update",
      "table": "products",
      "filters": [
        { "column": "id", "op": "eq", "value": 3 },
        { "column": "stock", "op": "gte", "value": 1 }
      ],
      "inc": { "stock": -1 },
      "min_affected": 1
    },
    {
      "op": "insert",
      "table": "orders",
      "rows": [{ "buyer_id": 2, "product_id": 3, "quantity": 1, "total_cents": 2400 }]
    }
  ]
}
```

If any constraint, `min_affected`/`max_affected`, `expected_version`, or FK check fails, **zero** operations are applied (`409 Conflict`).

---

## 5. Object Storage (`/storage/v1/*`)

Blobs are stored in `#_storage` (and encrypted with AES-256-GCM when `TGDB_ENCRYPTION_KEYS` is enabled), accelerated by a **RAM-only LRU cache** (`TGDB_BLOB_CACHE_MB=64`) with `singleflight` miss deduplication and early `ETag`/`304 Not Modified`.

- `GET /storage/v1/bucket` — list buckets (**`service_role`**)
- `POST /storage/v1/bucket` — create bucket (**`service_role`**): `{"name":"avatars","public":true}`
- `DELETE /storage/v1/bucket/{bucket}` — delete empty bucket (**`service_role`**)
- `GET /storage/v1/object/list/{bucket}?prefix=...` — list objects (public if `bucket.public`, else **`service_role`**)
- `POST/PUT /storage/v1/object/{bucket}/{path...}` — upload raw body or multipart `file` (**`service_role`**)
- `GET /storage/v1/object/{bucket}/{path...}` — download/stream object (public if `bucket.public`, else **`service_role`**). Sets `ETag`, `X-Content-Type-Options: nosniff`, `Content-Security-Policy: default-src 'none'; sandbox`, and `Content-Disposition: attachment` for HTML/SVG/JS/XML. Supports `If-None-Match` → `304 Not Modified`.
- `DELETE /storage/v1/object/{bucket}/{path...}` — delete object (**`service_role`**)

---

## 6. Realtime Subscriptions (`/realtime/v1/*`)

- **SSE:** `GET /realtime/v1/sse?table=orders` (auth via `Authorization`/`apikey` header, or `?apikey=` if `TGDB_ALLOW_QUERY_APIKEY=true`).
- **WebSocket:** `GET /realtime/v1/ws?table=orders` — dynamic subscribe frames (`{"action":"subscribe","table":"..."}`) are strictly re-authorized against the caller's role & table ACL (`anon` cannot subscribe to `"*"` or private tables!). Enforces `Origin` allowlist and connection caps (`429`).

---

## 7. HTTP Status Mapping

| Status | Meaning |
| --- | --- |
| `304` | Storage object unchanged (`If-None-Match` matches `ETag`) |
| `400` | Validation error or query/batch limit exceeded |
| `401` | Missing or invalid API key |
| `403` | Insufficient role, table ACL, private bucket, or disallowed CORS/WS origin |
| `404` | Table, row, bucket, object, or disabled Studio not found |
| `409` | PK/`UNIQUE` conflict, FK `RESTRICT`, `_v` mismatch, or `tx` guard failure |
| `413` | Row, tx, or blob exceeds size limit |
| `429` | Per-IP HTTP rate limit, WS/SSE connection cap, async outbox backpressure, or Telegram `429` |
| `503` | Instance self-fenced due to higher split-brain `Epoch` (`ErrFenced`) |
