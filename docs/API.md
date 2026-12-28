# TGDB HTTP, Storage & Realtime API Reference

Base URL defaults to `http://localhost:8080`. All JSON responses use `Content-Type: application/json`, and error payloads follow:

```json
{
  "error": "human-readable message",
  "code": "conflict"
}
```

---

## 1. Authentication

Pass your API key using any of:
- `Authorization: Bearer <key>`
- `apikey: <key>`
- `?apikey=<key>` (for SSE / WebSocket clients that cannot set headers)

| Role | Key Env Var | Permissions |
| --- | --- | --- |
| `service_role` | `TGDB_SERVICE_KEY` | Full access to `/admin/v1/*`, `/rest/v1/*`, `/storage/v1/*`, `/realtime/v1/*` |
| `anon` | `TGDB_ANON_KEY` | `/rest/v1/{table}` governed by each table's `acl.public_read` / `acl.public_write`; public storage reads; realtime subscriptions |

Unauthenticated endpoints: `GET /health`, `GET /` (redirects to `/studio/`), `GET /studio/*`, and `GET /storage/v1/object/{bucket}/{path}` when the bucket has `public: true`.

---

## 2. Health & Admin DDL (`/admin/v1/*`)

All `/admin/v1/*` routes require `service_role`.

### `GET /health`
Returns server health without authentication:
```json
{"status":"ok","tables":6,"transport":"telegram-bot-pool"}
```

### `GET /admin/v1/tables`
Lists all `TableSchema` definitions.

### `POST /admin/v1/tables`
Creates a new table (auto-creates a Forum Topic in Telegram and commits a DDL checkpoint).

```json
{
  "name": "products",
  "strict": true,
  "acl": { "public_read": true, "public_write": false },
  "columns": [
    { "name": "id", "type": "serial", "primary_key": true },
    { "name": "sku", "type": "string", "not_null": true, "unique": true },
    { "name": "title", "type": "string", "not_null": true },
    { "name": "price_cents", "type": "int", "not_null": true, "index": true },
    { "name": "active", "type": "bool", "default": true, "index": true },
    { "name": "seller_id", "type": "int", "references": "users.id" },
    { "name": "meta", "type": "json" },
    { "name": "created_at", "type": "timestamp", "default": "now" }
  ]
}
```

Supported column types: `string`, `int`, `float`, `bool`, `uuid`, `serial`, `timestamp`, `json`.  
Supported dynamic defaults: `"now"`, `"uuidv7"`, `"serial"`, or any static typed value.

### `GET /admin/v1/tables/{name}`
Returns a single table schema.

### `PATCH /admin/v1/tables/{name}`
Alters a table schema (`add_columns`, `drop_columns`, `strict`, `acl`). Tightening constraints (`not_null` without default, `unique`) is eagerly validated against existing rows.

```json
{
  "add_columns": [{ "name": "featured", "type": "bool", "default": false }],
  "acl": { "public_read": true, "public_write": false }
}
```

### `DELETE /admin/v1/tables/{name}`
Drops a table and deletes its Telegram Forum Topic (blocked with `409` if referenced by another table's foreign key).

### `POST /admin/v1/checkpoint`
Triggers an immediate incremental sharded checkpoint to `#_sys`.

### `GET /admin/v1/stats`
Returns live engine & bot pool telemetry: `epoch`, `checkpoint_seq`, `last_checkpoint`, `safe_scan_from`, `pending_outbox`, `pending_deletes`, `tables[]`, `bots[]` (`bot_id`, `username`, `healthy`, `total_requests`, `rate_limit_hits`, `errors`), `transport_name`, and `max_blob_bytes`.

---

## 3. PostgREST-Style Data API (`/rest/v1/{table}`)

### `GET /rest/v1/{table}`
Queries rows lock-free from the in-memory CoW B-Tree snapshot.

**Query Parameters:**
- **Filters:** `<col>=<op>.<value>`
  - `eq`, `neq`, `gt`, `gte`, `lt`, `lte`
  - `like`, `ilike` (supports `%` or `*` wildcards and `_` single-char wildcard)
  - `in.(val1,val2,val3)`
  - `is.null`, `is.true`, `is.false`
- **Projection:** `select=id,email,name`
- **Sorting:** `order=price_cents.desc,id.asc`
- **Pagination:** `limit=25&offset=0`

**Response Headers:**
- `X-Total-Count`: total matching rows before `limit`/`offset`
- `Content-Range`: PostgREST range summary

### `POST /rest/v1/{table}`
Inserts a single JSON object or an array of JSON objects. Returns `201 Created`.

**Optional Headers:**
- `X-TGDB-Durability: sync` (default — waits for Telegram confirmation) or `async` (returns immediately, flushes via coalescing outbox)
- `Prefer: return=representation` (default) or `return=minimal`

### `PATCH /rest/v1/{table}?<filters>`
Updates matching rows. Requires at least one filter parameter (pass `?all=true` to intentionally update every row).

**Optional Headers:**
- `If-Match: <version>` or `X-TGDB-Version: <version>` — optimistic concurrency lock against `_v` (`409 Conflict` on mismatch)
- `X-TGDB-Durability: sync | async`
- `Prefer: return=representation | minimal`

### `DELETE /rest/v1/{table}?<filters>`
Deletes matching rows (enforces `RESTRICT` foreign keys). Requires at least one filter parameter (or `?all=true`).

---

## 4. Object Storage (`/storage/v1/*`)

Blobs are stored as Telegram documents inside `#_storage`; bucket and object metadata are persisted in `_storage_buckets` and `_storage_objects`.

- `GET /storage/v1/bucket` — list buckets (auth required)
- `POST /storage/v1/bucket` — create bucket (`service_role`): `{"name":"avatars","public":true}`
- `DELETE /storage/v1/bucket/{bucket}` — delete empty bucket (`service_role`)
- `GET /storage/v1/object/list/{bucket}?prefix=...` — list objects in bucket
- `POST /storage/v1/object/{bucket}/{path...}` & `PUT ...` — upload raw body with `Content-Type` OR `multipart/form-data` field `file` (up to `max_blob_bytes`, default 15 MB)
- `GET /storage/v1/object/{bucket}/{path...}` — download/stream object (unauthenticated if bucket is `public: true`)
- `DELETE /storage/v1/object/{bucket}/{path...}` — delete object and its Telegram document

---

## 5. Realtime Subscriptions (`/realtime/v1/*`)

Streams committed `INSERT`, `UPDATE`, and `DELETE` events in real time:

```json
{
  "op": "INSERT",
  "table": "orders",
  "id": "1",
  "version": 1,
  "timestamp": 1798362381683892936,
  "record": { "id": 1, "product_title": "Telegram-as-a-DB Mug", "total_cents": 2400 }
}
```

### Server-Sent Events (SSE)
```bash
curl -N "http://localhost:8080/realtime/v1/sse?table=orders&apikey=<KEY>"
```
Use `table=*` (or omit `table`) to subscribe to all tables.

### WebSocket
Connect to `ws://localhost:8080/realtime/v1/ws?table=orders&apikey=<KEY>`.  
Dynamically switch subscriptions over the socket by sending JSON frames:
```json
{"action":"subscribe","table":"products"}
{"action":"unsubscribe","table":"products"}
```

---

## 6. HTTP Status Mapping

| Status | Meaning |
| --- | --- |
| `400` | Schema/input validation error (`ErrValidation`) |
| `401` | Missing or invalid API key (`ErrUnauthorized`) |
| `403` | Insufficient role or table ACL (`ErrForbidden`) |
| `404` | Table, row, bucket, or object not found (`ErrNotFound`, `ErrTableNotFound`) |
| `409` | Duplicate PK/`UNIQUE`, FK `RESTRICT`, table exists, or `_v` lock mismatch (`ErrConflict`, `ErrForeignKey`, `ErrTableExists`) |
| `413` | Row or blob exceeds `MaxBlobBytes` (`ErrPayloadTooLarge`) |
| `429` | Upstream Telegram rate limit (`ErrRateLimited`) |
