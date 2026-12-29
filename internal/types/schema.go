package types

import (
	"encoding/json"
	"time"
)

// ColumnType enumerates supported TGDB schema column types.
type ColumnType string

const (
	ColString    ColumnType = "string"
	ColInt       ColumnType = "int"
	ColFloat     ColumnType = "float"
	ColBool      ColumnType = "bool"
	ColUUID      ColumnType = "uuid"
	ColSerial    ColumnType = "serial"
	ColTimestamp ColumnType = "timestamp"
	ColJSON      ColumnType = "json"
)

// ColumnDef defines a single column in a table schema.
type ColumnDef struct {
	Name       string     `json:"name"`
	Type       ColumnType `json:"type"`
	PrimaryKey bool       `json:"primary_key,omitempty"`
	NotNull    bool       `json:"not_null,omitempty"`
	Unique     bool       `json:"unique,omitempty"`
	Index      bool       `json:"index,omitempty"`
	Default    any        `json:"default,omitempty"`    // static value, or "now", "uuidv7", "serial"
	References string     `json:"references,omitempty"` // "other_table.col" (RESTRICT in v1)
}

// TableACL controls anon-key access to a table.
type TableACL struct {
	PublicRead  bool `json:"public_read"`
	PublicWrite bool `json:"public_write"`
}

// TableSchema is the canonical definition of a TGDB table.
type TableSchema struct {
	Name      string      `json:"name"`
	Version   uint32      `json:"version"`
	Strict    bool        `json:"strict"`
	TopicID   int64       `json:"topic_id,omitempty"`
	ACL       TableACL    `json:"acl"`
	Columns   []ColumnDef `json:"columns"`
	CreatedAt int64       `json:"created_at,omitempty"`
	UpdatedAt int64       `json:"updated_at,omitempty"`
}

// PrimaryKeyColumn returns the primary key column definition, if any.
func (s *TableSchema) PrimaryKeyColumn() *ColumnDef {
	for i := range s.Columns {
		if s.Columns[i].PrimaryKey {
			return &s.Columns[i]
		}
	}
	return nil
}

// ColumnByName looks up a column definition by name.
func (s *TableSchema) ColumnByName(name string) *ColumnDef {
	for i := range s.Columns {
		if s.Columns[i].Name == name {
			return &s.Columns[i]
		}
	}
	return nil
}

// Clone returns a deep copy of TableSchema.
func (s *TableSchema) Clone() *TableSchema {
	if s == nil {
		return nil
	}
	cp := *s
	cp.Columns = make([]ColumnDef, len(s.Columns))
	copy(cp.Columns, s.Columns)
	return &cp
}

// SchemaPatch describes an ALTER TABLE operation.
type SchemaPatch struct {
	AddColumns  []ColumnDef `json:"add_columns,omitempty"`
	DropColumns []string    `json:"drop_columns,omitempty"`
	Strict      *bool       `json:"strict,omitempty"`
	ACL         *TableACL   `json:"acl,omitempty"`
}

// RowRef identifies the physical message holding a row or blob in Telegram.
type RowRef struct {
	TopicID int64  `json:"tid"`
	MsgID   int64  `json:"mid"`
	BotID   int64  `json:"bid"`           // immutable Telegram numeric bot UID
	FileID  string `json:"fid,omitempty"` // non-empty when stored as .json document
	IsDoc   bool   `json:"doc,omitempty"`
}

// Envelope is the exact JSON payload stored in a Telegram row message.
// When Enc == 1, Data is omitted and Ciphertext holds base64(salt||nonce||AES-GCM(Data))
// authenticated with AAD = (_t, _id, _v, _sv, kid).
type Envelope struct {
	Table      string          `json:"_t"`
	ID         string          `json:"_id"`
	Ver        uint64          `json:"_v"`
	SchemaVer  uint32          `json:"_sv"`
	BotID      int64           `json:"_bot"`
	CreatedAt  int64           `json:"_c"`
	UpdatedAt  int64           `json:"_u"`
	Enc        uint8           `json:"enc,omitempty"`
	KeyID      string          `json:"kid,omitempty"`
	Ciphertext string          `json:"ct,omitempty"`
	Data       json.RawMessage `json:"d,omitempty"`
}

// DocCaption is the compact metadata caption attached to overflow .json row documents
// so ScanGap can inspect table/id/version without downloading stale documents.
type DocCaption struct {
	Table     string `json:"_t"`
	ID        string `json:"_id"`
	Ver       uint64 `json:"_v"`
	SchemaVer uint32 `json:"_sv"`
	IsDoc     bool   `json:"_doc"`
	KeyID     string `json:"kid,omitempty"`
}

// WALEntry is a compact #_sys delta log record for batched async puts, in-place edits, and deletes.
type WALEntry struct {
	Op      string    `json:"op"` // "put", "upd", or "del"
	Table   string    `json:"t"`
	ID      string    `json:"id"`
	Ver     uint64    `json:"v"`
	MsgID   int64     `json:"msg,omitempty"`
	BotID   int64     `json:"bot,omitempty"`
	TopicID int64     `json:"tid,omitempty"`
	IsDoc   bool      `json:"doc,omitempty"`
	FileID  string    `json:"fid,omitempty"`
	Row     *Envelope `json:"row,omitempty"` // populated for "put" (batched async WAL & atomic tx_v1)
}

// WALBatch wraps one or more WAL entries (or an atomic tx_v1 transaction) written into #_sys.
type WALBatch struct {
	Magic      string     `json:"_tgdb"` // "wal_v1" or "tx_v1"
	Epoch      uint64     `json:"e"`
	TxID       string     `json:"tx,omitempty"`
	Enc        uint8      `json:"enc,omitempty"`
	KeyID      string     `json:"kid,omitempty"`
	Ciphertext string     `json:"ct,omitempty"`
	Entries    []WALEntry `json:"entries,omitempty"`
}

// ShardRef references a gzipped (and optionally encrypted) per-table checkpoint shard in #_sys.
type ShardRef struct {
	Table     string `json:"table"`
	DirtyVer  uint64 `json:"dirty_ver"`
	RowCount  int    `json:"rows"`
	SHA256    string `json:"sha256"`
	Encrypted bool   `json:"enc,omitempty"`
	KeyID     string `json:"kid,omitempty"`
	Ref       RowRef `json:"ref"`
}

// CheckpointManifest is the tiny (<=4KB) pinned Root Manifest in #_sys.
type CheckpointManifest struct {
	Magic        string                `json:"_tgdb"` // "tgdb_ckpt_v1"
	Epoch        uint64                `json:"epoch"`
	Seq          uint64                `json:"seq"`
	SafeScanFrom int64                 `json:"safe_scan_from"`
	SysTopicID   int64                 `json:"sys_topic_id"`
	SchemaTopic  int64                 `json:"schema_topic_id"`
	StorageTopic int64                 `json:"storage_topic_id"`
	Timestamp    int64                 `json:"ts"`
	Schemas      []*TableSchema        `json:"schemas"`
	Seqs         map[string]int64      `json:"seqs"`
	Shards       map[string][]ShardRef `json:"shards"`
	PrevManifest int64                 `json:"prev_manifest,omitempty"`
}

// RowState tracks two-phase visibility for sync writes.
type RowState uint8

const (
	RowCommitted RowState = iota
	RowPendingInsert
	RowPendingUpdate
	RowPendingDelete
)

// RowRecord is the in-memory representation of a table row.
type RowRecord struct {
	ID        string           `json:"id"`
	PKVal     Value            `json:"-"` // canonical typed PK for proper numeric/UUID B-Tree ordering
	Ver       uint64           `json:"_v"`
	SchemaVer uint32           `json:"_sv"`
	CreatedAt int64            `json:"_c"`
	UpdatedAt int64            `json:"_u"`
	Ref       RowRef           `json:"_ref"`
	State     RowState         `json:"-"`
	Cols      map[string]Value `json:"-"`
}

// ToPublicMap converts a RowRecord into a JSON-ready column map (applying optional projection).
func (r *RowRecord) ToPublicMap(selectCols []string) map[string]any {
	out := make(map[string]any, len(r.Cols))
	if len(selectCols) == 0 {
		for k, v := range r.Cols {
			out[k] = v.ToAny()
		}
		return out
	}
	for _, col := range selectCols {
		if col == "*" {
			for k, v := range r.Cols {
				out[k] = v.ToAny()
			}
			continue
		}
		if v, ok := r.Cols[col]; ok {
			out[col] = v.ToAny()
		}
	}
	return out
}

// ChangeOp describes a realtime mutation event type.
type ChangeOp string

const (
	OpInsert ChangeOp = "INSERT"
	OpUpdate ChangeOp = "UPDATE"
	OpDelete ChangeOp = "DELETE"
)

// ChangeEvent is emitted to realtime subscribers on committed mutations.
type ChangeEvent struct {
	Op        ChangeOp       `json:"op"`
	Table     string         `json:"table"`
	ID        string         `json:"id"`
	Version   uint64         `json:"version"`
	Timestamp int64          `json:"timestamp"`
	Record    map[string]any `json:"record,omitempty"`
	OldRecord map[string]any `json:"old_record,omitempty"`
}

// DurabilityMode controls whether DML waits for Telegram confirmation or flushes asynchronously.
type DurabilityMode uint8

const (
	DurabilitySync DurabilityMode = iota
	DurabilityAsync
)

func (m DurabilityMode) String() string {
	if m == DurabilityAsync {
		return "async"
	}
	return "sync"
}

// WriteOpts configures a DML operation.
type WriteOpts struct {
	Durability      DurabilityMode
	ExpectedVersion *uint64 // optional optimistic concurrency check
}

// BotStats reports runtime health and rate-limit metrics for a single bot in the pool.
type BotStats struct {
	BotID         int64     `json:"bot_id"`
	Username      string    `json:"username"`
	Healthy       bool      `json:"healthy"`
	QuarantinedTo time.Time `json:"quarantined_to,omitempty"`
	TotalRequests uint64    `json:"total_requests"`
	RateLimitHits uint64    `json:"rate_limit_hits"`
	Errors        uint64    `json:"errors"`
}

// TableStats summarizes in-memory state of a single table.
type TableStats struct {
	Name      string `json:"name"`
	TopicID   int64  `json:"topic_id"`
	RowCount  int    `json:"row_count"`
	Version   uint32 `json:"schema_version"`
	DirtyVer  uint64 `json:"dirty_ver"`
	Indexes   int    `json:"indexes"`
}

// EngineStats summarizes live TGDB engine & bot pool telemetry.
type EngineStats struct {
	Epoch             uint64       `json:"epoch"`
	CheckpointSeq     uint64       `json:"checkpoint_seq"`
	LastCheckpoint    time.Time    `json:"last_checkpoint,omitempty"`
	SafeScanFrom      int64        `json:"safe_scan_from"`
	PendingOutbox     int          `json:"pending_outbox"`
	PendingOutboxByte int          `json:"pending_outbox_bytes"`
	PendingDeletes    int          `json:"pending_deletes"`
	Fenced            bool         `json:"fenced"`
	EncryptionEnabled bool         `json:"encryption_enabled"`
	PrimaryKeyID      string       `json:"primary_key_id,omitempty"`
	Tables            []TableStats `json:"tables"`
	Bots              []BotStats   `json:"bots"`
	TransportName     string       `json:"transport_name"`
	MaxBlobBytes      int          `json:"max_blob_bytes"`
}

// StorageBucket represents an object storage bucket.
type StorageBucket struct {
	Name      string `json:"name"`
	Public    bool   `json:"public"`
	CreatedAt int64  `json:"created_at"`
}

// StorageObject represents a file stored in #_storage.
type StorageObject struct {
	ID          string `json:"id"` // "bucket/path"
	Bucket      string `json:"bucket"`
	Path        string `json:"path"`
	ContentType string `json:"content_type"`
	Size        int64  `json:"size"`
	SHA256      string `json:"sha256"`
	Encrypted   bool   `json:"enc,omitempty"`
	KeyID       string `json:"kid,omitempty"`
	Ref         RowRef `json:"ref"`
	CreatedAt   int64  `json:"created_at"`
	UpdatedAt   int64  `json:"updated_at"`
}
