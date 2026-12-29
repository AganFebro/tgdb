package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"tgdb/internal/crypto"
	"tgdb/internal/schema"
	"tgdb/internal/transport"
	"tgdb/internal/types"
)

// Config controls TGDB Engine runtime behavior and checkpointing cadence.
type Config struct {
	CheckpointInterval     time.Duration
	CheckpointOpsThreshold int
	CheckpointCooldown     time.Duration
	AsyncFlushInterval     time.Duration
	DeleteBatchInterval    time.Duration
	MaxOutboxItems         int
	MaxOutboxBytes         int
	CheckpointMsgID        int64 // optional explicit manifest message ID recovery override
	KeyRing                *crypto.KeyRing
	Logger                 *slog.Logger
}

func (c Config) withDefaults() Config {
	if c.CheckpointInterval <= 0 {
		c.CheckpointInterval = 30 * time.Second
	}
	if c.CheckpointOpsThreshold <= 0 {
		c.CheckpointOpsThreshold = 40
	}
	if c.CheckpointCooldown <= 0 {
		c.CheckpointCooldown = 5 * time.Second
	}
	if c.AsyncFlushInterval <= 0 {
		c.AsyncFlushInterval = 250 * time.Millisecond
	}
	if c.DeleteBatchInterval <= 0 {
		c.DeleteBatchInterval = 1 * time.Second
	}
	if c.MaxOutboxItems <= 0 {
		c.MaxOutboxItems = 2000
	}
	if c.MaxOutboxBytes <= 0 {
		c.MaxOutboxBytes = 16 * 1024 * 1024
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	return c
}

type outboxOpKind uint8

const (
	outboxUpsert outboxOpKind = iota
	outboxDelete
)

type outboxKey struct {
	table string
	id    string
}

type uniqueKey struct {
	table string
	col   string
	val   string // canonical typed string key "kind:formatted"
}

type fkRefKey struct {
	table string // parent table name
	col   string // referenced parent column name
	val   string // canonical typed string key "kind:formatted"
}

func canonicalValueKey(v types.Value) string {
	return fmt.Sprintf("%d:%s", v.Kind, v.FormatPKString())
}

func makeUniqueKeys(s *types.TableSchema, cols map[string]types.Value) []uniqueKey {
	var keys []uniqueKey
	for _, col := range s.Columns {
		if !col.Unique || col.PrimaryKey {
			continue
		}
		v, ok := cols[col.Name]
		if !ok || v.IsNull() {
			continue
		}
		keys = append(keys, uniqueKey{
			table: s.Name,
			col:   col.Name,
			val:   canonicalValueKey(v),
		})
	}
	return keys
}

func collectChildFKRefs(s *types.TableSchema, cols map[string]types.Value) []fkRefKey {
	var keys []fkRefKey
	for _, col := range s.Columns {
		if col.References == "" {
			continue
		}
		v, ok := cols[col.Name]
		if !ok || v.IsNull() {
			continue
		}
		parts := strings.Split(col.References, ".")
		if len(parts) != 2 {
			continue
		}
		keys = append(keys, fkRefKey{
			table: parts[0],
			col:   parts[1],
			val:   canonicalValueKey(v),
		})
	}
	return keys
}

func collectParentDeleteFKKeys(snap *DBSnapshot, parentTable string, row types.RowRecord) []fkRefKey {
	seen := make(map[fkRefKey]struct{})
	var keys []fkRefKey
	for _, tbl := range snap.Tables {
		for _, col := range tbl.Schema.Columns {
			if col.References == "" {
				continue
			}
			parts := strings.Split(col.References, ".")
			if len(parts) != 2 || parts[0] != parentTable {
				continue
			}
			parentVal, ok := row.Cols[parts[1]]
			if !ok || parentVal.IsNull() {
				continue
			}
			fk := fkRefKey{
				table: parentTable,
				col:   parts[1],
				val:   canonicalValueKey(parentVal),
			}
			if _, dup := seen[fk]; !dup {
				seen[fk] = struct{}{}
				keys = append(keys, fk)
			}
		}
	}
	return keys
}

func collectParentChangedFKKeys(snap *DBSnapshot, parentTable string, oldRow, newRow types.RowRecord) []fkRefKey {
	seen := make(map[fkRefKey]struct{})
	var keys []fkRefKey
	for _, tbl := range snap.Tables {
		for _, col := range tbl.Schema.Columns {
			if col.References == "" {
				continue
			}
			parts := strings.Split(col.References, ".")
			if len(parts) != 2 || parts[0] != parentTable {
				continue
			}
			refCol := parts[1]
			oldVal, ok := oldRow.Cols[refCol]
			if !ok || oldVal.IsNull() {
				continue
			}
			newVal, hasNew := newRow.Cols[refCol]
			if hasNew && !newVal.IsNull() && types.CompareValue(oldVal, newVal) == 0 {
				continue
			}
			fk := fkRefKey{
				table: parentTable,
				col:   refCol,
				val:   canonicalValueKey(oldVal),
			}
			if _, dup := seen[fk]; !dup {
				seen[fk] = struct{}{}
				keys = append(keys, fk)
			}
		}
	}
	return keys
}

type outboxItem struct {
	kind    outboxOpKind
	table   string
	rec     types.RowRecord
	oldRef  types.RowRef
	estSize int
}

type subscriber struct {
	table string
	ch    chan types.ChangeEvent
}

// DB is the core TGDB engine implementing types.Engine.
type DB struct {
	cfg       Config
	transport transport.Transport
	keyRing   *crypto.KeyRing
	logger    *slog.Logger

	snapshot atomic.Pointer[DBSnapshot]

	// writeMu protects brief microsecond state transitions (NEVER held across Telegram I/O).
	writeMu sync.Mutex
	ckptMu  sync.Mutex

	// Per-row, per-UNIQUE-value & per-FK pending write locks preventing concurrent sync/Tx races.
	pendingRows     map[outboxKey]struct{}
	pendingUnique   map[uniqueKey]struct{}
	pendingFKRefs   map[fkRefKey]int // in-flight child writes referencing parent (table, col, val)
	pendingDeleteFK map[fkRefKey]int // in-flight parent deletes/rekeys removing parent (table, col, val)

	// Watermark tracking for safe multi-bot crash recovery.
	nextInFlightID    uint64
	inFlightWatermark map[uint64]int64
	maxCommittedMsgID atomic.Int64

	// Checkpoint state & split-brain fence
	lastShards        map[string][]types.ShardRef
	lastCkptDirty     map[string]uint64
	lastManifestRef   types.RowRef
	lastManifestBytes []byte
	prevManifestMsgID int64
	ckptSeq           uint64
	lastCheckpointAt  time.Time
	opsSinceCkpt      int
	walMsgIDs         []int64
	ckptWake          chan struct{}
	fenced            atomic.Bool

	// Bounded async coalescing outbox (flushed in compressed/batched #_sys wal_v1 batches!)
	outboxMu            sync.Mutex
	outboxMap           map[outboxKey]*outboxItem
	outboxOrder         []outboxKey
	outboxBytes         int
	outboxInFlightItems int
	outboxInFlightBytes int
	outboxWake          chan struct{}

	// Batch delete queue (Bot API 7.0 deleteMessages <=100 IDs/call)
	delMu    sync.Mutex
	delQueue []int64

	// WAL batch buffer for async flush
	walMu    sync.Mutex
	walQueue []types.WALEntry

	// Realtime pub/sub
	subMu   sync.RWMutex
	nextSub uint64
	subs    map[uint64]*subscriber

	// Lifecycle
	cancel context.CancelFunc
	wg     sync.WaitGroup
	opened atomic.Bool
}

// New constructs a new TGDB Engine backed by tr. Call Open(ctx) before serving requests.
func New(tr transport.Transport, cfg Config) *DB {
	cfg = cfg.withDefaults()
	db := &DB{
		cfg:               cfg,
		transport:         tr,
		keyRing:           cfg.KeyRing,
		logger:            cfg.Logger,
		pendingRows:       make(map[outboxKey]struct{}),
		pendingUnique:     make(map[uniqueKey]struct{}),
		pendingFKRefs:     make(map[fkRefKey]int),
		pendingDeleteFK:   make(map[fkRefKey]int),
		inFlightWatermark: make(map[uint64]int64),
		lastShards:        make(map[string][]types.ShardRef),
		lastCkptDirty:     make(map[string]uint64),
		ckptWake:          make(chan struct{}, 1),
		outboxMap:         make(map[outboxKey]*outboxItem),
		outboxWake:        make(chan struct{}, 1),
		subs:              make(map[uint64]*subscriber),
	}
	db.snapshot.Store(newEmptyDBSnapshot())
	return db
}

// Open hydrates state from Telegram (or bootstraps a fresh DB) and starts background workers.
func (db *DB) Open(ctx context.Context) error {
	if db.opened.Swap(true) {
		return nil
	}
	if err := db.recoverOrBootstrap(ctx); err != nil {
		db.opened.Store(false)
		return err
	}

	bgCtx, cancel := context.WithCancel(context.Background())
	db.cancel = cancel

	db.wg.Add(4)
	go db.runOutboxFlusher(bgCtx)
	go db.runDeleteBatcher(bgCtx)
	go db.runCheckpointer(bgCtx)
	go db.runExternalWatcher(bgCtx)
	return nil
}

// Close stops background workers and goes straight to a final sharded CheckpointNow
// (all committed async rows are persisted inside the gzipped table shards in 1 shot,
// avoiding serial per-row outbox starvation inside the shutdown deadline!).
func (db *DB) Close(ctx context.Context) error {
	if !db.opened.Swap(false) {
		return nil
	}
	if db.cancel != nil {
		db.cancel()
	}
	db.wg.Wait()

	if db.fenced.Load() {
		return types.ErrFenced
	}
	db.flushWALOnce(ctx)
	err := db.CheckpointNow(ctx)
	db.flushDeletesOnce(ctx)
	return err
}

func (db *DB) StorageTopicID() int64 {
	return db.snapshot.Load().StorageTopicID
}

// --- Watermark & Op-Threshold helpers ---

func (db *DB) recordCommittedMsgID(id int64) {
	if id <= 0 {
		return
	}
	for {
		cur := db.maxCommittedMsgID.Load()
		if id <= cur {
			return
		}
		if db.maxCommittedMsgID.CompareAndSwap(cur, id) {
			return
		}
	}
}

func (db *DB) beginInFlightLocked() uint64 {
	db.nextInFlightID++
	id := db.nextInFlightID
	db.inFlightWatermark[id] = db.maxCommittedMsgID.Load()
	return id
}

func (db *DB) endInFlightLocked(id uint64) {
	delete(db.inFlightWatermark, id)
}

func (db *DB) computeSafeScanFromLocked() int64 {
	safe := db.maxCommittedMsgID.Load()
	for _, wm := range db.inFlightWatermark {
		if wm < safe {
			safe = wm
		}
	}
	return safe
}

func (db *DB) recordOpsLocked(n int) {
	if n <= 0 {
		return
	}
	db.opsSinceCkpt += n
	if db.opsSinceCkpt >= db.cfg.CheckpointOpsThreshold {
		select {
		case db.ckptWake <- struct{}{}:
		default:
		}
	}
}

// --- DDL Operations ---

func (db *DB) CreateTable(ctx context.Context, s types.TableSchema) (*types.TableSchema, error) {
	if db.fenced.Load() {
		return nil, types.ErrFenced
	}
	if err := schema.ValidateTableSchema(&s); err != nil {
		return nil, err
	}

	db.writeMu.Lock()
	cur := db.snapshot.Load()
	if _, exists := cur.Tables[s.Name]; exists {
		db.writeMu.Unlock()
		return nil, fmt.Errorf("%w: %q", types.ErrTableExists, s.Name)
	}
	for _, col := range s.Columns {
		if col.References != "" {
			refTbl := splitRefTable(col.References)
			if refTbl != s.Name {
				if _, ok := cur.Tables[refTbl]; !ok {
					db.writeMu.Unlock()
					return nil, fmt.Errorf("%w: referenced table %q does not exist", types.ErrForeignKey, refTbl)
				}
			}
		}
	}
	schemaTopicID := cur.SchemaTopicID
	db.writeMu.Unlock()

	topicID, err := db.transport.CreateTopic(ctx, "#"+s.Name)
	if err != nil {
		return nil, fmt.Errorf("create table topic: %w", err)
	}

	now := time.Now().UTC().UnixNano()
	s.Version = 1
	s.TopicID = topicID
	s.CreatedAt = now
	s.UpdatedAt = now

	schemaBytes, _ := json.Marshal(map[string]any{"_tgdb": "schema_v1", "schema": s})
	if ref, err := db.transport.PutRow(ctx, schemaTopicID, schemaBytes, ""); err == nil {
		db.recordCommittedMsgID(ref.MsgID)
	}
	headerBytes, _ := json.Marshal(map[string]any{"_tgdb": "table_header_v1", "table": s.Name, "version": s.Version, "columns": s.Columns})
	if ref, err := db.transport.PutRow(ctx, topicID, headerBytes, ""); err == nil {
		db.recordCommittedMsgID(ref.MsgID)
	}

	db.writeMu.Lock()
	cur = db.snapshot.Load()
	if _, exists := cur.Tables[s.Name]; exists {
		db.writeMu.Unlock()
		_ = db.transport.DeleteTopic(ctx, topicID)
		return nil, fmt.Errorf("%w: %q", types.ErrTableExists, s.Name)
	}
	nextSnap := cur.CloneShallow()
	nextSnap.Tables[s.Name] = newTableSnapshot(&s, topicID)
	db.snapshot.Store(nextSnap)
	db.writeMu.Unlock()

	// DDL MUST checkpoint cleanly; roll back snapshot if checkpoint fails so recovery stays consistent.
	if err := db.CheckpointNow(ctx); err != nil {
		db.writeMu.Lock()
		live := db.snapshot.Load()
		if tbl, ok := live.Tables[s.Name]; ok && tbl.TopicID == topicID && tbl.CommittedRowCount() == 0 {
			rb := live.CloneShallow()
			delete(rb.Tables, s.Name)
			db.snapshot.Store(rb)
		}
		db.writeMu.Unlock()
		_ = db.transport.DeleteTopic(context.Background(), topicID)
		return nil, fmt.Errorf("commit DDL checkpoint for %q: %w", s.Name, err)
	}
	return s.Clone(), nil
}

func (db *DB) AlterTable(ctx context.Context, table string, patch types.SchemaPatch) (*types.TableSchema, error) {
	if db.fenced.Load() {
		return nil, types.ErrFenced
	}
	db.writeMu.Lock()
	cur := db.snapshot.Load()
	origTbl, ok := cur.Tables[table]
	if !ok {
		db.writeMu.Unlock()
		return nil, fmt.Errorf("%w: %q", types.ErrTableNotFound, table)
	}
	nextSchema, err := schema.ApplySchemaPatch(origTbl.Schema, patch)
	if err != nil {
		db.writeMu.Unlock()
		return nil, err
	}
	for _, add := range patch.AddColumns {
		if add.NotNull && add.Default == nil && db.tableHasPendingLocked(table) {
			db.writeMu.Unlock()
			return nil, fmt.Errorf("%w: cannot add NOT NULL column %q without default while writes are in flight on %q", types.ErrConflict, add.Name, table)
		}
	}
	nextSchema.UpdatedAt = time.Now().UTC().UnixNano()

	now := time.Now().UTC()
	nextSnap, nextTbl, _ := cur.CloneWithTable(table)
	nextTbl.Schema = nextSchema
	nextTbl.DirtyVer++

	var valErr error
	var updatedRows []types.RowRecord
	nextTbl.Rows.Scan(func(rec types.RowRecord) bool {
		if rec.State != types.RowCommitted {
			return true
		}
		projected := schema.ProjectRowLazily(nextSchema, rec.Cols, now)
		for _, col := range nextSchema.Columns {
			v := projected[col.Name]
			if col.NotNull && v.IsNull() {
				valErr = fmt.Errorf("%w: existing row %q violates NOT NULL on %q", types.ErrValidation, rec.ID, col.Name)
				return false
			}
		}
		rec.Cols = projected
		updatedRows = append(updatedRows, rec)
		return true
	})
	if valErr != nil {
		db.writeMu.Unlock()
		return nil, valErr
	}
	for _, rec := range updatedRows {
		nextTbl.SetRow(rec)
	}

	rebuildTableIndexes(nextTbl)
	for _, col := range nextSchema.Columns {
		if col.Unique && !col.PrimaryKey {
			if idx, ok := nextTbl.Indexes[col.Name]; ok {
				var prevVal types.Value
				hasPrev := false
				idx.Scan(func(item IndexKey) bool {
					if item.Val.IsNull() {
						return true
					}
					if hasPrev && types.CompareValue(prevVal, item.Val) == 0 {
						valErr = fmt.Errorf("%w: existing rows violate UNIQUE constraint on %q.%q", types.ErrConflict, table, col.Name)
						return false
					}
					prevVal = item.Val
					hasPrev = true
					return true
				})
				if valErr != nil {
					db.writeMu.Unlock()
					return nil, valErr
				}
			}
		}
	}

	schemaTopicID := cur.SchemaTopicID
	expectedDirtyVer := nextTbl.DirtyVer
	db.snapshot.Store(nextSnap)
	db.writeMu.Unlock()

	schemaBytes, _ := json.Marshal(map[string]any{"_tgdb": "schema_v1", "schema": nextSchema})
	if ref, err := db.transport.PutRow(ctx, schemaTopicID, schemaBytes, ""); err == nil {
		db.recordCommittedMsgID(ref.MsgID)
	}
	if err := db.CheckpointNow(ctx); err != nil {
		// Roll back schema version change if DDL checkpoint failed without losing concurrent row commits.
		db.writeMu.Lock()
		live := db.snapshot.Load()
		if liveTbl, exists := live.Tables[table]; exists && liveTbl.Schema.Version == nextSchema.Version {
			rb := live.CloneShallow()
			if liveTbl.DirtyVer == expectedDirtyVer {
				rb.Tables[table] = origTbl
			} else {
				cp := liveTbl.Copy()
				cp.Schema = origTbl.Schema
				rebuildTableIndexes(cp)
				rb.Tables[table] = cp
			}
			db.snapshot.Store(rb)
		}
		db.writeMu.Unlock()
		return nil, fmt.Errorf("commit ALTER TABLE checkpoint for %q: %w", table, err)
	}
	return nextSchema.Clone(), nil
}

func (db *DB) DropTable(ctx context.Context, table string) error {
	if db.fenced.Load() {
		return types.ErrFenced
	}
	if table == "_storage_buckets" || table == "_storage_objects" {
		return fmt.Errorf("%w: cannot drop system storage table %q", types.ErrForbidden, table)
	}
	db.writeMu.Lock()
	cur := db.snapshot.Load()
	tbl, ok := cur.Tables[table]
	if !ok {
		db.writeMu.Unlock()
		return fmt.Errorf("%w: %q", types.ErrTableNotFound, table)
	}
	for otherName, other := range cur.Tables {
		if otherName == table {
			continue
		}
		for _, col := range other.Schema.Columns {
			if col.References != "" && splitRefTable(col.References) == table {
				db.writeMu.Unlock()
				return fmt.Errorf("%w: table %q is referenced by %s.%s", types.ErrForeignKey, table, otherName, col.Name)
			}
		}
	}
	topicID := tbl.TopicID
	nextSnap := cur.CloneShallow()
	delete(nextSnap.Tables, table)
	db.snapshot.Store(nextSnap)
	db.writeMu.Unlock()

	_ = db.transport.DeleteTopic(ctx, topicID)
	return db.CheckpointNow(ctx)
}

func (db *DB) GetTable(name string) (*types.TableSchema, error) {
	snap := db.snapshot.Load()
	tbl, ok := snap.Tables[name]
	if !ok {
		return nil, fmt.Errorf("%w: %q", types.ErrTableNotFound, name)
	}
	return tbl.Schema.Clone(), nil
}

func (db *DB) ListTables() []*types.TableSchema {
	snap := db.snapshot.Load()
	out := make([]*types.TableSchema, 0, len(snap.Tables))
	for _, tbl := range snap.Tables {
		out = append(out, tbl.Schema.Clone())
	}
	return out
}

// --- Lock-Free Query ---

func (db *DB) Query(ctx context.Context, q types.QueryPlan) (types.QueryResult, error) {
	snap := db.snapshot.Load()
	return ExecuteQuery(ctx, snap, q)
}

// --- DML: INSERT / UPDATE / DELETE ---

func (db *DB) Insert(ctx context.Context, table string, rows []map[string]any, opts types.WriteOpts) ([]types.RowRecord, error) {
	if db.fenced.Load() {
		return nil, types.ErrFenced
	}
	if len(rows) == 0 {
		return nil, nil
	}

	// Enforce bounded async outbox backpressure BEFORE mutating in-memory state!
	if opts.Durability == types.DurabilityAsync {
		if err := db.checkOutboxCapacity(len(rows)); err != nil {
			return nil, err
		}
	}

	now := time.Now().UTC()
	nowNS := now.UnixNano()

	type prepared struct {
		rec      types.RowRecord
		payload  []byte
		caption  string
		inFlight uint64
	}

	// Phase 1 (microsecond lock): validate schema, UNIQUE, FK, allocate serials, reserve slots.
	db.writeMu.Lock()
	if db.fenced.Load() {
		db.writeMu.Unlock()
		return nil, types.ErrFenced
	}
	cur := db.snapshot.Load()
	nextSnap, nextTbl, ok := cur.CloneWithTable(table)
	if !ok {
		db.writeMu.Unlock()
		return nil, fmt.Errorf("%w: %q", types.ErrTableNotFound, table)
	}

	preps := make([]prepared, 0, len(rows))
	var reservedKeys []outboxKey
	var reservedUnique []uniqueKey
	var reservedFKRefs []fkRefKey
	batchUnique := make(map[uniqueKey]struct{})
	for _, input := range rows {
		pk, cols, err := schema.PrepareInsertRow(nextTbl.Schema, input, now, func() int64 {
			nextTbl.Seq++
			return nextTbl.Seq
		})
		if err != nil {
			db.writeMu.Unlock()
			return nil, err
		}
		k := outboxKey{table: table, id: pk}
		if _, busy := db.pendingRows[k]; busy {
			db.writeMu.Unlock()
			return nil, fmt.Errorf("%w: row %s.%s has a concurrent in-flight write", types.ErrConflict, table, pk)
		}
		uKeys := makeUniqueKeys(nextTbl.Schema, cols)
		for _, uk := range uKeys {
			if _, busy := db.pendingUnique[uk]; busy {
				db.writeMu.Unlock()
				return nil, fmt.Errorf("%w: duplicate pending value for unique column %q.%q", types.ErrConflict, table, uk.col)
			}
			if _, dup := batchUnique[uk]; dup {
				db.writeMu.Unlock()
				return nil, fmt.Errorf("%w: duplicate value for unique column %q.%q", types.ErrConflict, table, uk.col)
			}
		}
		if err := checkUniqueConstraints(nextTbl, pk, cols, ""); err != nil {
			db.writeMu.Unlock()
			return nil, err
		}
		if err := checkForeignKeysOnWrite(nextSnap, nextTbl.Schema, cols); err != nil {
			db.writeMu.Unlock()
			return nil, err
		}
		fkRefs := collectChildFKRefs(nextTbl.Schema, cols)
		for _, fk := range fkRefs {
			if db.pendingDeleteFK[fk] > 0 {
				db.writeMu.Unlock()
				return nil, fmt.Errorf("%w: referenced row in %s.%s has a concurrent in-flight delete", types.ErrForeignKey, fk.table, fk.col)
			}
		}

		state := types.RowPendingInsert
		if opts.Durability == types.DurabilityAsync {
			state = types.RowCommitted
		}
		rec := types.RowRecord{
			ID:        pk,
			Ver:       1,
			SchemaVer: nextTbl.Schema.Version,
			CreatedAt: nowNS,
			UpdatedAt: nowNS,
			Ref:       types.RowRef{TopicID: nextTbl.TopicID},
			State:     state,
			Cols:      cols,
		}
		ensurePKVal(nextTbl.Schema, &rec)

		env, err := db.buildRowEnvelope(table, rec)
		if err != nil {
			db.writeMu.Unlock()
			return nil, err
		}
		payload, err := json.Marshal(env)
		if err != nil {
			db.writeMu.Unlock()
			return nil, err
		}
		if len(payload) > db.transport.MaxBlobBytes() {
			db.writeMu.Unlock()
			return nil, fmt.Errorf("%w: row %q exceeds %d bytes", types.ErrPayloadTooLarge, pk, db.transport.MaxBlobBytes())
		}
		capJSON, _ := json.Marshal(types.DocCaption{
			Table:     table,
			ID:        pk,
			Ver:       1,
			SchemaVer: nextTbl.Schema.Version,
			IsDoc:     true,
			KeyID:     env.KeyID,
		})

		nextTbl.SetRow(rec)
		indexInsertRow(nextTbl, rec)
		nextTbl.DirtyVer++

		var inf uint64
		if opts.Durability == types.DurabilitySync {
			inf = db.beginInFlightLocked()
			reservedKeys = append(reservedKeys, k)
			for _, uk := range uKeys {
				batchUnique[uk] = struct{}{}
				reservedUnique = append(reservedUnique, uk)
			}
			reservedFKRefs = append(reservedFKRefs, fkRefs...)
		} else {
			for _, uk := range uKeys {
				batchUnique[uk] = struct{}{}
			}
		}
		preps = append(preps, prepared{rec: rec, payload: payload, caption: string(capJSON), inFlight: inf})
	}

	for _, k := range reservedKeys {
		db.pendingRows[k] = struct{}{}
	}
	for _, uk := range reservedUnique {
		db.pendingUnique[uk] = struct{}{}
	}
	for _, fk := range reservedFKRefs {
		db.pendingFKRefs[fk]++
	}
	db.snapshot.Store(nextSnap)
	if opts.Durability == types.DurabilityAsync {
		db.recordOpsLocked(len(preps))
	}
	db.writeMu.Unlock()

	if opts.Durability == types.DurabilityAsync {
		out := make([]types.RowRecord, len(preps))
		for i, p := range preps {
			db.enqueueOutbox(outboxItem{kind: outboxUpsert, table: table, rec: p.rec, estSize: len(p.payload)})
			db.publishChange(types.ChangeEvent{
				Op:        types.OpInsert,
				Table:     table,
				ID:        p.rec.ID,
				Version:   p.rec.Ver,
				Timestamp: nowNS,
				Record:    p.rec.ToPublicMap(nil),
			})
			out[i] = p.rec
		}
		return out, nil
	}

	// Phase 2 (NO lock held): Telegram I/O for sync writes.
	committed := make([]types.RowRecord, 0, len(preps))
	failedIdx := -1
	var ioErr error
	for i := range preps {
		p := &preps[i]
		ref, err := db.transport.PutRow(ctx, p.rec.Ref.TopicID, p.payload, p.caption)
		if err != nil {
			failedIdx = i
			ioErr = err
			break
		}
		p.rec.Ref = ref
		p.rec.State = types.RowCommitted
		db.recordCommittedMsgID(ref.MsgID)
		committed = append(committed, p.rec)
	}

	// Phase 3 (microsecond lock): commit succeeded rows, project onto any concurrent ALTER TABLE
	// schema evolution, re-index cleanly, and roll back failed reservations.
	db.writeMu.Lock()
	cur = db.snapshot.Load()
	commitSnap, commitTbl, exists := cur.CloneWithTable(table)
	if exists {
		for i, rec := range committed {
			if old, had := commitTbl.GetRow(rec.ID); had {
				indexDeleteRow(commitTbl, old)
			}
			if rec.SchemaVer < commitTbl.Schema.Version {
				rec.Cols = schema.ProjectRowLazily(commitTbl.Schema, rec.Cols, now)
				rec.SchemaVer = commitTbl.Schema.Version
				committed[i] = rec
			}
			commitTbl.SetRow(rec)
			indexInsertRow(commitTbl, rec)
			commitTbl.DirtyVer++
		}
		if failedIdx >= 0 {
			for i := failedIdx; i < len(preps); i++ {
				r := preps[i].rec
				if old, had := commitTbl.GetRow(r.ID); had {
					commitTbl.DeleteRow(old)
					indexDeleteRow(commitTbl, old)
				} else {
					commitTbl.DeleteRow(r)
					indexDeleteRow(commitTbl, r)
				}
				commitTbl.DirtyVer++
			}
		}
		db.snapshot.Store(commitSnap)
	}
	for _, k := range reservedKeys {
		delete(db.pendingRows, k)
	}
	for _, uk := range reservedUnique {
		delete(db.pendingUnique, uk)
	}
	for _, fk := range reservedFKRefs {
		db.releaseFKRefLocked(fk)
	}
	for _, p := range preps {
		db.endInFlightLocked(p.inFlight)
	}
	db.recordOpsLocked(len(committed))
	db.writeMu.Unlock()

	for _, rec := range committed {
		db.publishChange(types.ChangeEvent{
			Op:        types.OpInsert,
			Table:     table,
			ID:        rec.ID,
			Version:   rec.Ver,
			Timestamp: nowNS,
			Record:    rec.ToPublicMap(nil),
		})
	}

	if ioErr != nil {
		return committed, ioErr
	}
	return committed, nil
}

func (db *DB) Update(ctx context.Context, table string, filters []types.FilterCondition, patch map[string]any, opts types.WriteOpts) ([]types.RowRecord, error) {
	if db.fenced.Load() {
		return nil, types.ErrFenced
	}
	now := time.Now().UTC()
	nowNS := now.UnixNano()

	type pendingUpd struct {
		oldRec   types.RowRecord
		newRec   types.RowRecord
		payload  []byte
		caption  string
		inFlight uint64
	}

	// Phase 1 (microsecond lock): validate patch + UNIQUE + FK + optimistic _v + pendingRows.
	// CRITICAL FIX: For DurabilitySync, DO NOT publish updated rows into db.snapshot before
	// Telegram I/O completes (zero dirty reads, zero uncommitted rows in CheckpointNow!).
	db.writeMu.Lock()
	if db.fenced.Load() {
		db.writeMu.Unlock()
		return nil, types.ErrFenced
	}
	cur := db.snapshot.Load()
	res, err := ExecuteQuery(ctx, cur, types.QueryPlan{Table: table, Filters: filters})
	if err != nil {
		db.writeMu.Unlock()
		return nil, err
	}
	if len(res.Rows) == 0 {
		db.writeMu.Unlock()
		return nil, nil
	}
	if opts.Durability == types.DurabilityAsync {
		if err := db.checkOutboxCapacity(len(res.Rows)); err != nil {
			db.writeMu.Unlock()
			return nil, err
		}
	}

	// Stage changes on a CoW copy to validate cross-row UNIQUE & FK constraints cleanly.
	stagedSnap, stagedTbl, _ := cur.CloneWithTable(table)
	sysTopicID := cur.SysTopicID
	epoch := cur.Epoch
	upds := make([]pendingUpd, 0, len(res.Rows))
	var reservedKeys []outboxKey
	var reservedUnique []uniqueKey
	var reservedFKRefs []fkRefKey
	var reservedDeleteFK []fkRefKey
	batchUnique := make(map[uniqueKey]struct{})

	for _, oldRec := range res.Rows {
		k := outboxKey{table: table, id: oldRec.ID}
		if _, busy := db.pendingRows[k]; busy {
			db.writeMu.Unlock()
			return nil, fmt.Errorf("%w: row %s.%s has a concurrent in-flight write", types.ErrConflict, table, oldRec.ID)
		}
		if opts.ExpectedVersion != nil && oldRec.Ver != *opts.ExpectedVersion {
			db.writeMu.Unlock()
			return nil, fmt.Errorf("%w: optimistic lock mismatch on %s.%s (expected v%d, actual v%d)",
				types.ErrConflict, table, oldRec.ID, *opts.ExpectedVersion, oldRec.Ver)
		}
		nextCols, err := schema.PrepareUpdateRow(stagedTbl.Schema, oldRec.Cols, patch)
		if err != nil {
			db.writeMu.Unlock()
			return nil, err
		}
		uKeys := makeUniqueKeys(stagedTbl.Schema, nextCols)
		for _, uk := range uKeys {
			if _, busy := db.pendingUnique[uk]; busy {
				db.writeMu.Unlock()
				return nil, fmt.Errorf("%w: duplicate pending value for unique column %q.%q", types.ErrConflict, table, uk.col)
			}
			if _, dup := batchUnique[uk]; dup {
				db.writeMu.Unlock()
				return nil, fmt.Errorf("%w: duplicate value for unique column %q.%q", types.ErrConflict, table, uk.col)
			}
		}
		if err := checkUniqueConstraints(stagedTbl, oldRec.ID, nextCols, oldRec.ID); err != nil {
			db.writeMu.Unlock()
			return nil, err
		}
		if err := checkForeignKeysOnWrite(stagedSnap, stagedTbl.Schema, nextCols); err != nil {
			db.writeMu.Unlock()
			return nil, err
		}
		fkRefs := collectChildFKRefs(stagedTbl.Schema, nextCols)
		for _, fk := range fkRefs {
			if db.pendingDeleteFK[fk] > 0 {
				db.writeMu.Unlock()
				return nil, fmt.Errorf("%w: referenced row in %s.%s has a concurrent in-flight delete", types.ErrForeignKey, fk.table, fk.col)
			}
		}

		newRec := types.RowRecord{
			ID:        oldRec.ID,
			PKVal:     oldRec.PKVal,
			Ver:       oldRec.Ver + 1,
			SchemaVer: stagedTbl.Schema.Version,
			CreatedAt: oldRec.CreatedAt,
			UpdatedAt: nowNS,
			Ref:       oldRec.Ref,
			State:     types.RowCommitted,
			Cols:      nextCols,
		}
		changedParentFK := collectParentChangedFKKeys(cur, table, oldRec, newRec)
		if len(changedParentFK) > 0 {
			if err := checkForeignKeysOnDelete(cur, table, oldRec); err != nil {
				db.writeMu.Unlock()
				return nil, err
			}
			for _, fk := range changedParentFK {
				if db.pendingFKRefs[fk] > 0 {
					db.writeMu.Unlock()
					return nil, fmt.Errorf("%w: cannot update referenced value in %q; referenced by concurrent in-flight child write", types.ErrForeignKey, table)
				}
			}
		}
		env, err := db.buildRowEnvelope(table, newRec)
		if err != nil {
			db.writeMu.Unlock()
			return nil, err
		}
		payload, err := json.Marshal(env)
		if err != nil {
			db.writeMu.Unlock()
			return nil, err
		}
		if len(payload) > db.transport.MaxBlobBytes() {
			db.writeMu.Unlock()
			return nil, fmt.Errorf("%w: row %q exceeds %d bytes", types.ErrPayloadTooLarge, oldRec.ID, db.transport.MaxBlobBytes())
		}
		capJSON, _ := json.Marshal(types.DocCaption{
			Table:     table,
			ID:        oldRec.ID,
			Ver:       newRec.Ver,
			SchemaVer: stagedTbl.Schema.Version,
			IsDoc:     true,
			KeyID:     env.KeyID,
		})

		indexDeleteRow(stagedTbl, oldRec)
		stagedTbl.SetRow(newRec)
		indexInsertRow(stagedTbl, newRec)
		stagedTbl.DirtyVer++

		var inf uint64
		if opts.Durability == types.DurabilitySync {
			inf = db.beginInFlightLocked()
			reservedKeys = append(reservedKeys, k)
			for _, uk := range uKeys {
				batchUnique[uk] = struct{}{}
				reservedUnique = append(reservedUnique, uk)
			}
			reservedFKRefs = append(reservedFKRefs, fkRefs...)
			reservedDeleteFK = append(reservedDeleteFK, changedParentFK...)
		} else {
			for _, uk := range uKeys {
				batchUnique[uk] = struct{}{}
			}
		}
		upds = append(upds, pendingUpd{
			oldRec:   oldRec,
			newRec:   newRec,
			payload:  payload,
			caption:  string(capJSON),
			inFlight: inf,
		})
	}

	if opts.Durability == types.DurabilityAsync {
		db.snapshot.Store(stagedSnap)
		db.recordOpsLocked(len(upds))
		db.writeMu.Unlock()

		out := make([]types.RowRecord, len(upds))
		for i, u := range upds {
			db.enqueueOutbox(outboxItem{kind: outboxUpsert, table: table, rec: u.newRec, oldRef: u.oldRec.Ref, estSize: len(u.payload)})
			db.publishChange(types.ChangeEvent{
				Op:        types.OpUpdate,
				Table:     table,
				ID:        u.newRec.ID,
				Version:   u.newRec.Ver,
				Timestamp: nowNS,
				Record:    u.newRec.ToPublicMap(nil),
				OldRecord: u.oldRec.ToPublicMap(nil),
			})
			out[i] = u.newRec
		}
		return out, nil
	}

	// Sync mode: reserve pendingRows, pendingUnique & FK pins WITHOUT modifying visible db.snapshot yet!
	for _, k := range reservedKeys {
		db.pendingRows[k] = struct{}{}
	}
	for _, uk := range reservedUnique {
		db.pendingUnique[uk] = struct{}{}
	}
	for _, fk := range reservedFKRefs {
		db.pendingFKRefs[fk]++
	}
	for _, fk := range reservedDeleteFK {
		db.pendingDeleteFK[fk]++
	}
	db.writeMu.Unlock()

	// Phase 2 (NO lock): Telegram Hybrid Edit / CoW Re-home + durable sync WAL on in-place edits.
	var walEntries []types.WALEntry
	var obsoleteMsgIDs []int64
	succeeded := make([]pendingUpd, 0, len(upds))
	var ioErr error

	for i := range upds {
		u := &upds[i]
		var newRef types.RowRef
		var rehomed bool
		var err error
		if u.oldRec.Ref.MsgID == 0 {
			newRef, err = db.transport.PutRow(ctx, u.newRec.Ref.TopicID, u.payload, u.caption)
			rehomed = true
		} else {
			newRef, rehomed, err = db.transport.UpdateRow(ctx, u.oldRec.Ref, u.payload, u.caption)
		}
		if err != nil {
			ioErr = err
			break
		}
		u.newRec.Ref = newRef
		db.recordCommittedMsgID(newRef.MsgID)
		if rehomed {
			if u.oldRec.Ref.MsgID > 0 && u.oldRec.Ref.MsgID != newRef.MsgID {
				obsoleteMsgIDs = append(obsoleteMsgIDs, u.oldRec.Ref.MsgID)
			}
		} else {
			walEntries = append(walEntries, types.WALEntry{
				Op:      "upd",
				Table:   table,
				ID:      u.newRec.ID,
				Ver:     u.newRec.Ver,
				MsgID:   newRef.MsgID,
				BotID:   newRef.BotID,
				TopicID: newRef.TopicID,
				IsDoc:   newRef.IsDoc,
				FileID:  newRef.FileID,
			})
		}
		succeeded = append(succeeded, *u)
	}

	// CRITICAL FIX: Never swallow sync WAL errors! If in-place WAL fails, fail loudly
	// (we don't commit the un-WAL'd in-place edits into visible RAM state).
	if len(walEntries) > 0 {
		if err := db.writeWALBatch(ctx, sysTopicID, epoch, walEntries); err != nil {
			db.writeMu.Lock()
			for _, k := range reservedKeys {
				delete(db.pendingRows, k)
			}
			for _, uk := range reservedUnique {
				delete(db.pendingUnique, uk)
			}
			for _, fk := range reservedFKRefs {
				db.releaseFKRefLocked(fk)
			}
			for _, fk := range reservedDeleteFK {
				db.releaseDeleteFKLocked(fk)
			}
			for _, u := range upds {
				db.endInFlightLocked(u.inFlight)
			}
			db.writeMu.Unlock()
			return nil, fmt.Errorf("sync update WAL commit failed: %w", err)
		}
	}
	if len(obsoleteMsgIDs) > 0 {
		db.enqueueDeletes(obsoleteMsgIDs...)
	}

	// Phase 3 (microsecond lock): atomically publish ONLY succeeded updates into db.snapshot!
	db.writeMu.Lock()
	cur = db.snapshot.Load()
	commitSnap, commitTbl, exists := cur.CloneWithTable(table)
	if exists && len(succeeded) > 0 {
		for i := range succeeded {
			u := &succeeded[i]
			if liveOld, ok := commitTbl.GetRow(u.oldRec.ID); ok {
				indexDeleteRow(commitTbl, liveOld)
			}
			if u.newRec.SchemaVer < commitTbl.Schema.Version {
				u.newRec.Cols = schema.ProjectRowLazily(commitTbl.Schema, u.newRec.Cols, now)
				u.newRec.SchemaVer = commitTbl.Schema.Version
			}
			commitTbl.SetRow(u.newRec)
			indexInsertRow(commitTbl, u.newRec)
			commitTbl.DirtyVer++
		}
		db.snapshot.Store(commitSnap)
	}
	for _, k := range reservedKeys {
		delete(db.pendingRows, k)
	}
	for _, uk := range reservedUnique {
		delete(db.pendingUnique, uk)
	}
	for _, fk := range reservedFKRefs {
		db.releaseFKRefLocked(fk)
	}
	for _, fk := range reservedDeleteFK {
		db.releaseDeleteFKLocked(fk)
	}
	for _, u := range upds {
		db.endInFlightLocked(u.inFlight)
	}
	db.recordOpsLocked(len(succeeded))
	db.writeMu.Unlock()

	out := make([]types.RowRecord, len(succeeded))
	for i, u := range succeeded {
		out[i] = u.newRec
		db.publishChange(types.ChangeEvent{
			Op:        types.OpUpdate,
			Table:     table,
			ID:        u.newRec.ID,
			Version:   u.newRec.Ver,
			Timestamp: nowNS,
			Record:    u.newRec.ToPublicMap(nil),
			OldRecord: u.oldRec.ToPublicMap(nil),
		})
	}
	if ioErr != nil {
		return out, ioErr
	}
	return out, nil
}

func (db *DB) Delete(ctx context.Context, table string, filters []types.FilterCondition, opts types.WriteOpts) ([]types.RowRecord, error) {
	if db.fenced.Load() {
		return nil, types.ErrFenced
	}
	nowNS := time.Now().UTC().UnixNano()

	db.writeMu.Lock()
	if db.fenced.Load() {
		db.writeMu.Unlock()
		return nil, types.ErrFenced
	}
	cur := db.snapshot.Load()
	res, err := ExecuteQuery(ctx, cur, types.QueryPlan{Table: table, Filters: filters})
	if err != nil {
		db.writeMu.Unlock()
		return nil, err
	}
	if len(res.Rows) == 0 {
		db.writeMu.Unlock()
		return nil, nil
	}
	if opts.Durability == types.DurabilityAsync {
		if err := db.checkOutboxCapacity(len(res.Rows)); err != nil {
			db.writeMu.Unlock()
			return nil, err
		}
	}

	var reservedKeys []outboxKey
	var reservedDeleteFK []fkRefKey
	for _, rec := range res.Rows {
		k := outboxKey{table: table, id: rec.ID}
		if _, busy := db.pendingRows[k]; busy {
			db.writeMu.Unlock()
			return nil, fmt.Errorf("%w: row %s.%s has a concurrent in-flight write", types.ErrConflict, table, rec.ID)
		}
		if err := checkForeignKeysOnDelete(cur, table, rec); err != nil {
			db.writeMu.Unlock()
			return nil, err
		}
		delFKs := collectParentDeleteFKKeys(cur, table, rec)
		for _, fk := range delFKs {
			if db.pendingFKRefs[fk] > 0 {
				db.writeMu.Unlock()
				return nil, fmt.Errorf("%w: cannot delete from %q; referenced by concurrent in-flight child write", types.ErrForeignKey, table)
			}
		}
		reservedKeys = append(reservedKeys, k)
		reservedDeleteFK = append(reservedDeleteFK, delFKs...)
	}

	sysTopicID := cur.SysTopicID
	epoch := cur.Epoch

	if opts.Durability == types.DurabilityAsync {
		nextSnap, nextTbl, _ := cur.CloneWithTable(table)
		for _, rec := range res.Rows {
			nextTbl.DeleteRow(rec)
			indexDeleteRow(nextTbl, rec)
			nextTbl.DirtyVer++
		}
		db.snapshot.Store(nextSnap)
		db.recordOpsLocked(len(res.Rows))
		db.writeMu.Unlock()

		for _, rec := range res.Rows {
			db.enqueueOutbox(outboxItem{kind: outboxDelete, table: table, rec: rec, oldRef: rec.Ref, estSize: 96})
			db.publishChange(types.ChangeEvent{
				Op:        types.OpDelete,
				Table:     table,
				ID:        rec.ID,
				Version:   rec.Ver + 1,
				Timestamp: nowNS,
				OldRecord: rec.ToPublicMap(nil),
			})
		}
		return res.Rows, nil
	}

	// Sync delete Phase 1: reserve pendingRows + pendingDeleteFK + track inFlightWatermark WITHOUT
	// removing from visible db.snapshot yet so failed Telegram WAL writes leave state 100% intact!
	for _, k := range reservedKeys {
		db.pendingRows[k] = struct{}{}
	}
	for _, fk := range reservedDeleteFK {
		db.pendingDeleteFK[fk]++
	}
	inf := db.beginInFlightLocked()
	db.writeMu.Unlock()

	// Phase 2 (NO lock): write compact WAL tombstones first!
	walEntries := make([]types.WALEntry, 0, len(res.Rows))
	msgIDs := make([]int64, 0, len(res.Rows))
	for _, rec := range res.Rows {
		walEntries = append(walEntries, types.WALEntry{
			Op:    "del",
			Table: table,
			ID:    rec.ID,
			Ver:   rec.Ver + 1,
			MsgID: rec.Ref.MsgID,
		})
		if rec.Ref.MsgID > 0 {
			msgIDs = append(msgIDs, rec.Ref.MsgID)
		}
	}
	if err := db.writeWALBatch(ctx, sysTopicID, epoch, walEntries); err != nil {
		db.writeMu.Lock()
		for _, k := range reservedKeys {
			delete(db.pendingRows, k)
		}
		for _, fk := range reservedDeleteFK {
			db.releaseDeleteFKLocked(fk)
		}
		db.endInFlightLocked(inf)
		db.writeMu.Unlock()
		return nil, err
	}

	// Phase 3 (microsecond lock): commit deletions to db.snapshot & release reservations.
	db.writeMu.Lock()
	cur = db.snapshot.Load()
	commitSnap, commitTbl, exists := cur.CloneWithTable(table)
	if exists {
		for _, rec := range res.Rows {
			if live, ok := commitTbl.GetRow(rec.ID); ok {
				commitTbl.DeleteRow(live)
				indexDeleteRow(commitTbl, live)
				commitTbl.DirtyVer++
			}
		}
		db.snapshot.Store(commitSnap)
	}
	for _, k := range reservedKeys {
		delete(db.pendingRows, k)
	}
	for _, fk := range reservedDeleteFK {
		db.releaseDeleteFKLocked(fk)
	}
	db.endInFlightLocked(inf)
	db.recordOpsLocked(len(res.Rows))
	db.writeMu.Unlock()

	if len(msgIDs) > 0 {
		if err := db.transport.DeleteMessages(ctx, msgIDs); err != nil {
			db.enqueueDeletes(msgIDs...)
		}
	}

	for _, rec := range res.Rows {
		db.publishChange(types.ChangeEvent{
			Op:        types.OpDelete,
			Table:     table,
			ID:        rec.ID,
			Version:   rec.Ver + 1,
			Timestamp: nowNS,
			OldRecord: rec.ToPublicMap(nil),
		})
	}
	return res.Rows, nil
}

// --- Background Workers: Bounded Batched Async Outbox, WAL Batcher, Delete GC, Checkpointer, Pin Watcher ---

func (db *DB) tableHasPendingLocked(table string) bool {
	for k := range db.pendingRows {
		if k.table == table {
			return true
		}
	}
	return false
}

func (db *DB) releaseFKRefLocked(fk fkRefKey) {
	if db.pendingFKRefs[fk] <= 1 {
		delete(db.pendingFKRefs, fk)
	} else {
		db.pendingFKRefs[fk]--
	}
}

func (db *DB) releaseDeleteFKLocked(fk fkRefKey) {
	if db.pendingDeleteFK[fk] <= 1 {
		delete(db.pendingDeleteFK, fk)
	} else {
		db.pendingDeleteFK[fk]--
	}
}

func (db *DB) checkOutboxCapacity(incoming int) error {
	db.outboxMu.Lock()
	defer db.outboxMu.Unlock()
	totalItems := len(db.outboxOrder) + db.outboxInFlightItems
	totalBytes := db.outboxBytes + db.outboxInFlightBytes
	if totalItems+incoming > db.cfg.MaxOutboxItems || totalBytes >= db.cfg.MaxOutboxBytes {
		return fmt.Errorf("%w: async outbox backpressure (%d items, %d bytes)", types.ErrRateLimited, totalItems, totalBytes)
	}
	return nil
}

func (db *DB) enqueueOutbox(item outboxItem) {
	db.insertOutboxItem(item, true)
}

// insertOutboxItem inserts into the coalescing outbox; wake=false is used when
// requeueing failed batches so runOutboxFlusher backs off until AsyncFlushInterval.
func (db *DB) insertOutboxItem(item outboxItem, wake bool) {
	if item.estSize <= 0 {
		item.estSize = 256
	}
	key := outboxKey{table: item.table, id: item.rec.ID}
	db.outboxMu.Lock()
	if existing, ok := db.outboxMap[key]; ok {
		if item.oldRef.MsgID == 0 && existing.oldRef.MsgID > 0 {
			item.oldRef = existing.oldRef
		}
		if item.rec.Ref.MsgID == 0 && existing.rec.Ref.MsgID > 0 {
			item.rec.Ref = existing.rec.Ref
		}
		db.outboxBytes = max(0, db.outboxBytes-existing.estSize) + item.estSize
		db.outboxMap[key] = &item
	} else {
		db.outboxMap[key] = &item
		db.outboxOrder = append(db.outboxOrder, key)
		db.outboxBytes += item.estSize
	}
	db.outboxMu.Unlock()

	if wake {
		select {
		case db.outboxWake <- struct{}{}:
		default:
		}
	}
}

// requeueFailedOutboxLocked atomically releases in-flight accounting and re-queues failed
// items WITHOUT clobbering any newer mutation that arrived while the batch was in flight.
func (db *DB) requeueFailedOutboxLocked(items []outboxItem, batchBytes int) {
	db.outboxInFlightItems = max(0, db.outboxInFlightItems-len(items))
	db.outboxInFlightBytes = max(0, db.outboxInFlightBytes-batchBytes)
	for _, it := range items {
		if it.estSize <= 0 {
			it.estSize = 256
		}
		key := outboxKey{table: it.table, id: it.rec.ID}
		if existing, ok := db.outboxMap[key]; ok {
			// A newer mutation arrived for this row while the failed batch was in flight;
			// keep the newer mutation and only preserve any historical MsgID reference.
			if existing.oldRef.MsgID == 0 && it.oldRef.MsgID > 0 {
				existing.oldRef = it.oldRef
			}
			if existing.rec.Ref.MsgID == 0 && it.rec.Ref.MsgID > 0 {
				existing.rec.Ref = it.rec.Ref
			}
			continue
		}
		cp := it
		db.outboxMap[key] = &cp
		db.outboxOrder = append(db.outboxOrder, key)
		db.outboxBytes += cp.estSize
	}
}

func (db *DB) runOutboxFlusher(ctx context.Context) {
	defer db.wg.Done()
	ticker := time.NewTicker(db.cfg.AsyncFlushInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-db.outboxWake:
			db.flushOutboxOnce(ctx)
			db.flushWALOnce(ctx)
		case <-ticker.C:
			db.flushOutboxOnce(ctx)
			db.flushWALOnce(ctx)
		}
	}
}

// flushOutboxOnce flushes queued async upserts & deletes in BATCHED `#_sys` `wal_v1`
// messages (up to 40 ops per single Telegram API call = 40x+ throughput without bumping DirtyVer!).
func (db *DB) flushOutboxOnce(ctx context.Context) {
	if db.fenced.Load() {
		return
	}
	db.outboxMu.Lock()
	if len(db.outboxOrder) == 0 {
		db.outboxMu.Unlock()
		return
	}
	const maxBatch = 40
	maxBatchBytes := db.transport.MaxBlobBytes() / 2
	if maxBatchBytes > 2*1024*1024 {
		maxBatchBytes = 2 * 1024 * 1024
	}
	if maxBatchBytes < 64*1024 {
		maxBatchBytes = 64 * 1024
	}

	items := make([]outboxItem, 0, min(len(db.outboxOrder), maxBatch))
	taken := 0
	batchBytes := 0
	for _, k := range db.outboxOrder {
		if len(items) >= maxBatch {
			break
		}
		it, ok := db.outboxMap[k]
		if !ok {
			taken++
			continue
		}
		if len(items) > 0 && batchBytes+it.estSize > maxBatchBytes {
			break
		}
		items = append(items, *it)
		batchBytes += it.estSize
		db.outboxBytes = max(0, db.outboxBytes-it.estSize)
		delete(db.outboxMap, k)
		taken++
	}
	db.outboxOrder = db.outboxOrder[taken:]
	if len(db.outboxOrder) == 0 {
		db.outboxOrder = nil
		db.outboxBytes = 0
	}
	db.outboxInFlightItems += len(items)
	db.outboxInFlightBytes += batchBytes
	morePending := len(db.outboxOrder) > 0
	db.outboxMu.Unlock()

	inFlightReleased := false
	releaseInFlight := func() {
		if !inFlightReleased {
			inFlightReleased = true
			db.outboxMu.Lock()
			db.outboxInFlightItems = max(0, db.outboxInFlightItems-len(items))
			db.outboxInFlightBytes = max(0, db.outboxInFlightBytes-batchBytes)
			db.outboxMu.Unlock()
		}
	}
	defer releaseInFlight()

	snap := db.snapshot.Load()
	entries := make([]types.WALEntry, 0, len(items))
	var obsoleteMsgIDs []int64

	for _, it := range items {
		if it.kind == outboxDelete {
			entries = append(entries, types.WALEntry{
				Op:    "del",
				Table: it.table,
				ID:    it.rec.ID,
				Ver:   it.rec.Ver + 1,
				MsgID: it.oldRef.MsgID,
			})
			if it.oldRef.MsgID > 0 {
				obsoleteMsgIDs = append(obsoleteMsgIDs, it.oldRef.MsgID)
			}
			continue
		}

		tbl, ok := snap.Tables[it.table]
		if !ok {
			continue
		}
		curRec, exists := tbl.GetRow(it.rec.ID)
		if !exists {
			continue // deleted since enqueued
		}
		if curRec.Ver > it.rec.Ver {
			it.rec = curRec
		}
		env, err := db.buildRowEnvelope(it.table, it.rec)
		if err != nil {
			continue
		}
		entries = append(entries, types.WALEntry{
			Op:      "put",
			Table:   it.table,
			ID:      it.rec.ID,
			Ver:     it.rec.Ver,
			MsgID:   curRec.Ref.MsgID,
			TopicID: tbl.TopicID,
			Row:     &env,
		})
	}

	if len(entries) > 0 {
		if err := db.writeWALBatch(ctx, snap.SysTopicID, snap.Epoch, entries); err != nil {
			db.logger.Warn("batched async WAL flush failed, requeueing for next interval", "count", len(items), "err", err)
			db.outboxMu.Lock()
			inFlightReleased = true
			db.requeueFailedOutboxLocked(items, batchBytes)
			db.outboxMu.Unlock()
			return
		}
	}
	releaseInFlight()
	if len(obsoleteMsgIDs) > 0 {
		db.enqueueDeletes(obsoleteMsgIDs...)
	}
	if morePending {
		select {
		case db.outboxWake <- struct{}{}:
		default:
		}
	}
}

func (db *DB) enqueueWAL(entry types.WALEntry) {
	db.walMu.Lock()
	db.walQueue = append(db.walQueue, entry)
	db.walMu.Unlock()
}

func (db *DB) flushWALOnce(ctx context.Context) {
	if db.fenced.Load() {
		return
	}
	db.walMu.Lock()
	if len(db.walQueue) == 0 {
		db.walMu.Unlock()
		return
	}
	batch := db.walQueue
	db.walQueue = nil
	db.walMu.Unlock()

	snap := db.snapshot.Load()
	if err := db.writeWALBatch(ctx, snap.SysTopicID, snap.Epoch, batch); err != nil {
		db.logger.Warn("async WAL batch write failed", "count", len(batch), "err", err)
		db.walMu.Lock()
		db.walQueue = append(batch, db.walQueue...)
		db.walMu.Unlock()
	}
}

func (db *DB) writeWALBatch(ctx context.Context, sysTopicID int64, epoch uint64, entries []types.WALEntry) error {
	if len(entries) == 0 {
		return nil
	}
	b, err := db.encodeWALBatch(walMagic, epoch, "", entries)
	if err != nil {
		return err
	}
	ref, err := db.transport.PutRow(ctx, sysTopicID, b, `{"_tgdb":"wal_v1"}`)
	if err != nil {
		return err
	}
	db.recordCommittedMsgID(ref.MsgID)
	db.writeMu.Lock()
	db.walMsgIDs = append(db.walMsgIDs, ref.MsgID)
	db.writeMu.Unlock()
	return nil
}

func (db *DB) enqueueDeletes(ids ...int64) {
	const maxDelQueue = 10000
	db.delMu.Lock()
	if len(db.delQueue) < maxDelQueue {
		db.delQueue = append(db.delQueue, ids...)
	}
	db.delMu.Unlock()
}

func (db *DB) runDeleteBatcher(ctx context.Context) {
	defer db.wg.Done()
	ticker := time.NewTicker(db.cfg.DeleteBatchInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			db.flushDeletesOnce(ctx)
		}
	}
}

func (db *DB) flushDeletesOnce(ctx context.Context) {
	db.delMu.Lock()
	if len(db.delQueue) == 0 {
		db.delMu.Unlock()
		return
	}
	seen := make(map[int64]bool, len(db.delQueue))
	var batch []int64
	var rest []int64
	for _, id := range db.delQueue {
		if id <= 0 || seen[id] {
			continue
		}
		seen[id] = true
		if len(batch) < 100 {
			batch = append(batch, id)
		} else {
			rest = append(rest, id)
		}
	}
	db.delQueue = rest
	db.delMu.Unlock()

	if len(batch) > 0 {
		if err := db.transport.DeleteMessages(ctx, batch); err != nil {
			db.logger.Warn("batch deleteMessages failed, requeueing", "count", len(batch), "err", err)
			db.enqueueDeletes(batch...)
		}
	}
}

func (db *DB) runCheckpointer(ctx context.Context) {
	defer db.wg.Done()
	ticker := time.NewTicker(db.cfg.CheckpointInterval)
	defer ticker.Stop()

	tryCkpt := func(respectCooldown bool) {
		if db.fenced.Load() {
			return
		}
		db.writeMu.Lock()
		ops := db.opsSinceCkpt
		last := db.lastCheckpointAt
		db.writeMu.Unlock()
		if ops == 0 {
			return
		}
		if respectCooldown && !last.IsZero() && time.Since(last) < db.cfg.CheckpointCooldown {
			return
		}
		if err := db.CheckpointNow(ctx); err != nil {
			db.logger.Warn("background checkpoint failed", "err", err)
		}
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-db.ckptWake:
			tryCkpt(true)
		case <-ticker.C:
			tryCkpt(false)
		}
	}
}

func (db *DB) runExternalWatcher(ctx context.Context) {
	defer db.wg.Done()
	ch, err := db.transport.WatchExternal(ctx)
	if err != nil {
		db.logger.Warn("external watcher disabled", "err", err)
		return
	}
	for {
		select {
		case <-ctx.Done():
			return
		case ev, ok := <-ch:
			if !ok {
				return
			}
			if ev.Type != transport.EventPinChanged || db.fenced.Load() {
				continue
			}

			// Check BOTH Text and Caption (manifests >4KB are pinned as .json documents with caption="tgdb_ckpt_v1"!).
			isTGDBManifest := strings.Contains(ev.Text, manifestMagic) || strings.Contains(ev.Caption, manifestMagic)
			if isTGDBManifest {
				// If another TGDB instance pinned a higher Epoch, self-fence immediately!
				localEpoch := db.snapshot.Load().Epoch
				if strings.Contains(ev.Text, manifestMagic) {
					var m types.CheckpointManifest
					if err := json.Unmarshal([]byte(ev.Text), &m); err == nil && m.Magic == manifestMagic {
						if m.Epoch > localEpoch {
							db.triggerFence(m.Epoch, localEpoch)
						}
					}
				} else {
					// Large (>4KB) document manifest: load pinned manifest to verify remote Epoch.
					_ = db.verifyRemoteEpoch(ctx, localEpoch, 0)
				}
				continue
			}

			db.writeMu.Lock()
			curPin := db.lastManifestRef.MsgID
			manifestBytes := db.lastManifestBytes
			sysTopic := db.snapshot.Load().SysTopicID
			db.writeMu.Unlock()

			if ev.MsgID > curPin && len(manifestBytes) > 0 {
				db.logger.Warn("detected external pin clobber, re-pinning #_sys checkpoint manifest",
					"clobber_msg_id", ev.MsgID, "expected_msg_id", curPin)
				if ref, err := db.transport.PinManifest(ctx, sysTopic, manifestBytes); err == nil {
					db.writeMu.Lock()
					db.lastManifestRef = ref
					db.writeMu.Unlock()
				}
			}
		}
	}
}

// --- Realtime Pub/Sub ---

func (db *DB) Subscribe(table string) (<-chan types.ChangeEvent, func()) {
	if table == "" {
		table = "*"
	}
	ch := make(chan types.ChangeEvent, 128)
	db.subMu.Lock()
	db.nextSub++
	id := db.nextSub
	db.subs[id] = &subscriber{table: table, ch: ch}
	db.subMu.Unlock()

	unsub := func() {
		db.subMu.Lock()
		if sub, ok := db.subs[id]; ok {
			delete(db.subs, id)
			close(sub.ch)
		}
		db.subMu.Unlock()
	}
	return ch, unsub
}

func (db *DB) publishChange(ev types.ChangeEvent) {
	db.subMu.RLock()
	defer db.subMu.RUnlock()
	for _, sub := range db.subs {
		if sub.table == "*" || sub.table == ev.Table {
			select {
			case sub.ch <- ev:
			default:
			}
		}
	}
}

// --- Telemetry ---

func (db *DB) Stats() types.EngineStats {
	snap := db.snapshot.Load()
	db.writeMu.Lock()
	ckptSeq := db.ckptSeq
	lastCkpt := db.lastCheckpointAt
	safeScan := db.computeSafeScanFromLocked()
	db.writeMu.Unlock()

	db.outboxMu.Lock()
	pendingOut := len(db.outboxOrder) + db.outboxInFlightItems
	pendingOutBytes := db.outboxBytes + db.outboxInFlightBytes
	db.outboxMu.Unlock()

	db.delMu.Lock()
	pendingDel := len(db.delQueue)
	db.delMu.Unlock()

	tables := make([]types.TableStats, 0, len(snap.Tables))
	for _, t := range snap.Tables {
		tables = append(tables, types.TableStats{
			Name:     t.Schema.Name,
			TopicID:  t.TopicID,
			RowCount: t.CommittedRowCount(),
			Version:  t.Schema.Version,
			DirtyVer: t.DirtyVer,
			Indexes:  len(t.Indexes),
		})
	}

	return types.EngineStats{
		Epoch:             snap.Epoch,
		CheckpointSeq:     ckptSeq,
		LastCheckpoint:    lastCkpt,
		SafeScanFrom:      safeScan,
		PendingOutbox:     pendingOut,
		PendingOutboxByte: pendingOutBytes,
		PendingDeletes:    pendingDel,
		Fenced:            db.fenced.Load(),
		EncryptionEnabled: db.keyRing.Enabled(),
		PrimaryKeyID:      db.keyRing.PrimaryKeyID(),
		Tables:            tables,
		Bots:              db.transport.BotStats(),
		TransportName:     db.transport.Name(),
		MaxBlobBytes:      db.transport.MaxBlobBytes(),
	}
}

func splitRefTable(ref string) string {
	for i := 0; i < len(ref); i++ {
		if ref[i] == '.' {
			return ref[:i]
		}
	}
	return ref
}

// Ensure compile-time conformance to types.Engine.
var _ types.Engine = (*DB)(nil)
