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

	"tgdb/internal/schema"
	"tgdb/internal/transport"
	"tgdb/internal/types"
)

// Config controls TGDB Engine runtime behavior and checkpointing cadence.
type Config struct {
	CheckpointInterval     time.Duration
	CheckpointOpsThreshold int
	AsyncFlushInterval     time.Duration
	DeleteBatchInterval    time.Duration
	CheckpointMsgID        int64 // optional explicit manifest message ID recovery override
	Logger                 *slog.Logger
}

func (c Config) withDefaults() Config {
	if c.CheckpointInterval <= 0 {
		c.CheckpointInterval = 30 * time.Second
	}
	if c.CheckpointOpsThreshold <= 0 {
		c.CheckpointOpsThreshold = 40
	}
	if c.AsyncFlushInterval <= 0 {
		c.AsyncFlushInterval = 250 * time.Millisecond
	}
	if c.DeleteBatchInterval <= 0 {
		c.DeleteBatchInterval = 1 * time.Second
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

type outboxItem struct {
	kind   outboxOpKind
	table  string
	rec    types.RowRecord
	oldRef types.RowRef
}

type subscriber struct {
	table string
	ch    chan types.ChangeEvent
}

// DB is the core TGDB engine implementing types.Engine.
type DB struct {
	cfg       Config
	transport transport.Transport
	logger    *slog.Logger

	snapshot atomic.Pointer[DBSnapshot]

	// writeMu protects brief microsecond state transitions (NEVER held across Telegram I/O).
	writeMu sync.Mutex
	ckptMu  sync.Mutex

	// Watermark tracking for safe multi-bot crash recovery.
	nextInFlightID    uint64
	inFlightWatermark map[uint64]int64
	maxCommittedMsgID atomic.Int64

	// Checkpoint state
	lastShards        map[string][]types.ShardRef
	lastCkptDirty     map[string]uint64
	lastManifestRef   types.RowRef
	lastManifestBytes []byte
	prevManifestMsgID int64
	ckptSeq           uint64
	lastCheckpointAt  time.Time
	opsSinceCkpt      int
	walMsgIDs         []int64

	// Async coalescing outbox (keyed by (table, id) to collapse rapid PATCHes)
	outboxMu    sync.Mutex
	outboxMap   map[outboxKey]*outboxItem
	outboxOrder []outboxKey
	outboxWake  chan struct{}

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
		logger:            cfg.Logger,
		inFlightWatermark: make(map[uint64]int64),
		lastShards:        make(map[string][]types.ShardRef),
		lastCkptDirty:     make(map[string]uint64),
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

// Close flushes pending async writes, WAL entries, deletes, and takes a final checkpoint.
func (db *DB) Close(ctx context.Context) error {
	if !db.opened.Swap(false) {
		return nil
	}
	if db.cancel != nil {
		db.cancel()
	}
	db.wg.Wait()

	// Drain any remaining async outbox, WAL, and delete batches gracefully.
	db.flushOutboxOnce(ctx)
	db.flushWALOnce(ctx)
	db.flushDeletesOnce(ctx)
	return db.CheckpointNow(ctx)
}

func (db *DB) StorageTopicID() int64 {
	return db.snapshot.Load().StorageTopicID
}

// --- Watermark helpers ---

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

// --- DDL Operations ---

func (db *DB) CreateTable(ctx context.Context, s types.TableSchema) (*types.TableSchema, error) {
	if err := schema.ValidateTableSchema(&s); err != nil {
		return nil, err
	}

	db.writeMu.Lock()
	cur := db.snapshot.Load()
	if _, exists := cur.Tables[s.Name]; exists {
		db.writeMu.Unlock()
		return nil, fmt.Errorf("%w: %q", types.ErrTableExists, s.Name)
	}
	// Validate any foreign key target tables exist.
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

	// Telegram I/O outside lock: create Forum Topic for the table.
	topicID, err := db.transport.CreateTopic(ctx, "#"+s.Name)
	if err != nil {
		return nil, fmt.Errorf("create table topic: %w", err)
	}

	now := time.Now().UTC().UnixNano()
	s.Version = 1
	s.TopicID = topicID
	s.CreatedAt = now
	s.UpdatedAt = now

	// Post schema record in #_schema and summary header in the table topic (best-effort informational).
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

	// DDL forces immediate incremental manifest checkpoint so recovery never needs DDL replay.
	if err := db.CheckpointNow(ctx); err != nil {
		db.logger.Warn("post-DDL checkpoint failed", "table", s.Name, "err", err)
	}
	return s.Clone(), nil
}

func (db *DB) AlterTable(ctx context.Context, table string, patch types.SchemaPatch) (*types.TableSchema, error) {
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
	nextSchema.UpdatedAt = time.Now().UTC().UnixNano()

	// Eagerly validate tightening constraints (NOT NULL without default, UNIQUE, FK) against existing rows.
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
		nextTbl.Rows.Set(rec)
	}

	// Rebuild secondary indexes and verify UNIQUE constraints eagerly.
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
	db.snapshot.Store(nextSnap)
	db.writeMu.Unlock()

	schemaBytes, _ := json.Marshal(map[string]any{"_tgdb": "schema_v1", "schema": nextSchema})
	if ref, err := db.transport.PutRow(ctx, schemaTopicID, schemaBytes, ""); err == nil {
		db.recordCommittedMsgID(ref.MsgID)
	}
	if err := db.CheckpointNow(ctx); err != nil {
		db.logger.Warn("post-ALTER checkpoint failed", "table", table, "err", err)
	}
	return nextSchema.Clone(), nil
}

func (db *DB) DropTable(ctx context.Context, table string) error {
	db.writeMu.Lock()
	cur := db.snapshot.Load()
	tbl, ok := cur.Tables[table]
	if !ok {
		db.writeMu.Unlock()
		return fmt.Errorf("%w: %q", types.ErrTableNotFound, table)
	}
	// Reject DROP TABLE if another table has an FK pointing to it.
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

func (db *DB) Query(_ context.Context, q types.QueryPlan) (types.QueryResult, error) {
	snap := db.snapshot.Load()
	return ExecuteQuery(snap, q)
}

// --- DML: INSERT / UPDATE / DELETE ---

func (db *DB) Insert(ctx context.Context, table string, rows []map[string]any, opts types.WriteOpts) ([]types.RowRecord, error) {
	if len(rows) == 0 {
		return nil, nil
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
	cur := db.snapshot.Load()
	nextSnap, nextTbl, ok := cur.CloneWithTable(table)
	if !ok {
		db.writeMu.Unlock()
		return nil, fmt.Errorf("%w: %q", types.ErrTableNotFound, table)
	}

	preps := make([]prepared, 0, len(rows))
	for _, input := range rows {
		pk, cols, err := schema.PrepareInsertRow(nextTbl.Schema, input, now, func() int64 {
			nextTbl.Seq++
			return nextTbl.Seq
		})
		if err != nil {
			db.writeMu.Unlock()
			return nil, err
		}
		if err := checkUniqueConstraints(nextTbl, pk, cols, ""); err != nil {
			db.writeMu.Unlock()
			return nil, err
		}
		if err := checkForeignKeysOnWrite(nextSnap, nextTbl.Schema, cols); err != nil {
			db.writeMu.Unlock()
			return nil, err
		}

		dataJSON, err := schema.EncodeRowData(cols)
		if err != nil {
			db.writeMu.Unlock()
			return nil, err
		}
		env := types.Envelope{
			Table:     table,
			ID:        pk,
			Ver:       1,
			SchemaVer: nextTbl.Schema.Version,
			CreatedAt: nowNS,
			UpdatedAt: nowNS,
			Data:      dataJSON,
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
		})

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
		nextTbl.Rows.Set(rec)
		indexInsertRow(nextTbl, rec)
		nextTbl.DirtyVer++

		var inf uint64
		if opts.Durability == types.DurabilitySync {
			inf = db.beginInFlightLocked()
		}
		preps = append(preps, prepared{rec: rec, payload: payload, caption: string(capJSON), inFlight: inf})
	}

	db.snapshot.Store(nextSnap)
	if opts.Durability == types.DurabilityAsync {
		db.opsSinceCkpt += len(preps)
	}
	db.writeMu.Unlock()

	// Async path: enqueue into coalescing outbox, emit realtime, return immediately.
	if opts.Durability == types.DurabilityAsync {
		out := make([]types.RowRecord, len(preps))
		for i, p := range preps {
			db.enqueueOutbox(outboxItem{kind: outboxUpsert, table: table, rec: p.rec})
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
	var failedIdx int = -1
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

	// Phase 3 (microsecond lock): commit succeeded rows, roll back failed/unattempted reservations.
	db.writeMu.Lock()
	cur = db.snapshot.Load()
	commitSnap, commitTbl, exists := cur.CloneWithTable(table)
	if exists {
		for _, rec := range committed {
			commitTbl.Rows.Set(rec)
			commitTbl.DirtyVer++
		}
		if failedIdx >= 0 {
			for i := failedIdx; i < len(preps); i++ {
				r := preps[i].rec
				commitTbl.Rows.Delete(types.RowRecord{ID: r.ID})
				indexDeleteRow(commitTbl, r)
				commitTbl.DirtyVer++
			}
		}
		db.snapshot.Store(commitSnap)
	}
	for _, p := range preps {
		db.endInFlightLocked(p.inFlight)
	}
	db.opsSinceCkpt += len(committed)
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
	now := time.Now().UTC()
	nowNS := now.UnixNano()

	type pendingUpd struct {
		oldRec   types.RowRecord
		newRec   types.RowRecord
		payload  []byte
		caption  string
		inFlight uint64
	}

	// Phase 1 (microsecond lock): find matching rows, validate patch + UNIQUE + FK + optimistic _v.
	db.writeMu.Lock()
	cur := db.snapshot.Load()
	res, err := ExecuteQuery(cur, types.QueryPlan{Table: table, Filters: filters})
	if err != nil {
		db.writeMu.Unlock()
		return nil, err
	}
	if len(res.Rows) == 0 {
		db.writeMu.Unlock()
		return nil, nil
	}

	nextSnap, nextTbl, _ := cur.CloneWithTable(table)
	sysTopicID := cur.SysTopicID
	epoch := cur.Epoch
	upds := make([]pendingUpd, 0, len(res.Rows))

	for _, oldRec := range res.Rows {
		if opts.ExpectedVersion != nil && oldRec.Ver != *opts.ExpectedVersion {
			db.writeMu.Unlock()
			return nil, fmt.Errorf("%w: optimistic lock mismatch on %s.%s (expected v%d, actual v%d)",
				types.ErrConflict, table, oldRec.ID, *opts.ExpectedVersion, oldRec.Ver)
		}
		nextCols, err := schema.PrepareUpdateRow(nextTbl.Schema, oldRec.Cols, patch)
		if err != nil {
			db.writeMu.Unlock()
			return nil, err
		}
		if err := checkUniqueConstraints(nextTbl, oldRec.ID, nextCols, oldRec.ID); err != nil {
			db.writeMu.Unlock()
			return nil, err
		}
		if err := checkForeignKeysOnWrite(nextSnap, nextTbl.Schema, nextCols); err != nil {
			db.writeMu.Unlock()
			return nil, err
		}

		newVer := oldRec.Ver + 1
		dataJSON, err := schema.EncodeRowData(nextCols)
		if err != nil {
			db.writeMu.Unlock()
			return nil, err
		}
		env := types.Envelope{
			Table:     table,
			ID:        oldRec.ID,
			Ver:       newVer,
			SchemaVer: nextTbl.Schema.Version,
			BotID:     oldRec.Ref.BotID,
			CreatedAt: oldRec.CreatedAt,
			UpdatedAt: nowNS,
			Data:      dataJSON,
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
			Ver:       newVer,
			SchemaVer: nextTbl.Schema.Version,
			IsDoc:     true,
		})

		newRec := types.RowRecord{
			ID:        oldRec.ID,
			Ver:       newVer,
			SchemaVer: nextTbl.Schema.Version,
			CreatedAt: oldRec.CreatedAt,
			UpdatedAt: nowNS,
			Ref:       oldRec.Ref,
			State:     types.RowCommitted,
			Cols:      nextCols,
		}

		// Apply in-memory immediately for async; for sync we also update index reservations
		// and roll back cleanly if Telegram I/O fails.
		indexDeleteRow(nextTbl, oldRec)
		nextTbl.Rows.Set(newRec)
		indexInsertRow(nextTbl, newRec)
		nextTbl.DirtyVer++

		var inf uint64
		if opts.Durability == types.DurabilitySync {
			inf = db.beginInFlightLocked()
		}
		upds = append(upds, pendingUpd{
			oldRec:   oldRec,
			newRec:   newRec,
			payload:  payload,
			caption:  string(capJSON),
			inFlight: inf,
		})
	}

	db.snapshot.Store(nextSnap)
	if opts.Durability == types.DurabilityAsync {
		db.opsSinceCkpt += len(upds)
	}
	db.writeMu.Unlock()

	if opts.Durability == types.DurabilityAsync {
		out := make([]types.RowRecord, len(upds))
		for i, u := range upds {
			db.enqueueOutbox(outboxItem{kind: outboxUpsert, table: table, rec: u.newRec, oldRef: u.oldRec.Ref})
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

	// Phase 2 (NO lock): Telegram Hybrid Edit / CoW Re-home + minimal WAL on in-place edits.
	var walEntries []types.WALEntry
	var obsoleteMsgIDs []int64
	succeeded := make([]pendingUpd, 0, len(upds))
	var failedIdx = -1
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
			failedIdx = i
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
			// In-place edit leaves no new msg_id: record compact pointer in #_sys WAL.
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

	if len(walEntries) > 0 {
		if err := db.writeWALBatch(ctx, sysTopicID, epoch, walEntries); err != nil {
			db.logger.Warn("sync WAL flush failed", "table", table, "err", err)
		}
	}
	if len(obsoleteMsgIDs) > 0 {
		db.enqueueDeletes(obsoleteMsgIDs...)
	}

	// Phase 3 (microsecond lock): update RowRefs for succeeded rows, revert failed ones.
	db.writeMu.Lock()
	cur = db.snapshot.Load()
	commitSnap, commitTbl, exists := cur.CloneWithTable(table)
	if exists {
		for _, u := range succeeded {
			commitTbl.Rows.Set(u.newRec)
			commitTbl.DirtyVer++
		}
		if failedIdx >= 0 {
			for i := failedIdx; i < len(upds); i++ {
				u := upds[i]
				indexDeleteRow(commitTbl, u.newRec)
				commitTbl.Rows.Set(u.oldRec)
				indexInsertRow(commitTbl, u.oldRec)
				commitTbl.DirtyVer++
			}
		}
		db.snapshot.Store(commitSnap)
	}
	for _, u := range upds {
		db.endInFlightLocked(u.inFlight)
	}
	db.opsSinceCkpt += len(succeeded)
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
	nowNS := time.Now().UTC().UnixNano()

	db.writeMu.Lock()
	cur := db.snapshot.Load()
	res, err := ExecuteQuery(cur, types.QueryPlan{Table: table, Filters: filters})
	if err != nil {
		db.writeMu.Unlock()
		return nil, err
	}
	if len(res.Rows) == 0 {
		db.writeMu.Unlock()
		return nil, nil
	}

	// Enforce v1 FK RESTRICT before deleting.
	for _, rec := range res.Rows {
		if err := checkForeignKeysOnDelete(cur, table, rec); err != nil {
			db.writeMu.Unlock()
			return nil, err
		}
	}

	nextSnap, nextTbl, _ := cur.CloneWithTable(table)
	sysTopicID := cur.SysTopicID
	epoch := cur.Epoch

	for _, rec := range res.Rows {
		nextTbl.Rows.Delete(types.RowRecord{ID: rec.ID})
		indexDeleteRow(nextTbl, rec)
		nextTbl.DirtyVer++
	}
	db.snapshot.Store(nextSnap)
	db.opsSinceCkpt += len(res.Rows)
	db.writeMu.Unlock()

	if opts.Durability == types.DurabilityAsync {
		for _, rec := range res.Rows {
			db.enqueueOutbox(outboxItem{kind: outboxDelete, table: table, rec: rec, oldRef: rec.Ref})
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

	// Sync delete: write compact WAL tombstones + delete row messages on Telegram.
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
		return res.Rows, err
	}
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

// --- Background Workers: Async Outbox, WAL Batcher, Delete GC, Checkpointer, Pin Watcher ---

func (db *DB) enqueueOutbox(item outboxItem) {
	key := outboxKey{table: item.table, id: item.rec.ID}
	db.outboxMu.Lock()
	if existing, ok := db.outboxMap[key]; ok {
		// Preserve the physical Telegram RowRef from the earlier un-flushed item if needed.
		if item.oldRef.MsgID == 0 && existing.oldRef.MsgID > 0 {
			item.oldRef = existing.oldRef
		}
		if item.rec.Ref.MsgID == 0 && existing.rec.Ref.MsgID > 0 {
			item.rec.Ref = existing.rec.Ref
		}
		db.outboxMap[key] = &item
	} else {
		db.outboxMap[key] = &item
		db.outboxOrder = append(db.outboxOrder, key)
	}
	db.outboxMu.Unlock()

	select {
	case db.outboxWake <- struct{}{}:
	default:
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

func (db *DB) flushOutboxOnce(ctx context.Context) {
	db.outboxMu.Lock()
	if len(db.outboxOrder) == 0 {
		db.outboxMu.Unlock()
		return
	}
	items := make([]outboxItem, 0, len(db.outboxOrder))
	for _, k := range db.outboxOrder {
		if it, ok := db.outboxMap[k]; ok {
			items = append(items, *it)
		}
	}
	db.outboxMap = make(map[outboxKey]*outboxItem)
	db.outboxOrder = db.outboxOrder[:0]
	db.outboxMu.Unlock()

	for _, it := range items {
		if err := db.flushSingleOutboxItem(ctx, it); err != nil {
			db.logger.Warn("async outbox flush failed, requeueing", "table", it.table, "id", it.rec.ID, "err", err)
			db.enqueueOutbox(it)
		}
	}
}

func (db *DB) flushSingleOutboxItem(ctx context.Context, it outboxItem) error {
	if it.kind == outboxDelete {
		db.enqueueWAL(types.WALEntry{
			Op:    "del",
			Table: it.table,
			ID:    it.rec.ID,
			Ver:   it.rec.Ver + 1,
			MsgID: it.oldRef.MsgID,
		})
		if it.oldRef.MsgID > 0 {
			db.enqueueDeletes(it.oldRef.MsgID)
		}
		return nil
	}

	// Re-read current record Ref in case an earlier flush populated MsgID.
	snap := db.snapshot.Load()
	tbl, ok := snap.Tables[it.table]
	if !ok {
		return nil
	}
	curRec, exists := tbl.Rows.Get(types.RowRecord{ID: it.rec.ID})
	if !exists {
		return nil // deleted since enqueued
	}
	if curRec.Ver > it.rec.Ver {
		it.rec = curRec
	}

	dataJSON, err := schema.EncodeRowData(it.rec.Cols)
	if err != nil {
		return err
	}
	env := types.Envelope{
		Table:     it.table,
		ID:        it.rec.ID,
		Ver:       it.rec.Ver,
		SchemaVer: it.rec.SchemaVer,
		BotID:     curRec.Ref.BotID,
		CreatedAt: it.rec.CreatedAt,
		UpdatedAt: it.rec.UpdatedAt,
		Data:      dataJSON,
	}
	payload, err := json.Marshal(env)
	if err != nil {
		return err
	}
	capJSON, _ := json.Marshal(types.DocCaption{
		Table:     it.table,
		ID:        it.rec.ID,
		Ver:       it.rec.Ver,
		SchemaVer: it.rec.SchemaVer,
		IsDoc:     true,
	})

	var newRef types.RowRef
	var rehomed bool
	if curRec.Ref.MsgID == 0 {
		newRef, err = db.transport.PutRow(ctx, tbl.TopicID, payload, string(capJSON))
		rehomed = true
	} else {
		newRef, rehomed, err = db.transport.UpdateRow(ctx, curRec.Ref, payload, string(capJSON))
	}
	if err != nil {
		return err
	}
	db.recordCommittedMsgID(newRef.MsgID)

	if rehomed && curRec.Ref.MsgID > 0 && curRec.Ref.MsgID != newRef.MsgID {
		db.enqueueDeletes(curRec.Ref.MsgID)
	} else if !rehomed {
		db.enqueueWAL(types.WALEntry{
			Op:      "upd",
			Table:   it.table,
			ID:      it.rec.ID,
			Ver:     it.rec.Ver,
			MsgID:   newRef.MsgID,
			BotID:   newRef.BotID,
			TopicID: newRef.TopicID,
			IsDoc:   newRef.IsDoc,
			FileID:  newRef.FileID,
		})
	}

	// Attach physical RowRef to in-memory record.
	db.writeMu.Lock()
	live := db.snapshot.Load()
	if nextSnap, nextTbl, ok := live.CloneWithTable(it.table); ok {
		if latest, found := nextTbl.Rows.Get(types.RowRecord{ID: it.rec.ID}); found {
			latest.Ref = newRef
			nextTbl.Rows.Set(latest)
			nextTbl.DirtyVer++
			db.snapshot.Store(nextSnap)
		}
	}
	db.writeMu.Unlock()
	return nil
}

func (db *DB) enqueueWAL(entry types.WALEntry) {
	db.walMu.Lock()
	db.walQueue = append(db.walQueue, entry)
	db.walMu.Unlock()
}

func (db *DB) flushWALOnce(ctx context.Context) {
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
	wb := types.WALBatch{
		Magic:   walMagic,
		Epoch:   epoch,
		Entries: entries,
	}
	b, err := json.Marshal(wb)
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
	db.delMu.Lock()
	db.delQueue = append(db.delQueue, ids...)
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
	// Deduplicate and take up to 100 IDs (Bot API 7.0 deleteMessages limit).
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
			db.logger.Warn("batch deleteMessages failed", "count", len(batch), "err", err)
		}
	}
}

func (db *DB) runCheckpointer(ctx context.Context) {
	defer db.wg.Done()
	ticker := time.NewTicker(db.cfg.CheckpointInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			db.writeMu.Lock()
			ops := db.opsSinceCkpt
			db.writeMu.Unlock()
			if ops > 0 {
				if err := db.CheckpointNow(ctx); err != nil {
					db.logger.Warn("periodic checkpoint failed", "err", err)
				}
			}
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
			if ev.Type == transport.EventPinChanged {
				db.writeMu.Lock()
				curPin := db.lastManifestRef.MsgID
				manifestBytes := db.lastManifestBytes
				sysTopic := db.snapshot.Load().SysTopicID
				db.writeMu.Unlock()

				if ev.MsgID > curPin && !strings.Contains(ev.Text, manifestMagic) && len(manifestBytes) > 0 {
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
				// Slow consumer drop policy: never stall database writes!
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
	pendingOut := len(db.outboxOrder)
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
		Epoch:          snap.Epoch,
		CheckpointSeq:  ckptSeq,
		LastCheckpoint: lastCkpt,
		SafeScanFrom:   safeScan,
		PendingOutbox:  pendingOut,
		PendingDeletes: pendingDel,
		Tables:         tables,
		Bots:           db.transport.BotStats(),
		TransportName:  db.transport.Name(),
		MaxBlobBytes:   db.transport.MaxBlobBytes(),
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
