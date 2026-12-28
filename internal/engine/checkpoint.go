package engine

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"time"

	"tgdb/internal/schema"
	"tgdb/internal/transport"
	"tgdb/internal/types"
)

const (
	manifestMagic = "tgdb_ckpt_v1"
	walMagic      = "wal_v1"
	// Keep each gzipped table shard safely under the 15 MB target (and 20 MB Bot API getFile cap).
	maxShardUncompressedBytes = 12 * 1024 * 1024
)

type shardRow struct {
	ID        string          `json:"id"`
	Ver       uint64          `json:"v"`
	SchemaVer uint32          `json:"sv"`
	CreatedAt int64           `json:"c"`
	UpdatedAt int64           `json:"u"`
	Ref       types.RowRef    `json:"ref"`
	Data      json.RawMessage `json:"d"`
}

// CheckpointNow takes an O(1) CoW snapshot, uploads gzipped shards ONLY for dirty
// tables, swaps the pinned Root Manifest in #_sys, and schedules stale shards for GC.
func (db *DB) CheckpointNow(ctx context.Context) error {
	db.ckptMu.Lock()
	defer db.ckptMu.Unlock()

	// Microsecond lock: capture consistent point-in-time CoW snapshot & safe_scan_from.
	db.writeMu.Lock()
	snap := db.snapshot.Load().CloneDeep()
	safeScanFrom := db.computeSafeScanFromLocked()
	prevShards := make(map[string][]types.ShardRef, len(db.lastShards))
	for k, v := range db.lastShards {
		cp := make([]types.ShardRef, len(v))
		copy(cp, v)
		prevShards[k] = cp
	}
	prevDirty := make(map[string]uint64, len(db.lastCkptDirty))
	for k, v := range db.lastCkptDirty {
		prevDirty[k] = v
	}
	prevManifestMsgID := db.lastManifestRef.MsgID
	prevPrevManifestMsgID := db.prevManifestMsgID
	nextSeq := db.ckptSeq + 1
	db.writeMu.Unlock()

	newShards := make(map[string][]types.ShardRef, len(snap.Tables))
	newDirty := make(map[string]uint64, len(snap.Tables))
	var obsoleteMsgIDs []int64

	// Deterministic table order.
	tableNames := make([]string, 0, len(snap.Tables))
	for name := range snap.Tables {
		tableNames = append(tableNames, name)
	}
	sort.Strings(tableNames)

	for _, name := range tableNames {
		tbl := snap.Tables[name]
		if existing, ok := prevShards[name]; ok && prevDirty[name] == tbl.DirtyVer {
			// Clean table — reuse existing ShardRefs (incremental checkpoint!).
			newShards[name] = existing
			newDirty[name] = tbl.DirtyVer
			continue
		}

		// Dirty table — serialize committed rows into <= maxShardUncompressedBytes gzipped shards.
		shards, err := db.uploadTableShards(ctx, snap.SysTopicID, tbl, nextSeq)
		if err != nil {
			return fmt.Errorf("checkpoint table %q: %w", name, err)
		}
		newShards[name] = shards
		newDirty[name] = tbl.DirtyVer

		if old, ok := prevShards[name]; ok {
			for _, s := range old {
				if s.Ref.MsgID > 0 {
					obsoleteMsgIDs = append(obsoleteMsgIDs, s.Ref.MsgID)
				}
			}
		}
	}

	// Clean up shards of dropped tables.
	for oldName, oldList := range prevShards {
		if _, exists := snap.Tables[oldName]; !exists {
			for _, s := range oldList {
				if s.Ref.MsgID > 0 {
					obsoleteMsgIDs = append(obsoleteMsgIDs, s.Ref.MsgID)
				}
			}
		}
	}

	schemas := make([]*types.TableSchema, 0, len(tableNames))
	seqs := make(map[string]int64, len(tableNames))
	for _, name := range tableNames {
		tbl := snap.Tables[name]
		schemas = append(schemas, tbl.Schema.Clone())
		seqs[name] = tbl.Seq
	}

	// Advance safeScanFrom past any checkpoint shards we just uploaded (if no user writes are in flight)
	// so the next cold boot doesn't needlessly re-scan our own freshly uploaded shard messages.
	db.writeMu.Lock()
	if len(db.inFlightWatermark) == 0 {
		if curMax := db.maxCommittedMsgID.Load(); curMax > safeScanFrom {
			safeScanFrom = curMax
		}
	}
	db.writeMu.Unlock()

	manifest := types.CheckpointManifest{
		Magic:        manifestMagic,
		Epoch:        snap.Epoch,
		Seq:          nextSeq,
		SafeScanFrom: safeScanFrom,
		SysTopicID:   snap.SysTopicID,
		SchemaTopic:  snap.SchemaTopicID,
		StorageTopic: snap.StorageTopicID,
		Timestamp:    time.Now().UTC().UnixNano(),
		Schemas:      schemas,
		Seqs:         seqs,
		Shards:       newShards,
		PrevManifest: prevManifestMsgID,
	}

	manifestBytes, err := json.Marshal(manifest)
	if err != nil {
		return fmt.Errorf("marshal manifest: %w", err)
	}
	ref, err := db.transport.PinManifest(ctx, snap.SysTopicID, manifestBytes)
	if err != nil {
		return fmt.Errorf("pin manifest: %w", err)
	}
	db.recordCommittedMsgID(ref.MsgID)

	// Retain last 2 manifests; GC older manifest + obsolete shards + superseded WAL messages.
	if prevPrevManifestMsgID > 0 && prevPrevManifestMsgID != prevManifestMsgID {
		obsoleteMsgIDs = append(obsoleteMsgIDs, prevPrevManifestMsgID)
	}

	db.writeMu.Lock()
	db.lastShards = newShards
	db.lastCkptDirty = newDirty
	db.prevManifestMsgID = prevManifestMsgID
	db.lastManifestRef = ref
	db.lastManifestBytes = manifestBytes
	db.ckptSeq = nextSeq
	db.lastCheckpointAt = time.Now().UTC()
	db.opsSinceCkpt = 0
	// Collect WAL messages strictly below safeScanFrom for GC.
	var remainingWAL []int64
	for _, wid := range db.walMsgIDs {
		if wid <= safeScanFrom {
			obsoleteMsgIDs = append(obsoleteMsgIDs, wid)
		} else {
			remainingWAL = append(remainingWAL, wid)
		}
	}
	db.walMsgIDs = remainingWAL
	db.writeMu.Unlock()

	if len(obsoleteMsgIDs) > 0 {
		db.enqueueDeletes(obsoleteMsgIDs...)
	}
	return nil
}

func (db *DB) uploadTableShards(ctx context.Context, sysTopicID int64, tbl *TableSnapshot, ckptSeq uint64) ([]types.ShardRef, error) {
	var allRows []shardRow
	tbl.Rows.Scan(func(rec types.RowRecord) bool {
		if rec.State != types.RowCommitted {
			return true
		}
		raw, err := schema.EncodeRowData(rec.Cols)
		if err != nil {
			return true
		}
		allRows = append(allRows, shardRow{
			ID:        rec.ID,
			Ver:       rec.Ver,
			SchemaVer: rec.SchemaVer,
			CreatedAt: rec.CreatedAt,
			UpdatedAt: rec.UpdatedAt,
			Ref:       rec.Ref,
			Data:      raw,
		})
		return true
	})

	if len(allRows) == 0 {
		return nil, nil
	}

	var shards []types.ShardRef
	var batch []shardRow
	estSize := 0
	part := 0

	flushBatch := func() error {
		if len(batch) == 0 {
			return nil
		}
		part++
		rawJSON, err := json.Marshal(batch)
		if err != nil {
			return err
		}
		var gzBuf bytes.Buffer
		gw := gzip.NewWriter(&gzBuf)
		if _, err := gw.Write(rawJSON); err != nil {
			return err
		}
		if err := gw.Close(); err != nil {
			return err
		}
		sum := sha256.Sum256(gzBuf.Bytes())
		name := fmt.Sprintf("ckpt_%d_%s_p%d.json.gz", ckptSeq, tbl.Schema.Name, part)
		caption := fmt.Sprintf(`{"_tgdb":"shard_v1","table":%q,"seq":%d,"part":%d,"rows":%d}`, tbl.Schema.Name, ckptSeq, part, len(batch))
		ref, err := db.transport.UploadBlob(ctx, sysTopicID, name, bytes.NewReader(gzBuf.Bytes()), caption)
		if err != nil {
			return err
		}
		db.recordCommittedMsgID(ref.MsgID)
		shards = append(shards, types.ShardRef{
			Table:    tbl.Schema.Name,
			DirtyVer: tbl.DirtyVer,
			RowCount: len(batch),
			SHA256:   hex.EncodeToString(sum[:]),
			Ref:      ref,
		})
		batch = batch[:0]
		estSize = 0
		return nil
	}

	for _, r := range allRows {
		rowBytes := len(r.Data) + 160
		if len(batch) > 0 && estSize+rowBytes > maxShardUncompressedBytes {
			if err := flushBatch(); err != nil {
				return nil, err
			}
		}
		batch = append(batch, r)
		estSize += rowBytes
	}
	if err := flushBatch(); err != nil {
		return nil, err
	}
	return shards, nil
}

// recoverOrBootstrap loads the pinned Root Manifest, hydrates all table shards,
// replays ScanGap + #_sys WAL entries, increments Epoch, and pins a fresh manifest.
func (db *DB) recoverOrBootstrap(ctx context.Context) error {
	var manifestBytes []byte
	var manifestRef types.RowRef
	var err error

	if db.cfg.CheckpointMsgID > 0 {
		manifestRef = types.RowRef{MsgID: db.cfg.CheckpointMsgID}
		manifestBytes, err = db.transport.FetchPayload(ctx, manifestRef)
	} else {
		manifestBytes, manifestRef, err = db.transport.LoadManifest(ctx)
	}

	if errors.Is(err, types.ErrNotFound) {
		return db.bootstrapFresh(ctx)
	}
	if err != nil {
		return fmt.Errorf("load manifest: %w", err)
	}

	var manifest types.CheckpointManifest
	if err := json.Unmarshal(manifestBytes, &manifest); err != nil || manifest.Magic != manifestMagic {
		return fmt.Errorf("%w: pinned msg %d lacks %s signature (pass --checkpoint-msg-id to recover)",
			types.ErrCheckpointPinClobbered, manifestRef.MsgID, manifestMagic)
	}

	snap := newEmptyDBSnapshot()
	snap.Epoch = manifest.Epoch + 1 // Split-brain epoch fence
	snap.CheckpointSeq = manifest.Seq
	snap.SafeScanFrom = manifest.SafeScanFrom
	snap.SysTopicID = manifest.SysTopicID
	snap.SchemaTopicID = manifest.SchemaTopic
	snap.StorageTopicID = manifest.StorageTopic

	now := time.Now().UTC()
	for _, s := range manifest.Schemas {
		tbl := newTableSnapshot(s, s.TopicID)
		if seq, ok := manifest.Seqs[s.Name]; ok {
			tbl.Seq = seq
		}
		snap.Tables[s.Name] = tbl
	}

	// Hydrate per-table gzipped shards in parallel and preserve each table's checkpointed DirtyVer
	// so clean tables don't get redundantly re-uploaded during recovery checkpointing!
	recoveredDirty := make(map[string]uint64, len(snap.Tables))
	var hydrateMu sync.Mutex
	var hydrateWG sync.WaitGroup
	var hydrateErr error

	for tblName, shardList := range manifest.Shards {
		tbl, ok := snap.Tables[tblName]
		if !ok {
			continue
		}
		if len(shardList) > 0 {
			tbl.DirtyVer = shardList[0].DirtyVer
			recoveredDirty[tblName] = tbl.DirtyVer
		}
		hydrateWG.Add(1)
		go func(name string, table *TableSnapshot, shards []types.ShardRef) {
			defer hydrateWG.Done()
			for _, sh := range shards {
				if err := db.loadTableShard(ctx, table, sh, now); err != nil {
					hydrateMu.Lock()
					if hydrateErr == nil {
						hydrateErr = fmt.Errorf("hydrate shard %s (msg %d): %w", name, sh.Ref.MsgID, err)
					}
					hydrateMu.Unlock()
					return
				}
			}
			rebuildTableIndexes(table)
		}(tblName, tbl, shardList)
	}
	hydrateWG.Wait()
	if hydrateErr != nil {
		return hydrateErr
	}

	// Replay crash gap (ScanGap from SafeScanFrom..head).
	// If SafeScanFrom immediately precedes manifestRef.MsgID (clean quiescent checkpoint),
	// we can skip scanning the manifest itself (already loaded above).
	scanFrom := manifest.SafeScanFrom
	if manifestRef.MsgID > 0 && manifest.SafeScanFrom+1 == manifestRef.MsgID {
		scanFrom = manifestRef.MsgID
	}
	rawMsgs, headMsgID, err := db.transport.ScanGap(ctx, snap.SysTopicID, scanFrom)
	if err != nil {
		return fmt.Errorf("scan gap from %d: %w", manifest.SafeScanFrom, err)
	}
	staleMsgIDs, dirtyTables, err := db.replayGapMessages(ctx, snap, rawMsgs, now)
	if err != nil {
		return fmt.Errorf("replay gap: %w", err)
	}

	// Rebuild secondary indexes & reconcile serial high-water marks; only bump DirtyVer on tables changed in gap!
	for name, tbl := range snap.Tables {
		if dirtyTables[name] {
			rebuildTableIndexes(tbl)
			reconcileSerialHighWater(tbl)
			tbl.DirtyVer++
		} else {
			reconcileSerialHighWater(tbl)
		}
	}

	db.snapshot.Store(snap)
	db.recordCommittedMsgID(headMsgID)
	db.recordCommittedMsgID(manifestRef.MsgID)

	db.writeMu.Lock()
	db.lastShards = manifest.Shards
	db.lastCkptDirty = recoveredDirty
	db.lastManifestRef = manifestRef
	db.lastManifestBytes = manifestBytes
	db.prevManifestMsgID = manifest.PrevManifest
	db.ckptSeq = manifest.Seq
	db.writeMu.Unlock()

	if len(staleMsgIDs) > 0 {
		db.enqueueDeletes(staleMsgIDs...)
	}

	// Pin recovery checkpoint immediately to commit the bumped Epoch & replayed gap.
	return db.CheckpointNow(ctx)
}

func (db *DB) bootstrapFresh(ctx context.Context) error {
	sysTopic, err := db.transport.CreateTopic(ctx, "#_sys")
	if err != nil {
		return fmt.Errorf("create #_sys topic: %w", err)
	}
	schemaTopic, err := db.transport.CreateTopic(ctx, "#_schema")
	if err != nil {
		return fmt.Errorf("create #_schema topic: %w", err)
	}
	storageTopic, err := db.transport.CreateTopic(ctx, "#_storage")
	if err != nil {
		return fmt.Errorf("create #_storage topic: %w", err)
	}

	snap := newEmptyDBSnapshot()
	snap.Epoch = 1
	snap.SysTopicID = sysTopic
	snap.SchemaTopicID = schemaTopic
	snap.StorageTopicID = storageTopic
	db.snapshot.Store(snap)

	return db.CheckpointNow(ctx)
}

func (db *DB) loadTableShard(ctx context.Context, tbl *TableSnapshot, sh types.ShardRef, now time.Time) error {
	rc, err := db.transport.DownloadBlob(ctx, sh.Ref)
	if err != nil {
		return err
	}
	defer rc.Close()

	compressed, err := io.ReadAll(rc)
	if err != nil {
		return err
	}
	if sh.SHA256 != "" {
		sum := sha256.Sum256(compressed)
		if hex.EncodeToString(sum[:]) != sh.SHA256 {
			return fmt.Errorf("shard sha256 mismatch for table %q msg %d", tbl.Schema.Name, sh.Ref.MsgID)
		}
	}
	gr, err := gzip.NewReader(bytes.NewReader(compressed))
	if err != nil {
		return err
	}
	defer gr.Close()

	var rows []shardRow
	if err := json.NewDecoder(gr).Decode(&rows); err != nil {
		return err
	}

	for _, r := range rows {
		cols, err := schema.DecodeEnvelopeData(tbl.Schema, r.Data, now)
		if err != nil {
			return err
		}
		tbl.Rows.Set(types.RowRecord{
			ID:        r.ID,
			Ver:       r.Ver,
			SchemaVer: r.SchemaVer,
			CreatedAt: r.CreatedAt,
			UpdatedAt: r.UpdatedAt,
			Ref:       r.Ref,
			State:     types.RowCommitted,
			Cols:      cols,
		})
	}
	return nil
}

func (db *DB) replayGapMessages(ctx context.Context, snap *DBSnapshot, msgs []transport.RawMessage, now time.Time) ([]int64, map[string]bool, error) {
	var staleMsgIDs []int64
	var walEntries []types.WALEntry
	dirtyTables := make(map[string]bool)

	applyEnvelope := func(env types.Envelope, ref types.RowRef) error {
		tbl, ok := snap.Tables[env.Table]
		if !ok {
			return nil
		}
		if existing, exists := tbl.Rows.Get(types.RowRecord{ID: env.ID}); exists {
			if existing.Ver > env.Ver || (existing.Ver == env.Ver && existing.Ref.MsgID >= ref.MsgID) {
				if existing.Ref.MsgID != ref.MsgID {
					staleMsgIDs = append(staleMsgIDs, ref.MsgID)
				}
				return nil
			}
			if existing.Ref.MsgID > 0 && existing.Ref.MsgID != ref.MsgID {
				staleMsgIDs = append(staleMsgIDs, existing.Ref.MsgID)
			}
		}
		cols, err := schema.DecodeEnvelopeData(tbl.Schema, env.Data, now)
		if err != nil {
			return err
		}
		ref.TopicID = tbl.TopicID
		if env.BotID != 0 {
			ref.BotID = env.BotID
		}
		tbl.Rows.Set(types.RowRecord{
			ID:        env.ID,
			Ver:       env.Ver,
			SchemaVer: env.SchemaVer,
			CreatedAt: env.CreatedAt,
			UpdatedAt: env.UpdatedAt,
			Ref:       ref,
			State:     types.RowCommitted,
			Cols:      cols,
		})
		dirtyTables[env.Table] = true
		return nil
	}

	for _, m := range msgs {
		text := strings.TrimSpace(m.Text)
		if !m.IsDoc && text != "" {
			// Check for WAL batch.
			if strings.Contains(text, `"_tgdb":"wal_v1"`) {
				var wb types.WALBatch
				if err := json.Unmarshal([]byte(text), &wb); err == nil && wb.Magic == walMagic {
					walEntries = append(walEntries, wb.Entries...)
					continue
				}
			}
			// Skip manifests or non-row system messages.
			if strings.Contains(text, `"_tgdb":`) {
				continue
			}
			var env types.Envelope
			if err := json.Unmarshal([]byte(text), &env); err == nil && env.Table != "" && env.ID != "" {
				ref := types.RowRef{MsgID: m.MsgID, BotID: m.BotID}
				if err := applyEnvelope(env, ref); err != nil {
					return nil, nil, err
				}
			}
			continue
		}

		// Document row overflow (inspect compact caption before downloading!).
		if m.IsDoc && m.Caption != "" {
			if strings.Contains(m.Caption, `"_tgdb":`) {
				continue // shard or storage blob
			}
			var capMeta types.DocCaption
			if err := json.Unmarshal([]byte(m.Caption), &capMeta); err == nil && capMeta.IsDoc && capMeta.Table != "" {
				tbl, ok := snap.Tables[capMeta.Table]
				if !ok {
					continue
				}
				if existing, exists := tbl.Rows.Get(types.RowRecord{ID: capMeta.ID}); exists {
					if existing.Ver > capMeta.Ver || (existing.Ver == capMeta.Ver && existing.Ref.MsgID >= m.MsgID) {
						continue
					}
				}
				ref := types.RowRef{MsgID: m.MsgID, BotID: m.BotID, FileID: m.FileID, IsDoc: true}
				raw, err := db.transport.FetchPayload(ctx, ref)
				if err != nil {
					if errors.Is(err, types.ErrNotFound) {
						continue
					}
					return nil, nil, err
				}
				var env types.Envelope
				if err := json.Unmarshal(raw, &env); err == nil && env.Table != "" {
					if err := applyEnvelope(env, ref); err != nil {
						return nil, nil, err
					}
				}
			}
		}
	}

	// Replay #_sys delta WAL entries (in-place edits & deletes).
	for _, we := range walEntries {
		tbl, ok := snap.Tables[we.Table]
		if !ok {
			continue
		}
		existing, exists := tbl.Rows.Get(types.RowRecord{ID: we.ID})
		switch we.Op {
		case "del":
			if exists && we.Ver >= existing.Ver {
				tbl.Rows.Delete(types.RowRecord{ID: we.ID})
				dirtyTables[we.Table] = true
				if existing.Ref.MsgID > 0 {
					staleMsgIDs = append(staleMsgIDs, existing.Ref.MsgID)
				}
			}
		case "upd":
			if exists && existing.Ver >= we.Ver {
				continue
			}
			ref := types.RowRef{
				TopicID: tbl.TopicID,
				MsgID:   we.MsgID,
				BotID:   we.BotID,
				FileID:  we.FileID,
				IsDoc:   we.IsDoc,
			}
			raw, err := db.transport.FetchPayload(ctx, ref)
			if err != nil {
				if errors.Is(err, types.ErrNotFound) {
					continue
				}
				return nil, nil, err
			}
			var env types.Envelope
			if err := json.Unmarshal(raw, &env); err == nil && env.Table != "" {
				if err := applyEnvelope(env, ref); err != nil {
					return nil, nil, err
				}
			}
		}
	}

	return staleMsgIDs, dirtyTables, nil
}

func reconcileSerialHighWater(tbl *TableSnapshot) {
	pkCol := tbl.Schema.PrimaryKeyColumn()
	if pkCol == nil || pkCol.Type != types.ColSerial {
		return
	}
	var maxSeen int64
	tbl.Rows.Scan(func(rec types.RowRecord) bool {
		if v, ok := rec.Cols[pkCol.Name]; ok && v.Kind == types.ValInt && v.Int > maxSeen {
			maxSeen = v.Int
		}
		return true
	})
	if maxSeen > tbl.Seq {
		tbl.Seq = maxSeen
	}
}
