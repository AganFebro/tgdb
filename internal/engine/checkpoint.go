package engine

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/base64"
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

// --- Envelope & WAL Encryption Helpers ---

func rowAAD(table, id string, ver uint64, sv uint32, kid string) []byte {
	return []byte(fmt.Sprintf("row_v1|%s|%s|%d|%d|%s", table, id, ver, sv, kid))
}

func walAAD(magic string, epoch uint64, txID, kid string) []byte {
	return []byte(fmt.Sprintf("%s|%d|%s|%s", magic, epoch, txID, kid))
}

func shardAAD(table string, ckptSeq uint64, part int, dirtyVer uint64, kid string) []byte {
	return []byte(fmt.Sprintf("shard_v1|%s|%d|%d|%d|%s", table, ckptSeq, part, dirtyVer, kid))
}

// buildRowEnvelope encodes a RowRecord into a wire Envelope, encrypting Data with
// HKDF + AES-256-GCM (AAD-bound to routing headers) when KeyRing is enabled.
func (db *DB) buildRowEnvelope(table string, rec types.RowRecord) (types.Envelope, error) {
	dataJSON, err := schema.EncodeRowData(rec.Cols)
	if err != nil {
		return types.Envelope{}, err
	}
	env := types.Envelope{
		Table:     table,
		ID:        rec.ID,
		Ver:       rec.Ver,
		SchemaVer: rec.SchemaVer,
		BotID:     rec.Ref.BotID,
		CreatedAt: rec.CreatedAt,
		UpdatedAt: rec.UpdatedAt,
	}
	if db.keyRing.Enabled() {
		kid := db.keyRing.PrimaryKeyID()
		aad := rowAAD(env.Table, env.ID, env.Ver, env.SchemaVer, kid)
		actualKid, ct, err := db.keyRing.Encrypt("row", aad, dataJSON)
		if err != nil {
			return types.Envelope{}, err
		}
		env.Enc = 1
		env.KeyID = actualKid
		env.Ciphertext = base64.StdEncoding.EncodeToString(ct)
	} else {
		env.Data = dataJSON
	}
	return env, nil
}

// decodeRowEnvelopeData extracts (and decrypts if Enc == 1) the JSON data bytes from an Envelope.
func (db *DB) decodeRowEnvelopeData(env types.Envelope) ([]byte, error) {
	if env.Enc == 1 {
		ct, err := base64.StdEncoding.DecodeString(env.Ciphertext)
		if err != nil {
			return nil, fmt.Errorf("decode encrypted row %s.%s: %w", env.Table, env.ID, err)
		}
		aad := rowAAD(env.Table, env.ID, env.Ver, env.SchemaVer, env.KeyID)
		return db.keyRing.Decrypt("row", env.KeyID, aad, ct)
	}
	return env.Data, nil
}

// encodeWALBatch marshals a wal_v1 or tx_v1 batch, encrypting Entries when KeyRing is enabled.
func (db *DB) encodeWALBatch(magic string, epoch uint64, txID string, entries []types.WALEntry) ([]byte, error) {
	wb := types.WALBatch{
		Magic: magic,
		Epoch: epoch,
		TxID:  txID,
	}
	if db.keyRing.Enabled() {
		plainEntries, err := json.Marshal(entries)
		if err != nil {
			return nil, err
		}
		kid := db.keyRing.PrimaryKeyID()
		aad := walAAD(magic, epoch, txID, kid)
		actualKid, ct, err := db.keyRing.Encrypt("wal", aad, plainEntries)
		if err != nil {
			return nil, err
		}
		wb.Enc = 1
		wb.KeyID = actualKid
		wb.Ciphertext = base64.StdEncoding.EncodeToString(ct)
	} else {
		wb.Entries = entries
	}
	return json.Marshal(wb)
}

func (db *DB) decodeWALBatchEntries(wb types.WALBatch) ([]types.WALEntry, error) {
	if wb.Enc == 1 {
		ct, err := base64.StdEncoding.DecodeString(wb.Ciphertext)
		if err != nil {
			return nil, err
		}
		aad := walAAD(wb.Magic, wb.Epoch, wb.TxID, wb.KeyID)
		plain, err := db.keyRing.Decrypt("wal", wb.KeyID, aad, ct)
		if err != nil {
			return nil, err
		}
		var entries []types.WALEntry
		if err := json.Unmarshal(plain, &entries); err != nil {
			return nil, err
		}
		return entries, nil
	}
	return wb.Entries, nil
}

// --- Incremental Sharded Checkpointing & Active Split-Brain Fencing ---

// CheckpointNow takes an O(1) CoW snapshot at T0, freezes SafeScanFrom at T0 (never
// skipping concurrent writes during shard upload), streams dirty tables into <=15 MB
// gzipped (and optionally 64KiB-padded AES-GCM encrypted) shards, verifies active Epoch
// fencing before and after pinning, and schedules obsolete shards/WALs for batch GC.
func (db *DB) CheckpointNow(ctx context.Context) error {
	if db.fenced.Load() {
		return types.ErrFenced
	}
	db.ckptMu.Lock()
	defer db.ckptMu.Unlock()
	if db.fenced.Load() {
		return types.ErrFenced
	}

	// T0 microsecond lock: capture consistent point-in-time CoW snapshot & freeze SafeScanFrom!
	db.writeMu.Lock()
	snap := db.snapshot.Load().CloneDeep()
	safeScanFromAtT0 := db.computeSafeScanFromLocked()
	opsAtT0 := db.opsSinceCkpt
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

		// Dirty table — stream rows directly into gzipped (+ optionally encrypted) <=15 MB shards.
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

	// Pre-pin active Epoch split-brain check: if another instance already bumped Epoch,
	// fail-stop immediately instead of overwriting their checkpoint!
	if prevManifestMsgID > 0 {
		if err := db.verifyRemoteEpoch(ctx, snap.Epoch, nextSeq-1); err != nil {
			return err
		}
	}

	schemas := make([]*types.TableSchema, 0, len(tableNames))
	seqs := make(map[string]int64, len(tableNames))
	for _, name := range tableNames {
		tbl := snap.Tables[name]
		schemas = append(schemas, tbl.Schema.Clone())
		seqs[name] = tbl.Seq
	}

	// SafeScanFrom is strictly frozen at T0 so any sync/tx write that started AND finished
	// while shards were uploading is NEVER skipped on crash recovery!
	manifest := types.CheckpointManifest{
		Magic:        manifestMagic,
		Epoch:        snap.Epoch,
		Seq:          nextSeq,
		SafeScanFrom: safeScanFromAtT0,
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

	// Record lastManifestRef immediately BEFORE post-pin verification so WatchExternal
	// sees the updated expected pin ID right away.
	db.writeMu.Lock()
	db.lastShards = newShards
	db.lastCkptDirty = newDirty
	db.prevManifestMsgID = prevManifestMsgID
	db.lastManifestRef = ref
	db.lastManifestBytes = manifestBytes
	db.ckptSeq = nextSeq
	db.lastCheckpointAt = time.Now().UTC()
	if db.opsSinceCkpt >= opsAtT0 {
		db.opsSinceCkpt -= opsAtT0
	} else {
		db.opsSinceCkpt = 0
	}
	// Only GC WAL messages strictly <= safeScanFromAtT0.
	var remainingWAL []int64
	for _, wid := range db.walMsgIDs {
		if wid <= safeScanFromAtT0 {
			obsoleteMsgIDs = append(obsoleteMsgIDs, wid)
		} else {
			remainingWAL = append(remainingWAL, wid)
		}
	}
	db.walMsgIDs = remainingWAL
	db.writeMu.Unlock()

	// Post-pin active Epoch verification (catches concurrent split-brain pin race).
	if prevManifestMsgID > 0 {
		if err := db.verifyRemoteEpoch(ctx, snap.Epoch, nextSeq); err != nil {
			return err
		}
	}

	// Retain last 2 manifests; GC older manifest + obsolete shards + superseded WAL messages.
	if prevPrevManifestMsgID > 0 && prevPrevManifestMsgID != prevManifestMsgID {
		obsoleteMsgIDs = append(obsoleteMsgIDs, prevPrevManifestMsgID)
	}
	if len(obsoleteMsgIDs) > 0 {
		db.enqueueDeletes(obsoleteMsgIDs...)
	}
	return nil
}

// verifyRemoteEpoch checks the currently pinned manifest in Telegram; if a higher Epoch
// (or same Epoch with higher Seq) exists, it immediately self-fences this instance.
func (db *DB) verifyRemoteEpoch(ctx context.Context, localEpoch, localSeq uint64) error {
	raw, _, err := db.transport.LoadManifest(ctx)
	if err != nil {
		if errors.Is(err, types.ErrNotFound) {
			return nil
		}
		return nil // transient read error shouldn't self-fence
	}
	var remote types.CheckpointManifest
	if err := json.Unmarshal(raw, &remote); err != nil || remote.Magic != manifestMagic {
		return nil
	}
	if remote.Epoch > localEpoch || (remote.Epoch == localEpoch && remote.Seq > localSeq) {
		db.triggerFence(remote.Epoch, localEpoch)
		return fmt.Errorf("%w: remote epoch=%d seq=%d supersedes local epoch=%d seq=%d",
			types.ErrFenced, remote.Epoch, remote.Seq, localEpoch, localSeq)
	}
	return nil
}

func (db *DB) triggerFence(remoteEpoch, localEpoch uint64) {
	if !db.fenced.Swap(true) {
		db.logger.Error("SPLIT-BRAIN DETECTED — SELF-FENCING INSTANCE",
			"remote_epoch", remoteEpoch, "local_epoch", localEpoch)
	}
}

// Rekey marks all tables dirty and runs an immediate checkpoint so every table shard
// is re-encrypted under KeyRing.PrimaryKeyID().
func (db *DB) Rekey(ctx context.Context) error {
	if db.fenced.Load() {
		return types.ErrFenced
	}
	db.writeMu.Lock()
	cur := db.snapshot.Load()
	next := cur.CloneShallow()
	for name, tbl := range cur.Tables {
		cp := tbl.Copy()
		cp.DirtyVer++
		next.Tables[name] = cp
	}
	db.snapshot.Store(next)
	db.writeMu.Unlock()
	return db.CheckpointNow(ctx)
}

// uploadTableShards streams committed rows directly into gzipped chunks (no full-table
// intermediate slice allocation!), optionally padding to 64 KiB and encrypting with HKDF+AES-GCM.
func (db *DB) uploadTableShards(ctx context.Context, sysTopicID int64, tbl *TableSnapshot, ckptSeq uint64) ([]types.ShardRef, error) {
	if tbl.CommittedRowCount() == 0 {
		return nil, nil
	}

	var shards []types.ShardRef
	var gzBuf bytes.Buffer
	var gw *gzip.Writer
	var rowBuf []byte
	chunkRows := 0
	estSize := 0
	part := 0

	startChunk := func() error {
		gzBuf.Reset()
		gw = gzip.NewWriter(&gzBuf)
		_, err := gw.Write([]byte("["))
		chunkRows = 0
		estSize = 1
		return err
	}

	flushChunk := func() error {
		if chunkRows == 0 {
			return nil
		}
		if _, err := gw.Write([]byte("]")); err != nil {
			return err
		}
		if err := gw.Close(); err != nil {
			return err
		}
		part++
		blobBytes := gzBuf.Bytes()
		encrypted := false
		kid := ""
		if db.keyRing.Enabled() {
			kid = db.keyRing.PrimaryKeyID()
			aad := shardAADStable(tbl.Schema.Name, part, tbl.DirtyVer, kid)
			actualKid, ct, err := db.keyRing.PadAndEncrypt("shard", aad, blobBytes)
			if err != nil {
				return err
			}
			blobBytes = ct
			kid = actualKid
			encrypted = true
		}

		sum := sha256.Sum256(blobBytes)
		ext := ".json.gz"
		if encrypted {
			ext = ".json.gz.enc"
		}
		name := fmt.Sprintf("ckpt_%d_%s_p%d%s", ckptSeq, tbl.Schema.Name, part, ext)
		caption := fmt.Sprintf(`{"_tgdb":"shard_v1","table":%q,"seq":%d,"part":%d,"rows":%d,"enc":%t}`,
			tbl.Schema.Name, ckptSeq, part, chunkRows, encrypted)
		ref, err := db.transport.UploadBlob(ctx, sysTopicID, name, bytes.NewReader(blobBytes), caption)
		if err != nil {
			return err
		}
		db.recordCommittedMsgID(ref.MsgID)
		shards = append(shards, types.ShardRef{
			Table:     tbl.Schema.Name,
			DirtyVer:  tbl.DirtyVer,
			RowCount:  chunkRows,
			SHA256:    hex.EncodeToString(sum[:]),
			Encrypted: encrypted,
			KeyID:     kid,
			Ref:       ref,
		})
		chunkRows = 0
		estSize = 0
		return nil
	}

	if err := startChunk(); err != nil {
		return nil, err
	}

	var scanErr error
	tbl.Rows.Scan(func(rec types.RowRecord) bool {
		if rec.State != types.RowCommitted {
			return true
		}
		rowBuf = types.AppendRowJSON(rowBuf[:0], rec.Cols, nil)
		sr := shardRow{
			ID:        rec.ID,
			Ver:       rec.Ver,
			SchemaVer: rec.SchemaVer,
			CreatedAt: rec.CreatedAt,
			UpdatedAt: rec.UpdatedAt,
			Ref:       rec.Ref,
			Data:      json.RawMessage(rowBuf),
		}
		encoded, err := json.Marshal(sr)
		if err != nil {
			scanErr = err
			return false
		}
		if chunkRows > 0 && estSize+len(encoded)+1 > maxShardUncompressedBytes {
			if err := flushChunk(); err != nil {
				scanErr = err
				return false
			}
			if err := startChunk(); err != nil {
				scanErr = err
				return false
			}
		}
		if chunkRows > 0 {
			if _, err := gw.Write([]byte(",")); err != nil {
				scanErr = err
				return false
			}
			estSize++
		}
		if _, err := gw.Write(encoded); err != nil {
			scanErr = err
			return false
		}
		estSize += len(encoded)
		chunkRows++
		return true
	})
	if scanErr != nil {
		return nil, scanErr
	}
	if err := flushChunk(); err != nil {
		return nil, err
	}
	return shards, nil
}

// --- Cold-Start Recovery & Fresh Bootstrap ---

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

	// Hydrate per-table shards in parallel & preserve DirtyVer so clean tables aren't re-uploaded.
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
			for idx, sh := range shards {
				if err := db.loadTableShard(ctx, table, sh, manifest.Seq, idx+1, now); err != nil {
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

	// Compute safe scan start:
	// - If SafeScanFrom == 0 (crashed right after fresh bootstrap!), scan from manifestRef.MsgID!
	// - If SafeScanFrom+1 == manifestRef.MsgID (quiescent checkpoint), skip scanning the manifest itself.
	scanFrom := manifest.SafeScanFrom
	if scanFrom == 0 && manifestRef.MsgID > 0 {
		scanFrom = manifestRef.MsgID
	} else if manifestRef.MsgID > 0 && manifest.SafeScanFrom+1 == manifestRef.MsgID {
		scanFrom = manifestRef.MsgID
	}

	rawMsgs, headMsgID, err := db.transport.ScanGap(ctx, snap.SysTopicID, scanFrom)
	if err != nil {
		return fmt.Errorf("scan gap from %d: %w", scanFrom, err)
	}
	staleMsgIDs, dirtyTables, err := db.replayGapMessages(ctx, snap, rawMsgs, now)
	if err != nil {
		return fmt.Errorf("replay gap: %w", err)
	}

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

func (db *DB) loadTableShard(ctx context.Context, tbl *TableSnapshot, sh types.ShardRef, ckptSeq uint64, part int, now time.Time) error {
	rc, err := db.transport.DownloadBlob(ctx, sh.Ref)
	if err != nil {
		return err
	}
	defer rc.Close()

	blobBytes, err := io.ReadAll(rc)
	if err != nil {
		return err
	}
	if sh.SHA256 != "" {
		sum := sha256.Sum256(blobBytes)
		if hex.EncodeToString(sum[:]) != sh.SHA256 {
			return fmt.Errorf("shard sha256 mismatch for table %q msg %d", tbl.Schema.Name, sh.Ref.MsgID)
		}
	}

	compressed := blobBytes
	if sh.Encrypted {
		// Try matching the shard's exact upload seq (from caption/manifest) or fallback if reused across seqs:
		// Use table + part + dirtyVer + kid in AAD? Wait: shards reused across ckptSeq keep their original seq!
		// Wait: let's make shardAAD independent of ckptSeq (bind table, part, dirtyVer, kid) so reused shards always decrypt!
		aad := shardAADStable(tbl.Schema.Name, part, sh.DirtyVer, sh.KeyID)
		pt, err := db.keyRing.DecryptAndUnpad("shard", sh.KeyID, aad, blobBytes)
		if err != nil {
			// Fallback to legacy ckptSeq-bound AAD if needed.
			pt, err = db.keyRing.DecryptAndUnpad("shard", sh.KeyID, shardAAD(tbl.Schema.Name, ckptSeq, part, sh.DirtyVer, sh.KeyID), blobBytes)
			if err != nil {
				return fmt.Errorf("decrypt shard %s: %w", tbl.Schema.Name, err)
			}
		}
		compressed = pt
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
		rec := types.RowRecord{
			ID:        r.ID,
			Ver:       r.Ver,
			SchemaVer: r.SchemaVer,
			CreatedAt: r.CreatedAt,
			UpdatedAt: r.UpdatedAt,
			Ref:       r.Ref,
			State:     types.RowCommitted,
			Cols:      cols,
		}
		tbl.SetRow(rec)
	}
	return nil
}

func shardAADStable(table string, part int, dirtyVer uint64, kid string) []byte {
	return []byte(fmt.Sprintf("shard_v1|%s|%d|%d|%s", table, part, dirtyVer, kid))
}

// replayGapMessages replays row messages, overflow docs, wal_v1 batches, and tx_v1 atomic
// transactions strictly in ASCENDING MsgID order so delete + re-insert sequences replay accurately.
func (db *DB) replayGapMessages(ctx context.Context, snap *DBSnapshot, msgs []transport.RawMessage, now time.Time) ([]int64, map[string]bool, error) {
	// Ensure ascending MsgID order.
	sorted := make([]transport.RawMessage, len(msgs))
	copy(sorted, msgs)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].MsgID < sorted[j].MsgID })

	var staleMsgIDs []int64
	dirtyTables := make(map[string]bool)

	applyEnvelope := func(env types.Envelope, ref types.RowRef, sourceMsgID int64) error {
		tbl, ok := snap.Tables[env.Table]
		if !ok {
			return nil
		}
		if existing, exists := tbl.GetRow(env.ID); exists {
			// Guard against time-travel regression when SafeScanFrom was held back by an
			// unrelated in-flight write: a stale gap message (sourceMsgID <= existing.Ref.MsgID
			// with existing.Ver >= env.Ver) MUST NEVER overwrite a newer checkpointed version!
			// A genuine delete + re-insert either deleted `existing` earlier in this MsgID-ordered
			// replay OR arrives at a strictly newer sourceMsgID > existing.Ref.MsgID.
			if existing.Ref.MsgID > 0 && sourceMsgID > 0 && sourceMsgID <= existing.Ref.MsgID && existing.Ver >= env.Ver {
				return nil
			}
			if sourceMsgID <= 0 || existing.Ref.MsgID == ref.MsgID {
				if existing.Ver > env.Ver || (existing.Ver == env.Ver && existing.Ref.MsgID >= ref.MsgID) {
					if existing.Ref.MsgID != ref.MsgID && ref.MsgID > 0 {
						staleMsgIDs = append(staleMsgIDs, ref.MsgID)
					}
					return nil
				}
			}
			if existing.Ref.MsgID > 0 && ref.MsgID > 0 && existing.Ref.MsgID != ref.MsgID {
				staleMsgIDs = append(staleMsgIDs, existing.Ref.MsgID)
			}
		}
		rawData, err := db.decodeRowEnvelopeData(env)
		if err != nil {
			return err
		}
		cols, err := schema.DecodeEnvelopeData(tbl.Schema, rawData, now)
		if err != nil {
			return err
		}
		ref.TopicID = tbl.TopicID
		if env.BotID != 0 {
			ref.BotID = env.BotID
		}
		rec := types.RowRecord{
			ID:        env.ID,
			Ver:       env.Ver,
			SchemaVer: tbl.Schema.Version,
			CreatedAt: env.CreatedAt,
			UpdatedAt: env.UpdatedAt,
			Ref:       ref,
			State:     types.RowCommitted,
			Cols:      cols,
		}
		tbl.SetRow(rec)
		dirtyTables[env.Table] = true
		return nil
	}

	applyWALEntries := func(entries []types.WALEntry, batchMsgID int64) error {
		for _, we := range entries {
			tbl, ok := snap.Tables[we.Table]
			if !ok {
				continue
			}
			existing, exists := tbl.GetRow(we.ID)
			switch we.Op {
			case "put":
				if we.Row == nil {
					continue
				}
				// Guard against replaying an older pre-checkpoint WAL put over a newer shard row.
				if exists && existing.Ver >= we.Row.Ver && (existing.Ref.MsgID == 0 || batchMsgID <= existing.Ref.MsgID) {
					continue
				}
				ref := types.RowRef{
					TopicID: tbl.TopicID,
					MsgID:   we.MsgID,
					BotID:   we.Row.BotID,
				}
				if err := applyEnvelope(*we.Row, ref, batchMsgID); err != nil {
					return err
				}
			case "del":
				if exists && (we.Ver >= existing.Ver || batchMsgID > existing.Ref.MsgID) {
					tbl.DeleteRow(existing)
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
					return err
				}
				var env types.Envelope
				if err := json.Unmarshal(raw, &env); err == nil && env.Table != "" {
					if err := applyEnvelope(env, ref, batchMsgID); err != nil {
						return err
					}
				}
			}
		}
		return nil
	}

	for _, m := range sorted {
		text := strings.TrimSpace(m.Text)
		if !m.IsDoc && text != "" {
			if strings.Contains(text, `"_tgdb":"wal_v1"`) || strings.Contains(text, `"_tgdb":"tx_v1"`) {
				var wb types.WALBatch
				if err := json.Unmarshal([]byte(text), &wb); err == nil && (wb.Magic == walMagic || wb.Magic == txMagic) {
					entries, err := db.decodeWALBatchEntries(wb)
					if err != nil {
						return nil, nil, fmt.Errorf("decode WAL msg %d: %w", m.MsgID, err)
					}
					if err := applyWALEntries(entries, m.MsgID); err != nil {
						return nil, nil, err
					}
					continue
				}
			}
			if strings.Contains(text, `"_tgdb":`) {
				continue
			}
			var env types.Envelope
			if err := json.Unmarshal([]byte(text), &env); err == nil && env.Table != "" && env.ID != "" {
				ref := types.RowRef{MsgID: m.MsgID, BotID: m.BotID}
				if err := applyEnvelope(env, ref, m.MsgID); err != nil {
					return nil, nil, err
				}
			}
			continue
		}

		// Overflow document: could be a large wal_v1 / tx_v1 batch OR a large row doc!
		if m.IsDoc && m.Caption != "" {
			if strings.Contains(m.Caption, `"_tgdb":"wal_v1"`) || strings.Contains(m.Caption, `"_tgdb":"tx_v1"`) {
				ref := types.RowRef{MsgID: m.MsgID, BotID: m.BotID, FileID: m.FileID, IsDoc: true}
				raw, err := db.transport.FetchPayload(ctx, ref)
				if err != nil {
					if errors.Is(err, types.ErrNotFound) {
						continue
					}
					return nil, nil, err
				}
				var wb types.WALBatch
				if err := json.Unmarshal(raw, &wb); err == nil && (wb.Magic == walMagic || wb.Magic == txMagic) {
					entries, err := db.decodeWALBatchEntries(wb)
					if err != nil {
						return nil, nil, err
					}
					if err := applyWALEntries(entries, m.MsgID); err != nil {
						return nil, nil, err
					}
				}
				continue
			}
			if strings.Contains(m.Caption, `"_tgdb":`) {
				continue // shard or storage blob
			}
			var capMeta types.DocCaption
			if err := json.Unmarshal([]byte(m.Caption), &capMeta); err == nil && capMeta.IsDoc && capMeta.Table != "" {
				tbl, ok := snap.Tables[capMeta.Table]
				if !ok {
					continue
				}
				if existing, exists := tbl.GetRow(capMeta.ID); exists {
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
					if err := applyEnvelope(env, ref, m.MsgID); err != nil {
						return nil, nil, err
					}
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
