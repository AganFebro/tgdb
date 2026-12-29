package engine

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"

	"tgdb/internal/schema"
	"tgdb/internal/types"
)

const (
	txMagic    = "tx_v1"
	maxTxOps   = 50
	maxTxBytes = 1024 * 1024 // 1 MiB max serialized transaction batch
)

// Tx executes a multi-table atomic transaction against a staged CoW snapshot and
// commits it to Telegram as a SINGLE atomic `tx_v1` WAL message in `#_sys` (1 PutRow =
// true all-or-nothing crash recovery across tables!).
func (db *DB) Tx(ctx context.Context, req types.TxRequest) (types.TxResult, error) {
	if db.fenced.Load() {
		return types.TxResult{}, types.ErrFenced
	}
	if len(req.Ops) == 0 {
		return types.TxResult{}, fmt.Errorf("%w: transaction must contain at least one op", types.ErrValidation)
	}
	if len(req.Ops) > maxTxOps {
		return types.TxResult{}, fmt.Errorf("%w: transaction exceeds maximum of %d ops", types.ErrValidation, maxTxOps)
	}

	now := time.Now().UTC()
	nowNS := now.UnixNano()
	txUUID, _ := uuid.NewV7()
	txID := txUUID.String()

	// Phase 1 (microsecond lock): stage all ops against CoW table copies, validate all
	// constraints (PK, UNIQUE, FK, optimistic _v, min/max affected), reserve pendingRows.
	db.writeMu.Lock()
	if db.fenced.Load() {
		db.writeMu.Unlock()
		return types.TxResult{}, types.ErrFenced
	}

	baseSnap := db.snapshot.Load()
	stagedSnap := baseSnap.CloneShallow()
	clonedTables := make(map[string]*TableSnapshot)
	getMutableTable := func(name string) (*TableSnapshot, error) {
		if t, ok := clonedTables[name]; ok {
			return t, nil
		}
		orig, ok := baseSnap.Tables[name]
		if !ok {
			return nil, fmt.Errorf("%w: %q", types.ErrTableNotFound, name)
		}
		cp := orig.Copy()
		clonedTables[name] = cp
		stagedSnap.Tables[name] = cp
		return cp, nil
	}

	touchedKeys := make(map[outboxKey]struct{})
	touchedUnique := make(map[uniqueKey]struct{})
	var touchedFKRefs []fkRefKey
	var touchedDeleteFK []fkRefKey
	reserveRow := func(table, id string) error {
		k := outboxKey{table: table, id: id}
		if _, already := touchedKeys[k]; already {
			return nil
		}
		if _, busy := db.pendingRows[k]; busy {
			return fmt.Errorf("%w: row %s.%s has a concurrent in-flight write", types.ErrConflict, table, id)
		}
		touchedKeys[k] = struct{}{}
		return nil
	}
	reserveUnique := func(s *types.TableSchema, cols map[string]types.Value) error {
		for _, uk := range makeUniqueKeys(s, cols) {
			if _, busy := db.pendingUnique[uk]; busy {
				return fmt.Errorf("%w: duplicate pending value for unique column %q.%q", types.ErrConflict, s.Name, uk.col)
			}
			touchedUnique[uk] = struct{}{}
		}
		return nil
	}
	reserveChildFK := func(s *types.TableSchema, cols map[string]types.Value) error {
		for _, fk := range collectChildFKRefs(s, cols) {
			if db.pendingDeleteFK[fk] > 0 {
				return fmt.Errorf("%w: referenced row in %s.%s has a concurrent in-flight delete", types.ErrForeignKey, fk.table, fk.col)
			}
			touchedFKRefs = append(touchedFKRefs, fk)
		}
		return nil
	}
	reserveParentDeleteFK := func(parentTable string, row types.RowRecord) error {
		for _, fk := range collectParentDeleteFKKeys(stagedSnap, parentTable, row) {
			if db.pendingFKRefs[fk] > 0 {
				return fmt.Errorf("%w: cannot delete from %q; referenced by concurrent in-flight child write", types.ErrForeignKey, parentTable)
			}
			touchedDeleteFK = append(touchedDeleteFK, fk)
		}
		return nil
	}

	var walEntries []types.WALEntry
	var obsoleteMsgIDs []int64
	var changeEvents []types.ChangeEvent
	opResults := make([]types.TxOpResult, 0, len(req.Ops))

	for opIdx, op := range req.Ops {
		tbl, err := getMutableTable(op.Table)
		if err != nil {
			db.writeMu.Unlock()
			return types.TxResult{}, err
		}

		switch op.Op {
		case types.TxOpInsert:
			inserted := make([]types.RowRecord, 0, len(op.Rows))
			for _, input := range op.Rows {
				pk, cols, err := schema.PrepareInsertRow(tbl.Schema, input, now, func() int64 {
					tbl.Seq++
					return tbl.Seq
				})
				if err != nil {
					db.writeMu.Unlock()
					return types.TxResult{}, fmt.Errorf("tx op[%d] insert %s: %w", opIdx, op.Table, err)
				}
				if err := reserveRow(op.Table, pk); err != nil {
					db.writeMu.Unlock()
					return types.TxResult{}, err
				}
				if err := reserveUnique(tbl.Schema, cols); err != nil {
					db.writeMu.Unlock()
					return types.TxResult{}, err
				}
				if err := checkUniqueConstraints(tbl, pk, cols, ""); err != nil {
					db.writeMu.Unlock()
					return types.TxResult{}, err
				}
				if err := checkForeignKeysOnWrite(stagedSnap, tbl.Schema, cols); err != nil {
					db.writeMu.Unlock()
					return types.TxResult{}, err
				}
				if err := reserveChildFK(tbl.Schema, cols); err != nil {
					db.writeMu.Unlock()
					return types.TxResult{}, err
				}

				rec := types.RowRecord{
					ID:        pk,
					Ver:       1,
					SchemaVer: tbl.Schema.Version,
					CreatedAt: nowNS,
					UpdatedAt: nowNS,
					Ref:       types.RowRef{TopicID: tbl.TopicID},
					State:     types.RowCommitted,
					Cols:      cols,
				}
				ensurePKVal(tbl.Schema, &rec)
				tbl.SetRow(rec)
				indexInsertRow(tbl, rec)
				tbl.DirtyVer++

				env, err := db.buildRowEnvelope(op.Table, rec)
				if err != nil {
					db.writeMu.Unlock()
					return types.TxResult{}, err
				}
				walEntries = append(walEntries, types.WALEntry{
					Op:      "put",
					Table:   op.Table,
					ID:      rec.ID,
					Ver:     rec.Ver,
					TopicID: tbl.TopicID,
					Row:     &env,
				})
				changeEvents = append(changeEvents, types.ChangeEvent{
					Op:        types.OpInsert,
					Table:     op.Table,
					ID:        rec.ID,
					Version:   rec.Ver,
					Timestamp: nowNS,
					Record:    rec.ToPublicMap(nil),
				})
				inserted = append(inserted, rec)
			}
			opResults = append(opResults, types.TxOpResult{Op: op.Op, Table: op.Table, Rows: inserted})

		case types.TxOpUpdate:
			res, err := ExecuteQuery(ctx, stagedSnap, types.QueryPlan{Table: op.Table, Filters: op.Filters})
			if err != nil {
				db.writeMu.Unlock()
				return types.TxResult{}, err
			}
			if op.MinAffected > 0 && len(res.Rows) < op.MinAffected {
				db.writeMu.Unlock()
				return types.TxResult{}, fmt.Errorf("%w: tx op[%d] update %s matched %d rows (min_affected=%d)",
					types.ErrConflict, opIdx, op.Table, len(res.Rows), op.MinAffected)
			}
			if op.MaxAffected > 0 && len(res.Rows) > op.MaxAffected {
				db.writeMu.Unlock()
				return types.TxResult{}, fmt.Errorf("%w: tx op[%d] update %s matched %d rows (max_affected=%d)",
					types.ErrConflict, opIdx, op.Table, len(res.Rows), op.MaxAffected)
			}

			updated := make([]types.RowRecord, 0, len(res.Rows))
			for _, oldRec := range res.Rows {
				if err := reserveRow(op.Table, oldRec.ID); err != nil {
					db.writeMu.Unlock()
					return types.TxResult{}, err
				}
				if op.ExpectedVersion != nil && oldRec.Ver != *op.ExpectedVersion {
					db.writeMu.Unlock()
					return types.TxResult{}, fmt.Errorf("%w: optimistic lock mismatch on %s.%s (expected v%d, actual v%d)",
						types.ErrConflict, op.Table, oldRec.ID, *op.ExpectedVersion, oldRec.Ver)
				}

				mergedPatch := make(map[string]any, len(op.Patch)+len(op.Inc))
				for k, v := range op.Patch {
					mergedPatch[k] = v
				}
				for colName, delta := range op.Inc {
					curVal, ok := oldRec.Cols[colName]
					var curInt int64
					if ok && curVal.Kind == types.ValInt {
						curInt = curVal.Int
					} else if ok && !curVal.IsNull() {
						db.writeMu.Unlock()
						return types.TxResult{}, fmt.Errorf("%w: inc column %s.%s is not int", types.ErrValidation, op.Table, colName)
					}
					mergedPatch[colName] = curInt + delta
				}

				nextCols, err := schema.PrepareUpdateRow(tbl.Schema, oldRec.Cols, mergedPatch)
				if err != nil {
					db.writeMu.Unlock()
					return types.TxResult{}, fmt.Errorf("tx op[%d] update %s: %w", opIdx, op.Table, err)
				}
				if err := reserveUnique(tbl.Schema, nextCols); err != nil {
					db.writeMu.Unlock()
					return types.TxResult{}, err
				}
				if err := checkUniqueConstraints(tbl, oldRec.ID, nextCols, oldRec.ID); err != nil {
					db.writeMu.Unlock()
					return types.TxResult{}, err
				}
				if err := checkForeignKeysOnWrite(stagedSnap, tbl.Schema, nextCols); err != nil {
					db.writeMu.Unlock()
					return types.TxResult{}, err
				}

				newRec := types.RowRecord{
					ID:        oldRec.ID,
					PKVal:     oldRec.PKVal,
					Ver:       oldRec.Ver + 1,
					SchemaVer: tbl.Schema.Version,
					CreatedAt: oldRec.CreatedAt,
					UpdatedAt: nowNS,
					Ref:       oldRec.Ref,
					State:     types.RowCommitted,
					Cols:      nextCols,
				}
				if err := reserveChildFK(tbl.Schema, nextCols); err != nil {
					db.writeMu.Unlock()
					return types.TxResult{}, err
				}
				changedParentFK := collectParentChangedFKKeys(stagedSnap, op.Table, oldRec, newRec)
				if len(changedParentFK) > 0 {
					if err := checkForeignKeysOnDelete(stagedSnap, op.Table, oldRec); err != nil {
						db.writeMu.Unlock()
						return types.TxResult{}, err
					}
					for _, fk := range changedParentFK {
						if db.pendingFKRefs[fk] > 0 {
							db.writeMu.Unlock()
							return types.TxResult{}, fmt.Errorf("%w: cannot update referenced value in %q; referenced by concurrent in-flight child write", types.ErrForeignKey, op.Table)
						}
						touchedDeleteFK = append(touchedDeleteFK, fk)
					}
				}
				indexDeleteRow(tbl, oldRec)
				tbl.SetRow(newRec)
				indexInsertRow(tbl, newRec)
				tbl.DirtyVer++

				env, err := db.buildRowEnvelope(op.Table, newRec)
				if err != nil {
					db.writeMu.Unlock()
					return types.TxResult{}, err
				}
				walEntries = append(walEntries, types.WALEntry{
					Op:      "put",
					Table:   op.Table,
					ID:      newRec.ID,
					Ver:     newRec.Ver,
					MsgID:   oldRec.Ref.MsgID,
					TopicID: tbl.TopicID,
					Row:     &env,
				})
				changeEvents = append(changeEvents, types.ChangeEvent{
					Op:        types.OpUpdate,
					Table:     op.Table,
					ID:        newRec.ID,
					Version:   newRec.Ver,
					Timestamp: nowNS,
					Record:    newRec.ToPublicMap(nil),
					OldRecord: oldRec.ToPublicMap(nil),
				})
				updated = append(updated, newRec)
			}
			opResults = append(opResults, types.TxOpResult{Op: op.Op, Table: op.Table, Rows: updated})

		case types.TxOpDelete:
			res, err := ExecuteQuery(ctx, stagedSnap, types.QueryPlan{Table: op.Table, Filters: op.Filters})
			if err != nil {
				db.writeMu.Unlock()
				return types.TxResult{}, err
			}
			if op.MinAffected > 0 && len(res.Rows) < op.MinAffected {
				db.writeMu.Unlock()
				return types.TxResult{}, fmt.Errorf("%w: tx op[%d] delete %s matched %d rows (min_affected=%d)",
					types.ErrConflict, opIdx, op.Table, len(res.Rows), op.MinAffected)
			}
			if op.MaxAffected > 0 && len(res.Rows) > op.MaxAffected {
				db.writeMu.Unlock()
				return types.TxResult{}, fmt.Errorf("%w: tx op[%d] delete %s matched %d rows (max_affected=%d)",
					types.ErrConflict, opIdx, op.Table, len(res.Rows), op.MaxAffected)
			}

			deleted := make([]types.RowRecord, 0, len(res.Rows))
			for _, rec := range res.Rows {
				if err := reserveRow(op.Table, rec.ID); err != nil {
					db.writeMu.Unlock()
					return types.TxResult{}, err
				}
				if err := checkForeignKeysOnDelete(stagedSnap, op.Table, rec); err != nil {
					db.writeMu.Unlock()
					return types.TxResult{}, err
				}
				if err := reserveParentDeleteFK(op.Table, rec); err != nil {
					db.writeMu.Unlock()
					return types.TxResult{}, err
				}
				tbl.DeleteRow(rec)
				indexDeleteRow(tbl, rec)
				tbl.DirtyVer++

				walEntries = append(walEntries, types.WALEntry{
					Op:    "del",
					Table: op.Table,
					ID:    rec.ID,
					Ver:   rec.Ver + 1,
					MsgID: rec.Ref.MsgID,
				})
				if rec.Ref.MsgID > 0 {
					obsoleteMsgIDs = append(obsoleteMsgIDs, rec.Ref.MsgID)
				}
				changeEvents = append(changeEvents, types.ChangeEvent{
					Op:        types.OpDelete,
					Table:     op.Table,
					ID:        rec.ID,
					Version:   rec.Ver + 1,
					Timestamp: nowNS,
					OldRecord: rec.ToPublicMap(nil),
				})
				deleted = append(deleted, rec)
			}
			opResults = append(opResults, types.TxOpResult{Op: op.Op, Table: op.Table, Rows: deleted})

		default:
			db.writeMu.Unlock()
			return types.TxResult{}, fmt.Errorf("%w: unsupported tx op %q", types.ErrValidation, op.Op)
		}
	}

	// Pre-encode the single atomic tx_v1 WAL batch to verify size before releasing lock.
	txBytes, err := db.encodeWALBatch(txMagic, baseSnap.Epoch, txID, walEntries)
	if err != nil {
		db.writeMu.Unlock()
		return types.TxResult{}, err
	}
	if len(txBytes) > maxTxBytes || len(txBytes) > db.transport.MaxBlobBytes() {
		db.writeMu.Unlock()
		return types.TxResult{}, fmt.Errorf("%w: transaction payload %d bytes exceeds limit", types.ErrPayloadTooLarge, len(txBytes))
	}

	// Reserve all touched rows, UNIQUE values, FK pins & in-flight watermark; keep old baseSnap visible during I/O!
	for k := range touchedKeys {
		db.pendingRows[k] = struct{}{}
	}
	for uk := range touchedUnique {
		db.pendingUnique[uk] = struct{}{}
	}
	for _, fk := range touchedFKRefs {
		db.pendingFKRefs[fk]++
	}
	for _, fk := range touchedDeleteFK {
		db.pendingDeleteFK[fk]++
	}
	inf := db.beginInFlightLocked()
	sysTopicID := baseSnap.SysTopicID
	db.writeMu.Unlock()

	// Phase 2 (NO lock held): commit ONE single atomic tx_v1 message to #_sys!
	var txMsgID int64
	if len(walEntries) > 0 {
		ref, err := db.transport.PutRow(ctx, sysTopicID, txBytes, `{"_tgdb":"tx_v1"}`)
		if err != nil {
			db.writeMu.Lock()
			for k := range touchedKeys {
				delete(db.pendingRows, k)
			}
			for uk := range touchedUnique {
				delete(db.pendingUnique, uk)
			}
			for _, fk := range touchedFKRefs {
				db.releaseFKRefLocked(fk)
			}
			for _, fk := range touchedDeleteFK {
				db.releaseDeleteFKLocked(fk)
			}
			db.endInFlightLocked(inf)
			db.writeMu.Unlock()
			return types.TxResult{}, err
		}
		txMsgID = ref.MsgID
		db.recordCommittedMsgID(txMsgID)
	}

	// Phase 3 (microsecond lock): merge staged tables onto the LATEST snapshot (preserving
	// unrelated concurrent writes to other tables/rows!) and release pending reservations.
	db.writeMu.Lock()
	liveSnap := db.snapshot.Load()
	finalSnap := liveSnap.CloneShallow()
	for name, stagedTbl := range clonedTables {
		// Re-apply only the mutated rows from stagedTbl onto a fresh CoW copy of liveSnap.Tables[name]
		// so concurrent writes to OTHER rows in the same table are never clobbered!
		liveTbl, ok := liveSnap.Tables[name]
		if !ok {
			continue
		}
		mergedTbl := liveTbl.Copy()
		if stagedTbl.Seq > mergedTbl.Seq {
			mergedTbl.Seq = stagedTbl.Seq
		}
		for k := range touchedKeys {
			if k.table != name {
				continue
			}
			if oldLive, hadOld := mergedTbl.GetRow(k.id); hadOld {
				indexDeleteRow(mergedTbl, oldLive)
			}
			if newRow, exists := stagedTbl.GetRow(k.id); exists {
				if newRow.SchemaVer < mergedTbl.Schema.Version {
					newRow.Cols = schema.ProjectRowLazily(mergedTbl.Schema, newRow.Cols, now)
					newRow.SchemaVer = mergedTbl.Schema.Version
				}
				mergedTbl.SetRow(newRow)
				indexInsertRow(mergedTbl, newRow)
			} else {
				mergedTbl.DeleteRow(makePKKey(mergedTbl.Schema, k.id, nil))
			}
			mergedTbl.DirtyVer++
		}
		finalSnap.Tables[name] = mergedTbl
	}
	db.snapshot.Store(finalSnap)
	if txMsgID > 0 {
		db.walMsgIDs = append(db.walMsgIDs, txMsgID)
	}
	for k := range touchedKeys {
		delete(db.pendingRows, k)
	}
	for uk := range touchedUnique {
		delete(db.pendingUnique, uk)
	}
	for _, fk := range touchedFKRefs {
		db.releaseFKRefLocked(fk)
	}
	for _, fk := range touchedDeleteFK {
		db.releaseDeleteFKLocked(fk)
	}
	db.endInFlightLocked(inf)
	db.recordOpsLocked(len(walEntries))
	db.writeMu.Unlock()

	if len(obsoleteMsgIDs) > 0 {
		db.enqueueDeletes(obsoleteMsgIDs...)
	}
	for _, ev := range changeEvents {
		db.publishChange(ev)
	}

	return types.TxResult{
		TxID:    txID,
		Results: opResults,
	}, nil
}
