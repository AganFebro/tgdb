package engine

import (
	"fmt"
	"strings"

	"github.com/tidwall/btree"

	"tgdb/internal/types"
)

// IndexKey is stored in per-column secondary CoW B-Trees, ordered by (Val, PK).
type IndexKey struct {
	Val types.Value
	PK  string
}

func indexKeyLess(a, b IndexKey) bool {
	cmp := types.CompareValue(a.Val, b.Val)
	if cmp != 0 {
		return cmp < 0
	}
	return a.PK < b.PK
}

func rowRecordLess(a, b types.RowRecord) bool {
	return a.ID < b.ID
}

// TableSnapshot holds an immutable-by-convention CoW view of a single table.
type TableSnapshot struct {
	Schema   *types.TableSchema
	TopicID  int64
	Seq      int64
	DirtyVer uint64
	Rows     *btree.BTreeG[types.RowRecord]
	Indexes  map[string]*btree.BTreeG[IndexKey]
}

func newTableSnapshot(schema *types.TableSchema, topicID int64) *TableSnapshot {
	ts := &TableSnapshot{
		Schema:   schema.Clone(),
		TopicID:  topicID,
		Seq:      0,
		DirtyVer: 1,
		Rows:     btree.NewBTreeG(rowRecordLess),
		Indexes:  make(map[string]*btree.BTreeG[IndexKey]),
	}
	for _, col := range schema.Columns {
		if col.Index || col.Unique {
			if !col.PrimaryKey {
				ts.Indexes[col.Name] = btree.NewBTreeG(indexKeyLess)
			}
		}
	}
	return ts
}

// Copy creates an O(1) Copy-on-Write clone of TableSnapshot.
func (t *TableSnapshot) Copy() *TableSnapshot {
	cp := &TableSnapshot{
		Schema:   t.Schema.Clone(),
		TopicID:  t.TopicID,
		Seq:      t.Seq,
		DirtyVer: t.DirtyVer,
		Rows:     t.Rows.Copy(),
		Indexes:  make(map[string]*btree.BTreeG[IndexKey], len(t.Indexes)),
	}
	for col, idx := range t.Indexes {
		cp.Indexes[col] = idx.Copy()
	}
	return cp
}

// CommittedRowCount returns the number of committed (visible) rows in the table.
func (t *TableSnapshot) CommittedRowCount() int {
	n := 0
	t.Rows.Scan(func(item types.RowRecord) bool {
		if item.State == types.RowCommitted {
			n++
		}
		return true
	})
	return n
}

// DBSnapshot holds a consistent point-in-time CoW snapshot of the entire database.
type DBSnapshot struct {
	Epoch          uint64
	CheckpointSeq  uint64
	SafeScanFrom   int64
	SysTopicID     int64
	SchemaTopicID  int64
	StorageTopicID int64
	Tables         map[string]*TableSnapshot
}

func newEmptyDBSnapshot() *DBSnapshot {
	return &DBSnapshot{
		Epoch:  1,
		Tables: make(map[string]*TableSnapshot),
	}
}

// CloneShallow copies the top-level DBSnapshot map without copying table B-Trees yet.
func (s *DBSnapshot) CloneShallow() *DBSnapshot {
	cp := *s
	cp.Tables = make(map[string]*TableSnapshot, len(s.Tables))
	for k, v := range s.Tables {
		cp.Tables[k] = v
	}
	return &cp
}

// CloneDeep creates an O(1) CoW snapshot of every table for background checkpointing.
func (s *DBSnapshot) CloneDeep() *DBSnapshot {
	cp := *s
	cp.Tables = make(map[string]*TableSnapshot, len(s.Tables))
	for k, v := range s.Tables {
		cp.Tables[k] = v.Copy()
	}
	return &cp
}

// CloneWithTable returns a new DBSnapshot with a CoW copy of tableName ready for mutation.
func (s *DBSnapshot) CloneWithTable(tableName string) (*DBSnapshot, *TableSnapshot, bool) {
	orig, ok := s.Tables[tableName]
	if !ok {
		return nil, nil, false
	}
	nextSnap := s.CloneShallow()
	nextTbl := orig.Copy()
	nextSnap.Tables[tableName] = nextTbl
	return nextSnap, nextTbl, true
}

func indexInsertRow(t *TableSnapshot, rec types.RowRecord) {
	for colName, idx := range t.Indexes {
		val, ok := rec.Cols[colName]
		if !ok {
			val = types.NullValue()
		}
		idx.Set(IndexKey{Val: val, PK: rec.ID})
	}
}

func indexDeleteRow(t *TableSnapshot, rec types.RowRecord) {
	for colName, idx := range t.Indexes {
		val, ok := rec.Cols[colName]
		if !ok {
			val = types.NullValue()
		}
		idx.Delete(IndexKey{Val: val, PK: rec.ID})
	}
}

func rebuildTableIndexes(t *TableSnapshot) {
	t.Indexes = make(map[string]*btree.BTreeG[IndexKey])
	for _, col := range t.Schema.Columns {
		if (col.Index || col.Unique) && !col.PrimaryKey {
			t.Indexes[col.Name] = btree.NewBTreeG(indexKeyLess)
		}
	}
	t.Rows.Scan(func(rec types.RowRecord) bool {
		if rec.State != types.RowPendingDelete {
			indexInsertRow(t, rec)
		}
		return true
	})
}

// checkUniqueConstraints verifies PK and UNIQUE column constraints (ignoring NULL per SQL standard).
// excludePK should be non-empty on UPDATE to ignore the row being updated.
func checkUniqueConstraints(t *TableSnapshot, pk string, cols map[string]types.Value, excludePK string) error {
	if excludePK == "" {
		if existing, ok := t.Rows.Get(types.RowRecord{ID: pk}); ok && existing.State != types.RowPendingDelete {
			return fmt.Errorf("%w: duplicate primary key %q in table %q", types.ErrConflict, pk, t.Schema.Name)
		}
	}

	for _, col := range t.Schema.Columns {
		if !col.Unique || col.PrimaryKey {
			continue
		}
		val, ok := cols[col.Name]
		if !ok || val.IsNull() {
			continue // SQL NULL semantics: multiple NULLs are allowed in UNIQUE columns
		}
		idx, hasIdx := t.Indexes[col.Name]
		if hasIdx {
			var conflict bool
			idx.Ascend(IndexKey{Val: val, PK: ""}, func(item IndexKey) bool {
				if types.CompareValue(item.Val, val) != 0 {
					return false
				}
				if item.PK != excludePK {
					if r, ok := t.Rows.Get(types.RowRecord{ID: item.PK}); ok && r.State != types.RowPendingDelete {
						conflict = true
						return false
					}
				}
				return true
			})
			if conflict {
				return fmt.Errorf("%w: duplicate value for unique column %q.%q", types.ErrConflict, t.Schema.Name, col.Name)
			}
		}
	}
	return nil
}

// checkForeignKeysOnWrite validates REFERENCES (table.col) constraints on INSERT/UPDATE.
func checkForeignKeysOnWrite(snap *DBSnapshot, s *types.TableSchema, cols map[string]types.Value) error {
	for _, col := range s.Columns {
		if col.References == "" {
			continue
		}
		val, ok := cols[col.Name]
		if !ok || val.IsNull() {
			continue
		}
		parts := strings.Split(col.References, ".")
		refTable, refCol := parts[0], parts[1]
		target, exists := snap.Tables[refTable]
		if !exists {
			return fmt.Errorf("%w: referenced table %q does not exist", types.ErrForeignKey, refTable)
		}
		if !valueExistsInTable(target, refCol, val) {
			return fmt.Errorf("%w: value %v in %s.%s does not exist in %s.%s",
				types.ErrForeignKey, val.ToAny(), s.Name, col.Name, refTable, refCol)
		}
	}
	return nil
}

// checkForeignKeysOnDelete enforces v1 RESTRICT semantics when deleting a row from parentTable.
func checkForeignKeysOnDelete(snap *DBSnapshot, parentTable string, deletedRow types.RowRecord) error {
	for _, tbl := range snap.Tables {
		for _, col := range tbl.Schema.Columns {
			if col.References == "" {
				continue
			}
			parts := strings.Split(col.References, ".")
			if parts[0] != parentTable {
				continue
			}
			refCol := parts[1]
			parentVal, ok := deletedRow.Cols[refCol]
			if !ok || parentVal.IsNull() {
				continue
			}
			if valueExistsInTable(tbl, col.Name, parentVal) {
				return fmt.Errorf("%w: cannot delete from %q; referenced by %s.%s",
					types.ErrForeignKey, parentTable, tbl.Schema.Name, col.Name)
			}
		}
	}
	return nil
}

func valueExistsInTable(t *TableSnapshot, colName string, val types.Value) bool {
	if pkCol := t.Schema.PrimaryKeyColumn(); pkCol != nil && pkCol.Name == colName {
		r, ok := t.Rows.Get(types.RowRecord{ID: val.FormatPKString()})
		return ok && r.State == types.RowCommitted
	}
	if idx, ok := t.Indexes[colName]; ok {
		found := false
		idx.Ascend(IndexKey{Val: val, PK: ""}, func(item IndexKey) bool {
			if types.CompareValue(item.Val, val) != 0 {
				return false
			}
			if r, ok := t.Rows.Get(types.RowRecord{ID: item.PK}); ok && r.State == types.RowCommitted {
				found = true
				return false
			}
			return true
		})
		return found
	}
	found := false
	t.Rows.Scan(func(r types.RowRecord) bool {
		if r.State != types.RowCommitted {
			return true
		}
		if v, ok := r.Cols[colName]; ok && types.CompareValue(v, val) == 0 {
			found = true
			return false
		}
		return true
	})
	return found
}
