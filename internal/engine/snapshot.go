package engine

import (
	"fmt"
	"strings"

	"github.com/tidwall/btree"

	"tgdb/internal/types"
)

// IndexKey is stored in per-column secondary CoW B-Trees, ordered by (Val, PKVal/PK).
type IndexKey struct {
	Val   types.Value
	PKVal types.Value
	PK    string
}

func indexKeyLess(a, b IndexKey) bool {
	cmp := types.CompareValue(a.Val, b.Val)
	if cmp != 0 {
		return cmp < 0
	}
	if a.PKVal.Kind != types.ValNull && b.PKVal.Kind != types.ValNull {
		if pcmp := types.CompareValue(a.PKVal, b.PKVal); pcmp != 0 {
			return pcmp < 0
		}
	}
	return a.PK < b.PK
}

// rowRecordLess orders primary keys by canonical typed PKVal (so ColSerial/ColInt
// sort numerically: 2 < 10 rather than lexicographically "10" < "2"), falling back to ID string.
func rowRecordLess(a, b types.RowRecord) bool {
	if a.PKVal.Kind != types.ValNull && b.PKVal.Kind != types.ValNull {
		if cmp := types.CompareValue(a.PKVal, b.PKVal); cmp != 0 {
			return cmp < 0
		}
	}
	return a.ID < b.ID
}

// makePKKey constructs a RowRecord lookup key with canonical typed PKVal populated.
func makePKKey(s *types.TableSchema, pkStr string, cols map[string]types.Value) types.RowRecord {
	rec := types.RowRecord{ID: pkStr}
	if s != nil {
		if pkCol := s.PrimaryKeyColumn(); pkCol != nil {
			if cols != nil {
				if v, ok := cols[pkCol.Name]; ok && !v.IsNull() {
					rec.PKVal = v
					return rec
				}
			}
			// Derive typed PKVal from string when cols not available.
			if pkCol.Type == types.ColInt || pkCol.Type == types.ColSerial {
				if v, err := parsePKInt(pkStr); err == nil {
					rec.PKVal = v
					return rec
				}
			}
			if pkCol.Type == types.ColUUID {
				rec.PKVal = types.UUIDValue(pkStr)
				return rec
			}
		}
	}
	rec.PKVal = types.StringValue(pkStr)
	return rec
}

func makePKKeyFromValue(val types.Value) types.RowRecord {
	return types.RowRecord{
		ID:    val.FormatPKString(),
		PKVal: val,
	}
}

func parsePKInt(s string) (types.Value, error) {
	var n int64
	neg := false
	if len(s) == 0 {
		return types.NullValue(), fmt.Errorf("empty int")
	}
	i := 0
	if s[0] == '-' {
		neg = true
		i = 1
	}
	if i >= len(s) {
		return types.NullValue(), fmt.Errorf("invalid int")
	}
	for ; i < len(s); i++ {
		c := s[i]
		if c < '0' || c > '9' {
			return types.NullValue(), fmt.Errorf("invalid int")
		}
		n = n*10 + int64(c-'0')
	}
	if neg {
		n = -n
	}
	return types.IntValue(n), nil
}

// ensurePKVal populates rec.PKVal from rec.Cols or schema if not yet set.
func ensurePKVal(s *types.TableSchema, rec *types.RowRecord) {
	if rec.PKVal.Kind != types.ValNull {
		return
	}
	key := makePKKey(s, rec.ID, rec.Cols)
	rec.PKVal = key.PKVal
}

// TableSnapshot holds an immutable-by-convention CoW view of a single table.
type TableSnapshot struct {
	Schema         *types.TableSchema
	TopicID        int64
	Seq            int64
	DirtyVer       uint64
	CommittedCount int
	Rows           *btree.BTreeG[types.RowRecord]
	Indexes        map[string]*btree.BTreeG[IndexKey]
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
		if (col.Index || col.Unique) && !col.PrimaryKey {
			ts.Indexes[col.Name] = btree.NewBTreeG(indexKeyLess)
		}
	}
	return ts
}

// Copy creates an O(1) Copy-on-Write clone of TableSnapshot.
// TableSchema is treated as immutable once attached to a snapshot, avoiding per-write slice clones.
func (t *TableSnapshot) Copy() *TableSnapshot {
	cp := &TableSnapshot{
		Schema:         t.Schema,
		TopicID:        t.TopicID,
		Seq:            t.Seq,
		DirtyVer:       t.DirtyVer,
		CommittedCount: t.CommittedCount,
		Rows:           t.Rows.Copy(),
		Indexes:        make(map[string]*btree.BTreeG[IndexKey], len(t.Indexes)),
	}
	for col, idx := range t.Indexes {
		cp.Indexes[col] = idx.Copy()
	}
	return cp
}

// SetRow inserts or replaces rec in t.Rows while maintaining O(1) CommittedCount.
func (t *TableSnapshot) SetRow(rec types.RowRecord) {
	ensurePKVal(t.Schema, &rec)
	if prev, replaced := t.Rows.Set(rec); replaced {
		if prev.State == types.RowCommitted && rec.State != types.RowCommitted {
			t.CommittedCount--
		} else if prev.State != types.RowCommitted && rec.State == types.RowCommitted {
			t.CommittedCount++
		}
	} else if rec.State == types.RowCommitted {
		t.CommittedCount++
	}
}

// DeleteRow removes a row by lookup key while maintaining O(1) CommittedCount.
func (t *TableSnapshot) DeleteRow(key types.RowRecord) (types.RowRecord, bool) {
	ensurePKVal(t.Schema, &key)
	prev, deleted := t.Rows.Delete(key)
	if deleted && prev.State == types.RowCommitted {
		t.CommittedCount--
	}
	return prev, deleted
}

// GetRow looks up a row by canonical string ID.
func (t *TableSnapshot) GetRow(pkStr string) (types.RowRecord, bool) {
	return t.Rows.Get(makePKKey(t.Schema, pkStr, nil))
}

// CommittedRowCount returns the number of committed (visible) rows in O(1).
func (t *TableSnapshot) CommittedRowCount() int {
	return t.CommittedCount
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
	ensurePKVal(t.Schema, &rec)
	for colName, idx := range t.Indexes {
		val, ok := rec.Cols[colName]
		if !ok {
			val = types.NullValue()
		}
		idx.Set(IndexKey{Val: val, PKVal: rec.PKVal, PK: rec.ID})
	}
}

func indexDeleteRow(t *TableSnapshot, rec types.RowRecord) {
	ensurePKVal(t.Schema, &rec)
	for colName, idx := range t.Indexes {
		val, ok := rec.Cols[colName]
		if !ok {
			val = types.NullValue()
		}
		idx.Delete(IndexKey{Val: val, PKVal: rec.PKVal, PK: rec.ID})
	}
}

func rebuildTableIndexes(t *TableSnapshot) {
	t.Indexes = make(map[string]*btree.BTreeG[IndexKey])
	for _, col := range t.Schema.Columns {
		if (col.Index || col.Unique) && !col.PrimaryKey {
			t.Indexes[col.Name] = btree.NewBTreeG(indexKeyLess)
		}
	}
	committed := 0
	t.Rows.Scan(func(rec types.RowRecord) bool {
		if rec.State == types.RowCommitted {
			committed++
		}
		if rec.State != types.RowPendingDelete {
			indexInsertRow(t, rec)
		}
		return true
	})
	t.CommittedCount = committed
}

// checkUniqueConstraints verifies PK and UNIQUE column constraints (ignoring NULL per SQL standard).
// excludePK should be non-empty on UPDATE to ignore the row being updated.
func checkUniqueConstraints(t *TableSnapshot, pk string, cols map[string]types.Value, excludePK string) error {
	if excludePK == "" {
		if existing, ok := t.GetRow(pk); ok && existing.State != types.RowPendingDelete {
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
			idx.Ascend(IndexKey{Val: val}, func(item IndexKey) bool {
				if types.CompareValue(item.Val, val) != 0 {
					return false
				}
				if item.PK != excludePK {
					if r, ok := t.GetRow(item.PK); ok && r.State != types.RowPendingDelete {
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
// Also considers RowPendingInsert children so concurrent in-flight inserts cannot be orphaned.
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
			if valueExistsInTableIncludePending(tbl, col.Name, parentVal) {
				return fmt.Errorf("%w: cannot delete from %q; referenced by %s.%s",
					types.ErrForeignKey, parentTable, tbl.Schema.Name, col.Name)
			}
		}
	}
	return nil
}

func valueExistsInTable(t *TableSnapshot, colName string, val types.Value) bool {
	return valueExistsInTableOpts(t, colName, val, false)
}

func valueExistsInTableIncludePending(t *TableSnapshot, colName string, val types.Value) bool {
	return valueExistsInTableOpts(t, colName, val, true)
}

func valueExistsInTableOpts(t *TableSnapshot, colName string, val types.Value, includePendingInsert bool) bool {
	matchState := func(r types.RowRecord) bool {
		if r.State == types.RowCommitted {
			return true
		}
		return includePendingInsert && r.State == types.RowPendingInsert
	}
	if pkCol := t.Schema.PrimaryKeyColumn(); pkCol != nil && pkCol.Name == colName {
		r, ok := t.Rows.Get(makePKKeyFromValue(val))
		return ok && matchState(r)
	}
	if idx, ok := t.Indexes[colName]; ok {
		found := false
		idx.Ascend(IndexKey{Val: val}, func(item IndexKey) bool {
			if types.CompareValue(item.Val, val) != 0 {
				return false
			}
			if r, ok := t.GetRow(item.PK); ok && matchState(r) {
				found = true
				return false
			}
			return true
		})
		return found
	}
	found := false
	t.Rows.Scan(func(r types.RowRecord) bool {
		if !matchState(r) {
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
