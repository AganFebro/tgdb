package engine

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"tgdb/internal/schema"
	"tgdb/internal/types"
)

// ExecuteQuery executes a lock-free SELECT query against an immutable DBSnapshot
// using a single-index rule-based planner with B-Tree reverse iteration early-stop
// for ORDER BY ... LIMIT queries and periodic ctx cancellation checks.
func ExecuteQuery(ctx context.Context, snap *DBSnapshot, q types.QueryPlan) (types.QueryResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return types.QueryResult{}, err
	}

	tbl, ok := snap.Tables[q.Table]
	if !ok {
		return types.QueryResult{}, fmt.Errorf("%w: %q", types.ErrTableNotFound, q.Table)
	}

	now := time.Now().UTC()

	// Fast path: single-column ORDER BY on PK or indexed column with LIMIT (and either !Count
	// or unfiltered Count where O(1) CommittedRowCount() gives the exact total!) walks the CoW
	// B-Tree directly in ascending/descending order and stops after offset+limit!
	if (!q.Count || len(q.Filters) == 0) && q.Limit > 0 && len(q.OrderBy) == 1 && !hasSelectiveEqualityIndex(tbl, q.Filters) {
		if res, handled, err := tryOrderedIndexEarlyStop(ctx, tbl, q, now); err != nil {
			return types.QueryResult{}, err
		} else if handled {
			return res, nil
		}
	}

	candidates, indexUsed, err := selectCandidates(ctx, tbl, q.Filters)
	if err != nil {
		return types.QueryResult{}, err
	}

	matched := make([]types.RowRecord, 0, min(len(candidates), 256))
	for i, rec := range candidates {
		if i&511 == 511 {
			if err := ctx.Err(); err != nil {
				return types.QueryResult{}, err
			}
		}
		if rec.State != types.RowCommitted {
			continue
		}
		if rec.SchemaVer < tbl.Schema.Version {
			rec.Cols = schema.ProjectRowLazily(tbl.Schema, rec.Cols, now)
		}
		if matchesAllFilters(rec, q.Filters) {
			matched = append(matched, rec)
		}
	}

	totalCount := -1
	if q.Count {
		totalCount = len(matched)
	}

	if len(q.OrderBy) > 0 {
		sort.SliceStable(matched, func(i, j int) bool {
			for _, ord := range q.OrderBy {
				vi, okI := matched[i].Cols[ord.Column]
				if !okI {
					vi = types.NullValue()
				}
				vj, okJ := matched[j].Cols[ord.Column]
				if !okJ {
					vj = types.NullValue()
				}
				cmp := types.CompareValue(vi, vj)
				if cmp != 0 {
					if ord.Desc {
						return cmp > 0
					}
					return cmp < 0
				}
			}
			return rowRecordLess(matched[i], matched[j])
		})
	}

	start := q.Offset
	if start < 0 {
		start = 0
	}
	if start >= len(matched) {
		matched = nil
	} else {
		matched = matched[start:]
		if q.Limit > 0 && q.Limit < len(matched) {
			matched = matched[:q.Limit]
		}
	}

	return types.QueryResult{
		Rows:       matched,
		TotalCount: totalCount,
		IndexUsed:  indexUsed,
	}, nil
}

func hasSelectiveEqualityIndex(tbl *TableSnapshot, filters []types.FilterCondition) bool {
	pkCol := tbl.Schema.PrimaryKeyColumn()
	for _, f := range filters {
		if f.Op != types.OpEq && f.Op != types.OpIn {
			continue
		}
		if pkCol != nil && f.Column == pkCol.Name {
			return true
		}
		if _, ok := tbl.Indexes[f.Column]; ok {
			return true
		}
	}
	return false
}

// tryOrderedIndexEarlyStop walks PK or secondary index B-Tree in forward/reverse order,
// stopping immediately after collecting q.Offset + q.Limit matching rows (O(log N + K)).
func tryOrderedIndexEarlyStop(ctx context.Context, tbl *TableSnapshot, q types.QueryPlan, now time.Time) (types.QueryResult, bool, error) {
	ord := q.OrderBy[0]
	offset := max(0, q.Offset)
	need := offset + q.Limit

	pkCol := tbl.Schema.PrimaryKeyColumn()
	if pkCol != nil && ord.Column == pkCol.Name {
		var rows []types.RowRecord
		var scanErr error
		seen := 0
		visit := func(rec types.RowRecord) bool {
			seen++
			if seen&511 == 0 {
				if err := ctx.Err(); err != nil {
					scanErr = err
					return false
				}
			}
			if rec.State != types.RowCommitted {
				return true
			}
			if rec.SchemaVer < tbl.Schema.Version {
				rec.Cols = schema.ProjectRowLazily(tbl.Schema, rec.Cols, now)
			}
			if !matchesAllFilters(rec, q.Filters) {
				return true
			}
			rows = append(rows, rec)
			return len(rows) < need
		}
		if ord.Desc {
			tbl.Rows.Reverse(visit)
		} else {
			tbl.Rows.Scan(visit)
		}
		if scanErr != nil {
			return types.QueryResult{}, true, scanErr
		}
		if offset >= len(rows) {
			rows = nil
		} else {
			rows = rows[offset:]
		}
		total := -1
		if q.Count && len(q.Filters) == 0 {
			total = tbl.CommittedRowCount()
		}
		return types.QueryResult{Rows: rows, TotalCount: total, IndexUsed: "pk_order:" + pkCol.Name}, true, nil
	}

	idx, ok := tbl.Indexes[ord.Column]
	if !ok {
		return types.QueryResult{}, false, nil
	}
	var rows []types.RowRecord
	var scanErr error
	seen := 0
	visitIdx := func(item IndexKey) bool {
		seen++
		if seen&511 == 0 {
			if err := ctx.Err(); err != nil {
				scanErr = err
				return false
			}
		}
		rec, exists := tbl.GetRow(item.PK)
		if !exists || rec.State != types.RowCommitted {
			return true
		}
		if rec.SchemaVer < tbl.Schema.Version {
			rec.Cols = schema.ProjectRowLazily(tbl.Schema, rec.Cols, now)
		}
		if !matchesAllFilters(rec, q.Filters) {
			return true
		}
		rows = append(rows, rec)
		return len(rows) < need
	}
	if ord.Desc {
		idx.Reverse(visitIdx)
	} else {
		idx.Scan(visitIdx)
	}
	if scanErr != nil {
		return types.QueryResult{}, true, scanErr
	}
	if offset >= len(rows) {
		rows = nil
	} else {
		rows = rows[offset:]
	}
	total := -1
	if q.Count && len(q.Filters) == 0 {
		total = tbl.CommittedRowCount()
	}
	return types.QueryResult{Rows: rows, TotalCount: total, IndexUsed: "idx_order:" + ord.Column}, true, nil
}

func selectCandidates(ctx context.Context, tbl *TableSnapshot, filters []types.FilterCondition) ([]types.RowRecord, string, error) {
	pkCol := tbl.Schema.PrimaryKeyColumn()

	// 1. Exact PK equality or IN lookup.
	if pkCol != nil {
		for _, f := range filters {
			if f.Column == pkCol.Name && f.Op == types.OpEq {
				if rec, ok := tbl.Rows.Get(makePKKeyFromValue(f.Value)); ok {
					return []types.RowRecord{rec}, "pk:" + pkCol.Name, nil
				}
				return nil, "pk:" + pkCol.Name, nil
			}
			if f.Column == pkCol.Name && f.Op == types.OpIn {
				out := make([]types.RowRecord, 0, len(f.Values))
				seen := make(map[string]bool, len(f.Values))
				for _, v := range f.Values {
					k := v.FormatPKString()
					if seen[k] {
						continue
					}
					seen[k] = true
					if rec, ok := tbl.Rows.Get(makePKKeyFromValue(v)); ok {
						out = append(out, rec)
					}
				}
				return out, "pk:" + pkCol.Name, nil
			}
		}
	}

	// 2. Secondary index equality or IN lookup.
	for _, f := range filters {
		idx, ok := tbl.Indexes[f.Column]
		if !ok {
			continue
		}
		if f.Op == types.OpEq {
			var out []types.RowRecord
			idx.Ascend(IndexKey{Val: f.Value}, func(item IndexKey) bool {
				if types.CompareValue(item.Val, f.Value) != 0 {
					return false
				}
				if rec, ok := tbl.GetRow(item.PK); ok {
					out = append(out, rec)
				}
				return true
			})
			return out, "idx:" + f.Column, nil
		}
		if f.Op == types.OpIn {
			var out []types.RowRecord
			seen := make(map[string]bool)
			for _, v := range f.Values {
				idx.Ascend(IndexKey{Val: v}, func(item IndexKey) bool {
					if types.CompareValue(item.Val, v) != 0 {
						return false
					}
					if !seen[item.PK] {
						seen[item.PK] = true
						if rec, ok := tbl.GetRow(item.PK); ok {
							out = append(out, rec)
						}
					}
					return true
				})
			}
			return out, "idx:" + f.Column, nil
		}
	}

	// 3. Secondary index range lookup (gt/gte/lt/lte).
	for _, f := range filters {
		idx, ok := tbl.Indexes[f.Column]
		if !ok {
			continue
		}
		switch f.Op {
		case types.OpGt, types.OpGte:
			var out []types.RowRecord
			var scanErr error
			n := 0
			idx.Ascend(IndexKey{Val: f.Value}, func(item IndexKey) bool {
				n++
				if n&511 == 0 {
					if err := ctx.Err(); err != nil {
						scanErr = err
						return false
					}
				}
				cmp := types.CompareValue(item.Val, f.Value)
				if f.Op == types.OpGt && cmp <= 0 {
					return true
				}
				if rec, ok := tbl.GetRow(item.PK); ok {
					out = append(out, rec)
				}
				return true
			})
			if scanErr != nil {
				return nil, "", scanErr
			}
			return out, "idx_range:" + f.Column, nil
		case types.OpLt, types.OpLte:
			var out []types.RowRecord
			var scanErr error
			n := 0
			idx.Scan(func(item IndexKey) bool {
				n++
				if n&511 == 0 {
					if err := ctx.Err(); err != nil {
						scanErr = err
						return false
					}
				}
				cmp := types.CompareValue(item.Val, f.Value)
				if f.Op == types.OpLt && cmp >= 0 {
					return false
				}
				if f.Op == types.OpLte && cmp > 0 {
					return false
				}
				if rec, ok := tbl.GetRow(item.PK); ok {
					out = append(out, rec)
				}
				return true
			})
			if scanErr != nil {
				return nil, "", scanErr
			}
			return out, "idx_range:" + f.Column, nil
		}
	}

	// 4. Full table scan with periodic cancellation check.
	out := make([]types.RowRecord, 0, tbl.Rows.Len())
	var scanErr error
	n := 0
	tbl.Rows.Scan(func(rec types.RowRecord) bool {
		n++
		if n&511 == 0 {
			if err := ctx.Err(); err != nil {
				scanErr = err
				return false
			}
		}
		out = append(out, rec)
		return true
	})
	if scanErr != nil {
		return nil, "", scanErr
	}
	return out, "seq_scan", nil
}

func matchesAllFilters(rec types.RowRecord, filters []types.FilterCondition) bool {
	for _, f := range filters {
		val, ok := rec.Cols[f.Column]
		if !ok {
			val = types.NullValue()
		}
		if !evalFilter(val, f) {
			return false
		}
	}
	return true
}

func evalFilter(val types.Value, f types.FilterCondition) bool {
	switch f.Op {
	case types.OpEq:
		if val.IsNull() || f.Value.IsNull() {
			return val.IsNull() && f.Value.IsNull()
		}
		return types.CompareValue(val, f.Value) == 0
	case types.OpNeq:
		if val.IsNull() && f.Value.IsNull() {
			return false
		}
		return types.CompareValue(val, f.Value) != 0
	case types.OpGt:
		if val.IsNull() {
			return false
		}
		return types.CompareValue(val, f.Value) > 0
	case types.OpGte:
		if val.IsNull() {
			return false
		}
		return types.CompareValue(val, f.Value) >= 0
	case types.OpLt:
		if val.IsNull() {
			return false
		}
		return types.CompareValue(val, f.Value) < 0
	case types.OpLte:
		if val.IsNull() {
			return false
		}
		return types.CompareValue(val, f.Value) <= 0
	case types.OpIs:
		if f.Value.IsNull() {
			return val.IsNull()
		}
		if f.Value.Kind == types.ValBool {
			return val.Kind == types.ValBool && val.Bool == f.Value.Bool
		}
		return types.CompareValue(val, f.Value) == 0
	case types.OpIn:
		for _, cand := range f.Values {
			if types.CompareValue(val, cand) == 0 {
				return true
			}
		}
		return false
	case types.OpLike:
		if val.IsNull() {
			return false
		}
		return matchLike(val.FormatPKString(), f.Value.FormatPKString(), false)
	case types.OpILike:
		if val.IsNull() {
			return false
		}
		return matchLike(val.FormatPKString(), f.Value.FormatPKString(), true)
	default:
		return false
	}
}

// matchLike matches SQL LIKE patterns (% or * = any sequence, _ = any single rune).
func matchLike(s, pattern string, caseInsensitive bool) bool {
	if caseInsensitive {
		s = strings.ToLower(s)
		pattern = strings.ToLower(pattern)
	}
	sr := []rune(s)
	pr := []rune(strings.ReplaceAll(pattern, "*", "%"))

	si, pi := 0, 0
	starIdx, matchIdx := -1, 0
	for si < len(sr) {
		if pi < len(pr) && (pr[pi] == '_' || pr[pi] == sr[si]) {
			si++
			pi++
		} else if pi < len(pr) && pr[pi] == '%' {
			starIdx = pi
			matchIdx = si
			pi++
		} else if starIdx != -1 {
			pi = starIdx + 1
			matchIdx++
			si = matchIdx
		} else {
			return false
		}
	}
	for pi < len(pr) && pr[pi] == '%' {
		pi++
	}
	return pi == len(pr)
}
