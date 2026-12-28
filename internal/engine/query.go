package engine

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"tgdb/internal/schema"
	"tgdb/internal/types"
)

// ExecuteQuery executes a lock-free SELECT query against an immutable DBSnapshot
// using a single-index rule-based planner (PK exact -> secondary index eq/in/range -> full scan).
func ExecuteQuery(snap *DBSnapshot, q types.QueryPlan) (types.QueryResult, error) {
	tbl, ok := snap.Tables[q.Table]
	if !ok {
		return types.QueryResult{}, fmt.Errorf("%w: %q", types.ErrTableNotFound, q.Table)
	}

	now := time.Now().UTC()
	candidates, indexUsed := selectCandidates(tbl, q.Filters)

	matched := make([]types.RowRecord, 0, len(candidates))
	for _, rec := range candidates {
		if rec.State != types.RowCommitted {
			continue
		}
		// Lazy schema projection if row was written under an older schema version.
		if rec.SchemaVer < tbl.Schema.Version {
			rec.Cols = schema.ProjectRowLazily(tbl.Schema, rec.Cols, now)
		}
		if matchesAllFilters(rec, q.Filters) {
			matched = append(matched, rec)
		}
	}

	totalCount := len(matched)

	// Sort results if ORDER BY specified.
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
			return matched[i].ID < matched[j].ID
		})
	}

	// Apply OFFSET and LIMIT.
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

func selectCandidates(tbl *TableSnapshot, filters []types.FilterCondition) ([]types.RowRecord, string) {
	pkCol := tbl.Schema.PrimaryKeyColumn()

	// 1. Exact PK equality or IN lookup.
	if pkCol != nil {
		for _, f := range filters {
			if f.Column == pkCol.Name && f.Op == types.OpEq {
				if rec, ok := tbl.Rows.Get(types.RowRecord{ID: f.Value.FormatPKString()}); ok {
					return []types.RowRecord{rec}, "pk:" + pkCol.Name
				}
				return nil, "pk:" + pkCol.Name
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
					if rec, ok := tbl.Rows.Get(types.RowRecord{ID: k}); ok {
						out = append(out, rec)
					}
				}
				return out, "pk:" + pkCol.Name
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
			idx.Ascend(IndexKey{Val: f.Value, PK: ""}, func(item IndexKey) bool {
				if types.CompareValue(item.Val, f.Value) != 0 {
					return false
				}
				if rec, ok := tbl.Rows.Get(types.RowRecord{ID: item.PK}); ok {
					out = append(out, rec)
				}
				return true
			})
			return out, "idx:" + f.Column
		}
		if f.Op == types.OpIn {
			var out []types.RowRecord
			seen := make(map[string]bool)
			for _, v := range f.Values {
				idx.Ascend(IndexKey{Val: v, PK: ""}, func(item IndexKey) bool {
					if types.CompareValue(item.Val, v) != 0 {
						return false
					}
					if !seen[item.PK] {
						seen[item.PK] = true
						if rec, ok := tbl.Rows.Get(types.RowRecord{ID: item.PK}); ok {
							out = append(out, rec)
						}
					}
					return true
				})
			}
			return out, "idx:" + f.Column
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
			idx.Ascend(IndexKey{Val: f.Value, PK: ""}, func(item IndexKey) bool {
				cmp := types.CompareValue(item.Val, f.Value)
				if f.Op == types.OpGt && cmp <= 0 {
					return true
				}
				if rec, ok := tbl.Rows.Get(types.RowRecord{ID: item.PK}); ok {
					out = append(out, rec)
				}
				return true
			})
			return out, "idx_range:" + f.Column
		case types.OpLt, types.OpLte:
			var out []types.RowRecord
			idx.Scan(func(item IndexKey) bool {
				cmp := types.CompareValue(item.Val, f.Value)
				if f.Op == types.OpLt && cmp >= 0 {
					return false
				}
				if f.Op == types.OpLte && cmp > 0 {
					return false
				}
				if rec, ok := tbl.Rows.Get(types.RowRecord{ID: item.PK}); ok {
					out = append(out, rec)
				}
				return true
			})
			return out, "idx_range:" + f.Column
		}
	}

	// 4. Full table scan.
	out := make([]types.RowRecord, 0, tbl.Rows.Len())
	tbl.Rows.Scan(func(rec types.RowRecord) bool {
		out = append(out, rec)
		return true
	})
	return out, "seq_scan"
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

// matchLike matches SQL LIKE patterns (% = any sequence, _ = any single rune).
// Also supports * as an alias for % (PostgREST convention).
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
