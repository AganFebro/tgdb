package api

import (
	"fmt"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"

	"tgdb/internal/schema"
	"tgdb/internal/types"
)

const (
	defaultQueryLimit = 100
	maxQueryLimit     = 1000
	maxInFilterItems  = 500
)

var reservedQueryParams = map[string]bool{
	"select": true,
	"order":  true,
	"limit":  true,
	"offset": true,
	"count":  true,
	"all":    true,
	"apikey": true,
}

func parseQueryPlan(table string, tblSchema *types.TableSchema, r *http.Request) (types.QueryPlan, error) {
	q := r.URL.Query()
	plan := types.QueryPlan{
		Table: table,
		Limit: defaultQueryLimit,
	}

	if sel := strings.TrimSpace(q.Get("select")); sel != "" {
		for _, part := range strings.Split(sel, ",") {
			col := strings.TrimSpace(part)
			if col != "" {
				plan.Select = append(plan.Select, col)
			}
		}
	}

	if ord := strings.TrimSpace(q.Get("order")); ord != "" {
		for _, part := range strings.Split(ord, ",") {
			specStr := strings.TrimSpace(part)
			if specStr == "" {
				continue
			}
			col, dir, hasDir := strings.Cut(specStr, ".")
			col = strings.TrimSpace(col)
			if col == "" {
				return plan, fmt.Errorf("%w: invalid order clause %q", types.ErrValidation, specStr)
			}
			desc := false
			if hasDir {
				switch strings.ToLower(strings.TrimSpace(dir)) {
				case "asc":
					desc = false
				case "desc":
					desc = true
				default:
					return plan, fmt.Errorf("%w: invalid order direction %q", types.ErrValidation, dir)
				}
			}
			plan.OrderBy = append(plan.OrderBy, types.OrderSpec{Column: col, Desc: desc})
		}
	}

	if limStr := strings.TrimSpace(q.Get("limit")); limStr != "" {
		lim, err := strconv.Atoi(limStr)
		if err != nil || lim <= 0 {
			return plan, fmt.Errorf("%w: invalid limit %q (must be between 1 and %d)", types.ErrValidation, limStr, maxQueryLimit)
		}
		if lim > maxQueryLimit {
			return plan, fmt.Errorf("%w: limit %d exceeds maximum of %d", types.ErrValidation, lim, maxQueryLimit)
		}
		plan.Limit = lim
	}

	if offStr := strings.TrimSpace(q.Get("offset")); offStr != "" {
		off, err := strconv.Atoi(offStr)
		if err != nil || off < 0 {
			return plan, fmt.Errorf("%w: invalid offset %q", types.ErrValidation, offStr)
		}
		plan.Offset = off
	}

	if strings.EqualFold(strings.TrimSpace(q.Get("count")), "exact") || hasPrefer(r, "count=exact") {
		plan.Count = true
	}

	filters, err := parseFilters(tblSchema, q)
	if err != nil {
		return plan, err
	}
	plan.Filters = filters
	return plan, nil
}

func parseFilters(tblSchema *types.TableSchema, q url.Values) ([]types.FilterCondition, error) {
	keys := make([]string, 0, len(q))
	for k := range q {
		if reservedQueryParams[k] {
			continue
		}
		keys = append(keys, k)
	}
	sort.Strings(keys)

	filters := make([]types.FilterCondition, 0, len(keys))
	for _, col := range keys {
		for _, rawExpr := range q[col] {
			cond, err := parseFilterCondition(tblSchema, col, rawExpr)
			if err != nil {
				return nil, err
			}
			filters = append(filters, cond)
		}
	}
	return filters, nil
}

func parseFilterCondition(tblSchema *types.TableSchema, col, rawExpr string) (types.FilterCondition, error) {
	opStr, valStr, found := strings.Cut(rawExpr, ".")
	if !found {
		return types.FilterCondition{}, fmt.Errorf("%w: filter %q=%q must be formatted as op.value", types.ErrValidation, col, rawExpr)
	}

	op := types.FilterOp(strings.ToLower(strings.TrimSpace(opStr)))
	cond := types.FilterCondition{
		Column: col,
		Op:     op,
	}

	var colDef *types.ColumnDef
	if tblSchema != nil {
		colDef = tblSchema.ColumnByName(col)
	}

	switch op {
	case types.OpEq, types.OpNeq, types.OpGt, types.OpGte, types.OpLt, types.OpLte:
		v, err := coerceFilterScalar(colDef, valStr)
		if err != nil {
			return types.FilterCondition{}, fmt.Errorf("%w: column %q: %v", types.ErrValidation, col, err)
		}
		cond.Value = v

	case types.OpLike, types.OpILike:
		cond.Value = types.StringValue(valStr)

	case types.OpIs:
		switch strings.ToLower(strings.TrimSpace(valStr)) {
		case "null":
			cond.Value = types.NullValue()
		case "true":
			cond.Value = types.BoolValue(true)
		case "false":
			cond.Value = types.BoolValue(false)
		default:
			return types.FilterCondition{}, fmt.Errorf("%w: invalid 'is' filter value %q (expected null, true, or false)", types.ErrValidation, valStr)
		}

	case types.OpIn:
		trimmed := strings.TrimSpace(valStr)
		if len(trimmed) < 2 || trimmed[0] != '(' || trimmed[len(trimmed)-1] != ')' {
			return types.FilterCondition{}, fmt.Errorf("%w: 'in' filter must be formatted as in.(a,b,c)", types.ErrValidation)
		}
		inner := trimmed[1 : len(trimmed)-1]
		if strings.TrimSpace(inner) == "" {
			cond.Values = []types.Value{}
			return cond, nil
		}
		items, err := splitInList(inner, maxInFilterItems)
		if err != nil {
			return types.FilterCondition{}, fmt.Errorf("%w: invalid 'in' list %q: %v", types.ErrValidation, valStr, err)
		}
		vals := make([]types.Value, 0, len(items))
		for _, item := range items {
			v, err := coerceFilterScalar(colDef, item)
			if err != nil {
				return types.FilterCondition{}, fmt.Errorf("%w: column %q in list item %q: %v", types.ErrValidation, col, item, err)
			}
			vals = append(vals, v)
		}
		cond.Values = vals

	default:
		return types.FilterCondition{}, fmt.Errorf("%w: unsupported filter operator %q", types.ErrValidation, opStr)
	}

	return cond, nil
}

func coerceFilterScalar(colDef *types.ColumnDef, raw string) (types.Value, error) {
	if colDef != nil {
		return schema.CoerceValue(colDef.Type, raw)
	}
	// Fallback smart inference for untyped / non-strict columns.
	switch strings.ToLower(raw) {
	case "null":
		return types.NullValue(), nil
	case "true":
		return types.BoolValue(true), nil
	case "false":
		return types.BoolValue(false), nil
	}
	if i, err := strconv.ParseInt(raw, 10, 64); err == nil {
		return types.IntValue(i), nil
	}
	if f, err := strconv.ParseFloat(raw, 64); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
		return types.FloatValue(f), nil
	}
	return types.FromAny(raw)
}

func coerceFilterAny(colDef *types.ColumnDef, raw any) (types.Value, error) {
	if colDef != nil {
		return schema.CoerceValue(colDef.Type, raw)
	}
	return types.FromAny(raw)
}

// splitInList splits a PostgREST in.(...) list supporting optional double-quoted items
// and enforces maxItems during scanning to prevent memory DoS.
func splitInList(s string, maxItems int) ([]string, error) {
	var out []string
	var cur strings.Builder
	inQuotes := false
	escaped := false

	for i := 0; i < len(s); i++ {
		ch := s[i]
		if escaped {
			cur.WriteByte(ch)
			escaped = false
			continue
		}
		if inQuotes {
			if ch == '\\' {
				escaped = true
				continue
			}
			if ch == '"' {
				inQuotes = false
				continue
			}
			cur.WriteByte(ch)
			continue
		}
		switch ch {
		case '"':
			inQuotes = true
		case ',':
			out = append(out, strings.TrimSpace(cur.String()))
			if maxItems > 0 && len(out) >= maxItems {
				return nil, fmt.Errorf("'in' filter exceeds maximum of %d items", maxItems)
			}
			cur.Reset()
		default:
			cur.WriteByte(ch)
		}
	}
	if inQuotes {
		return nil, fmt.Errorf("unterminated quote")
	}
	out = append(out, strings.TrimSpace(cur.String()))
	if maxItems > 0 && len(out) > maxItems {
		return nil, fmt.Errorf("'in' filter exceeds maximum of %d items", maxItems)
	}
	return out, nil
}

func parseWriteOpts(r *http.Request, allowVersion bool) (types.WriteOpts, error) {
	opts := types.WriteOpts{
		Durability: types.DurabilitySync,
	}

	if dur := strings.ToLower(strings.TrimSpace(r.Header.Get("X-TGDB-Durability"))); dur != "" {
		switch dur {
		case "sync":
			opts.Durability = types.DurabilitySync
		case "async":
			opts.Durability = types.DurabilityAsync
		default:
			return opts, fmt.Errorf("%w: invalid X-TGDB-Durability %q (expected sync or async)", types.ErrValidation, dur)
		}
	}

	if allowVersion {
		verRaw := strings.TrimSpace(r.Header.Get("X-TGDB-Version"))
		if verRaw == "" {
			verRaw = strings.TrimSpace(r.Header.Get("If-Match"))
		}
		if verRaw != "" && verRaw != "*" {
			verRaw = strings.TrimPrefix(verRaw, "W/")
			verRaw = strings.Trim(verRaw, `"`)
			v, err := strconv.ParseUint(verRaw, 10, 64)
			if err != nil {
				return opts, fmt.Errorf("%w: invalid optimistic lock version %q", types.ErrValidation, verRaw)
			}
			opts.ExpectedVersion = &v
		}
	}

	return opts, nil
}
