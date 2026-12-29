package schema

import (
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"tgdb/internal/types"
)

var validIdentRe = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]{0,63}$`)

// ValidateTableSchema checks that a TableSchema definition is well-formed.
func ValidateTableSchema(s *types.TableSchema) error {
	if s == nil {
		return fmt.Errorf("%w: schema is nil", types.ErrValidation)
	}
	if !validIdentRe.MatchString(s.Name) {
		return fmt.Errorf("%w: invalid table name %q", types.ErrValidation, s.Name)
	}
	if len(s.Columns) == 0 {
		return fmt.Errorf("%w: table %q must have at least one column", types.ErrValidation, s.Name)
	}

	seen := make(map[string]bool, len(s.Columns))
	pkCount := 0
	for i := range s.Columns {
		c := &s.Columns[i]
		if !validIdentRe.MatchString(c.Name) {
			return fmt.Errorf("%w: invalid column name %q", types.ErrValidation, c.Name)
		}
		if strings.HasPrefix(c.Name, "_") {
			return fmt.Errorf("%w: column name %q cannot start with '_'", types.ErrValidation, c.Name)
		}
		if seen[c.Name] {
			return fmt.Errorf("%w: duplicate column %q", types.ErrValidation, c.Name)
		}
		seen[c.Name] = true

		if !IsValidColumnType(c.Type) {
			return fmt.Errorf("%w: unsupported column type %q for %q", types.ErrValidation, c.Type, c.Name)
		}
		if c.PrimaryKey {
			pkCount++
			c.NotNull = true
			c.Unique = true
		}
		if c.Type == types.ColSerial && c.Default == nil {
			c.Default = "serial"
		}
		if c.References != "" {
			parts := strings.Split(c.References, ".")
			if len(parts) != 2 || !validIdentRe.MatchString(parts[0]) || !validIdentRe.MatchString(parts[1]) {
				return fmt.Errorf("%w: invalid references %q on column %q (expected table.column)", types.ErrValidation, c.References, c.Name)
			}
		}
	}
	if pkCount == 0 {
		return fmt.Errorf("%w: table %q must declare a primary_key column", types.ErrValidation, s.Name)
	}
	if pkCount > 1 {
		return fmt.Errorf("%w: composite primary keys are not supported in v1", types.ErrValidation)
	}
	return nil
}

// IsValidColumnType reports whether t is a supported ColumnType.
func IsValidColumnType(t types.ColumnType) bool {
	switch t {
	case types.ColString, types.ColInt, types.ColFloat, types.ColBool,
		types.ColUUID, types.ColSerial, types.ColTimestamp, types.ColJSON:
		return true
	default:
		return false
	}
}

// CoerceValue coerces raw into a canonical Value matching colType.
func CoerceValue(colType types.ColumnType, raw any) (types.Value, error) {
	if raw == nil {
		return types.NullValue(), nil
	}
	if v, ok := raw.(types.Value); ok {
		return coerceFromValue(colType, v)
	}

	switch colType {
	case types.ColString:
		switch x := raw.(type) {
		case string:
			return types.StringValue(x), nil
		default:
			return types.NullValue(), fmt.Errorf("%w: expected string, got %T", types.ErrValidation, raw)
		}

	case types.ColInt, types.ColSerial:
		return parseIntValue(raw)

	case types.ColFloat:
		return parseFloatValue(raw)

	case types.ColBool:
		switch x := raw.(type) {
		case bool:
			return types.BoolValue(x), nil
		case string:
			b, err := strconv.ParseBool(x)
			if err != nil {
				return types.NullValue(), fmt.Errorf("%w: expected bool, got %q", types.ErrValidation, x)
			}
			return types.BoolValue(b), nil
		default:
			return types.NullValue(), fmt.Errorf("%w: expected bool, got %T", types.ErrValidation, raw)
		}

	case types.ColUUID:
		s, ok := raw.(string)
		if !ok {
			return types.NullValue(), fmt.Errorf("%w: expected uuid string, got %T", types.ErrValidation, raw)
		}
		parsed, err := uuid.Parse(s)
		if err != nil {
			return types.NullValue(), fmt.Errorf("%w: invalid uuid %q", types.ErrValidation, s)
		}
		return types.UUIDValue(parsed.String()), nil

	case types.ColTimestamp:
		return parseTimeValue(raw)

	case types.ColJSON:
		switch x := raw.(type) {
		case json.RawMessage:
			if !json.Valid(x) {
				return types.NullValue(), fmt.Errorf("%w: invalid json", types.ErrValidation)
			}
			return types.JSONValue(x), nil
		case string:
			if json.Valid([]byte(x)) {
				return types.JSONValue([]byte(x)), nil
			}
			b, _ := json.Marshal(x)
			return types.JSONValue(b), nil
		default:
			b, err := json.Marshal(x)
			if err != nil {
				return types.NullValue(), fmt.Errorf("%w: invalid json value: %v", types.ErrValidation, err)
			}
			return types.JSONValue(b), nil
		}

	default:
		return types.FromAny(raw)
	}
}

func coerceFromValue(colType types.ColumnType, v types.Value) (types.Value, error) {
	if v.IsNull() {
		return v, nil
	}
	return CoerceValue(colType, v.ToAny())
}

func parseIntValue(raw any) (types.Value, error) {
	switch x := raw.(type) {
	case int:
		return types.IntValue(int64(x)), nil
	case int64:
		return types.IntValue(x), nil
	case int32:
		return types.IntValue(int64(x)), nil
	case uint64:
		if x > math.MaxInt64 {
			return types.NullValue(), fmt.Errorf("%w: int64 overflow", types.ErrValidation)
		}
		return types.IntValue(int64(x)), nil
	case json.Number:
		s := x.String()
		i, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return types.NullValue(), fmt.Errorf("%w: expected integer, got %q", types.ErrValidation, s)
		}
		return types.IntValue(i), nil
	case float64:
		if math.Trunc(x) != x || math.IsNaN(x) || math.IsInf(x, 0) || x < float64(math.MinInt64) || x >= 9223372036854775808.0 {
			return types.NullValue(), fmt.Errorf("%w: expected integer, got %v", types.ErrValidation, x)
		}
		return types.IntValue(int64(x)), nil
	case string:
		i, err := strconv.ParseInt(x, 10, 64)
		if err != nil {
			return types.NullValue(), fmt.Errorf("%w: expected integer, got %q", types.ErrValidation, x)
		}
		return types.IntValue(i), nil
	default:
		return types.NullValue(), fmt.Errorf("%w: expected int, got %T", types.ErrValidation, raw)
	}
}

func parseFloatValue(raw any) (types.Value, error) {
	switch x := raw.(type) {
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return types.NullValue(), fmt.Errorf("%w: non-finite float", types.ErrValidation)
		}
		return types.FloatValue(x), nil
	case float32:
		f := float64(x)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return types.NullValue(), fmt.Errorf("%w: non-finite float", types.ErrValidation)
		}
		return types.FloatValue(f), nil
	case int:
		return types.FloatValue(float64(x)), nil
	case int64:
		return types.FloatValue(float64(x)), nil
	case json.Number:
		f, err := strconv.ParseFloat(x.String(), 64)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return types.NullValue(), fmt.Errorf("%w: expected float, got %q", types.ErrValidation, x.String())
		}
		return types.FloatValue(f), nil
	case string:
		f, err := strconv.ParseFloat(x, 64)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return types.NullValue(), fmt.Errorf("%w: expected float, got %q", types.ErrValidation, x)
		}
		return types.FloatValue(f), nil
	default:
		return types.NullValue(), fmt.Errorf("%w: expected float, got %T", types.ErrValidation, raw)
	}
}

func parseTimeValue(raw any) (types.Value, error) {
	switch x := raw.(type) {
	case time.Time:
		return types.TimeValue(x), nil
	case int64:
		return types.TimeUnixNanoValue(x), nil
	case json.Number:
		i, err := strconv.ParseInt(x.String(), 10, 64)
		if err != nil {
			return types.NullValue(), fmt.Errorf("%w: invalid timestamp %q", types.ErrValidation, x.String())
		}
		// Heuristic: seconds vs ms vs nanos
		switch {
		case i < 1e11:
			return types.TimeValue(time.Unix(i, 0)), nil
		case i < 1e14:
			return types.TimeValue(time.UnixMilli(i)), nil
		default:
			return types.TimeUnixNanoValue(i), nil
		}
	case string:
		layouts := []string{
			time.RFC3339Nano,
			time.RFC3339,
			"2006-01-02 15:04:05",
			"2006-01-02",
		}
		for _, layout := range layouts {
			if t, err := time.Parse(layout, x); err == nil {
				return types.TimeValue(t), nil
			}
		}
		return types.NullValue(), fmt.Errorf("%w: invalid timestamp %q", types.ErrValidation, x)
	default:
		return types.NullValue(), fmt.Errorf("%w: expected timestamp, got %T", types.ErrValidation, raw)
	}
}

// EvalDefault evaluates a column's Default expression. nextSerial is invoked only
// when a serial value is needed.
func EvalDefault(col *types.ColumnDef, now time.Time, nextSerial func() int64) (types.Value, bool, error) {
	if col.Default == nil {
		return types.NullValue(), false, nil
	}
	if s, ok := col.Default.(string); ok {
		switch strings.ToLower(s) {
		case "uuidv7", "uuid":
			u, err := uuid.NewV7()
			if err != nil {
				u = uuid.New()
			}
			return types.UUIDValue(u.String()), true, nil
		case "now", "now()":
			return types.TimeValue(now), true, nil
		case "serial":
			if nextSerial == nil {
				return types.NullValue(), false, fmt.Errorf("%w: serial generator missing", types.ErrValidation)
			}
			return types.IntValue(nextSerial()), true, nil
		}
	}
	v, err := CoerceValue(col.Type, col.Default)
	if err != nil {
		return types.NullValue(), false, err
	}
	return v, true, nil
}

// PrepareInsertRow validates and normalizes an input row against schema,
// evaluating defaults and extracting the canonical PK string.
func PrepareInsertRow(s *types.TableSchema, input map[string]any, now time.Time, nextSerial func() int64) (pk string, cols map[string]types.Value, err error) {
	cols = make(map[string]types.Value, len(s.Columns))
	defined := make(map[string]*types.ColumnDef, len(s.Columns))
	for i := range s.Columns {
		c := &s.Columns[i]
		defined[c.Name] = c
	}

	// Check unknown columns in strict mode & capture extra columns in non-strict mode.
	for k, raw := range input {
		if strings.HasPrefix(k, "_") {
			return "", nil, fmt.Errorf("%w: field %q cannot start with '_'", types.ErrValidation, k)
		}
		if _, ok := defined[k]; !ok {
			if s.Strict {
				return "", nil, fmt.Errorf("%w: unknown column %q in strict table %q", types.ErrValidation, k, s.Name)
			}
			v, err := types.FromAny(raw)
			if err != nil {
				return "", nil, fmt.Errorf("%w: column %q: %v", types.ErrValidation, k, err)
			}
			cols[k] = v
		}
	}

	var pkCol *types.ColumnDef
	for i := range s.Columns {
		c := &s.Columns[i]
		if c.PrimaryKey {
			pkCol = c
		}
		raw, present := input[c.Name]
		var val types.Value
		if !present || raw == nil {
			dv, hasDefault, err := EvalDefault(c, now, nextSerial)
			if err != nil {
				return "", nil, fmt.Errorf("%w: column %q default: %v", types.ErrValidation, c.Name, err)
			}
			if hasDefault && (!present || raw == nil) {
				val = dv
			} else {
				val = types.NullValue()
			}
		} else {
			var err error
			val, err = CoerceValue(c.Type, raw)
			if err != nil {
				return "", nil, fmt.Errorf("%w: column %q: %v", types.ErrValidation, c.Name, err)
			}
		}
		if c.NotNull && val.IsNull() {
			return "", nil, fmt.Errorf("%w: column %q cannot be null", types.ErrValidation, c.Name)
		}
		cols[c.Name] = val
	}

	if pkCol == nil {
		return "", nil, fmt.Errorf("%w: schema %q missing primary key", types.ErrValidation, s.Name)
	}
	pkVal := cols[pkCol.Name]
	if pkVal.IsNull() {
		return "", nil, fmt.Errorf("%w: primary key %q cannot be null", types.ErrValidation, pkCol.Name)
	}
	pk = pkVal.FormatPKString()
	return pk, cols, nil
}

// PrepareUpdateRow applies a patch map onto an existing row's columns and validates against schema.
// Primary key mutations are disallowed in v1 to keep row identity stable.
func PrepareUpdateRow(s *types.TableSchema, existing map[string]types.Value, patch map[string]any) (map[string]types.Value, error) {
	defined := make(map[string]*types.ColumnDef, len(s.Columns))
	for i := range s.Columns {
		defined[s.Columns[i].Name] = &s.Columns[i]
	}

	next := make(map[string]types.Value, len(existing)+len(patch))
	for k, v := range existing {
		next[k] = v
	}

	for k, raw := range patch {
		if strings.HasPrefix(k, "_") {
			return nil, fmt.Errorf("%w: field %q cannot start with '_'", types.ErrValidation, k)
		}
		col, ok := defined[k]
		if !ok {
			if s.Strict {
				return nil, fmt.Errorf("%w: unknown column %q in strict table %q", types.ErrValidation, k, s.Name)
			}
			v, err := types.FromAny(raw)
			if err != nil {
				return nil, fmt.Errorf("%w: column %q: %v", types.ErrValidation, k, err)
			}
			next[k] = v
			continue
		}
		if col.PrimaryKey {
			// Allow no-op patch containing the same PK value, reject changing PK.
			v, err := CoerceValue(col.Type, raw)
			if err != nil {
				return nil, err
			}
			if existingVal, ok := existing[k]; ok && types.CompareValue(v, existingVal) != 0 {
				return nil, fmt.Errorf("%w: primary key column %q is immutable", types.ErrValidation, k)
			}
			continue
		}
		v, err := CoerceValue(col.Type, raw)
		if err != nil {
			return nil, fmt.Errorf("%w: column %q: %v", types.ErrValidation, k, err)
		}
		if col.NotNull && v.IsNull() {
			return nil, fmt.Errorf("%w: column %q cannot be null", types.ErrValidation, k)
		}
		next[k] = v
	}

	// Ensure all defined NOT NULL columns remain non-null.
	for i := range s.Columns {
		c := &s.Columns[i]
		v, ok := next[c.Name]
		if !ok {
			v = types.NullValue()
			next[c.Name] = v
		}
		if c.NotNull && v.IsNull() {
			return nil, fmt.Errorf("%w: column %q cannot be null", types.ErrValidation, c.Name)
		}
	}
	return next, nil
}

// ProjectRowLazily projects a row written under an older schema version onto
// the current schema: fills missing defaults and strips dropped columns (in strict mode).
func ProjectRowLazily(s *types.TableSchema, row map[string]types.Value, now time.Time) map[string]types.Value {
	defined := make(map[string]*types.ColumnDef, len(s.Columns))
	for i := range s.Columns {
		defined[s.Columns[i].Name] = &s.Columns[i]
	}

	out := make(map[string]types.Value, len(s.Columns))
	for k, v := range row {
		if _, ok := defined[k]; ok || !s.Strict {
			out[k] = v
		}
	}
	for i := range s.Columns {
		c := &s.Columns[i]
		if _, exists := out[c.Name]; !exists {
			if dv, hasDef, err := EvalDefault(c, now, nil); err == nil && hasDef {
				out[c.Name] = dv
			} else {
				out[c.Name] = types.NullValue()
			}
		}
	}
	return out
}

// DecodeEnvelopeData decodes an Envelope's Data JSON payload into typed column values using schema.
func DecodeEnvelopeData(s *types.TableSchema, data []byte, now time.Time) (map[string]types.Value, error) {
	rawMap, err := types.DecodeJSONMap(data)
	if err != nil {
		return nil, err
	}
	defined := make(map[string]*types.ColumnDef, len(s.Columns))
	for i := range s.Columns {
		defined[s.Columns[i].Name] = &s.Columns[i]
	}
	cols := make(map[string]types.Value, len(rawMap))
	for k, raw := range rawMap {
		if c, ok := defined[k]; ok {
			v, err := CoerceValue(c.Type, raw)
			if err != nil {
				return nil, fmt.Errorf("%w: column %q: %v", types.ErrValidation, k, err)
			}
			cols[k] = v
		} else if !s.Strict {
			v, err := types.FromAny(raw)
			if err != nil {
				return nil, err
			}
			cols[k] = v
		}
	}
	return ProjectRowLazily(s, cols, now), nil
}

// EncodeRowData serializes a typed column map into compact JSON for Envelope.Data.
func EncodeRowData(cols map[string]types.Value) ([]byte, error) {
	raw := make(map[string]any, len(cols))
	for k, v := range cols {
		raw[k] = v.ToAny()
	}
	return json.Marshal(raw)
}

// ApplySchemaPatch validates and computes the next TableSchema version for ALTER TABLE.
func ApplySchemaPatch(cur *types.TableSchema, patch types.SchemaPatch) (*types.TableSchema, error) {
	next := cur.Clone()
	next.Version = cur.Version + 1

	if patch.Strict != nil {
		next.Strict = *patch.Strict
	}
	if patch.ACL != nil {
		next.ACL = *patch.ACL
	}

	// Drop columns first (never allow dropping PK).
	if len(patch.DropColumns) > 0 {
		dropSet := make(map[string]bool, len(patch.DropColumns))
		for _, name := range patch.DropColumns {
			dropSet[name] = true
		}
		kept := make([]types.ColumnDef, 0, len(next.Columns))
		for _, col := range next.Columns {
			if dropSet[col.Name] {
				if col.PrimaryKey {
					return nil, fmt.Errorf("%w: cannot drop primary key column %q", types.ErrValidation, col.Name)
				}
				continue
			}
			kept = append(kept, col)
		}
		next.Columns = kept
	}

	// Add new columns.
	for _, col := range patch.AddColumns {
		if col.PrimaryKey {
			return nil, fmt.Errorf("%w: cannot add primary key column via ALTER TABLE", types.ErrValidation)
		}
		next.Columns = append(next.Columns, col)
	}

	if err := ValidateTableSchema(next); err != nil {
		return nil, err
	}
	return next, nil
}
