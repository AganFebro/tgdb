package types

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// ValueKind represents the canonical runtime type of a column value.
// Its numeric ordering defines the cross-type total order used in B-Trees:
// Null < Bool < Int/Float (numeric) < String < UUID < Time < JSON.
type ValueKind uint8

const (
	ValNull ValueKind = iota
	ValBool
	ValInt
	ValFloat
	ValString
	ValUUID
	ValTime
	ValJSON
)

func (k ValueKind) String() string {
	switch k {
	case ValNull:
		return "null"
	case ValBool:
		return "bool"
	case ValInt:
		return "int"
	case ValFloat:
		return "float"
	case ValString:
		return "string"
	case ValUUID:
		return "uuid"
	case ValTime:
		return "timestamp"
	case ValJSON:
		return "json"
	default:
		return "unknown"
	}
}

// Value is a canonical typed column value supporting panic-free total ordering
// and exact 64-bit integer precision.
type Value struct {
	Kind ValueKind `json:"k"`
	Int  int64     `json:"i,omitempty"`
	Flt  float64   `json:"f,omitempty"`
	Bool bool      `json:"b,omitempty"`
	Str  string    `json:"s,omitempty"` // string, UUID, or canonical JSON
	Time int64     `json:"t,omitempty"` // unix nanoseconds UTC
}

func NullValue() Value                { return Value{Kind: ValNull} }
func BoolValue(b bool) Value          { return Value{Kind: ValBool, Bool: b} }
func IntValue(i int64) Value          { return Value{Kind: ValInt, Int: i} }
func FloatValue(f float64) Value      { return Value{Kind: ValFloat, Flt: f} }
func StringValue(s string) Value      { return Value{Kind: ValString, Str: s} }
func UUIDValue(u string) Value        { return Value{Kind: ValUUID, Str: strings.ToLower(u)} }
func TimeValue(t time.Time) Value     { return Value{Kind: ValTime, Time: t.UTC().UnixNano()} }
func TimeUnixNanoValue(ns int64) Value { return Value{Kind: ValTime, Time: ns} }

func JSONValue(raw []byte) Value {
	var buf bytes.Buffer
	if utf8.Valid(raw) && json.Valid(raw) && json.Compact(&buf, raw) == nil {
		return Value{Kind: ValJSON, Str: buf.String()}
	}
	// Guarantee ValJSON always holds valid UTF-8 JSON bytes.
	enc, _ := json.Marshal(string(raw))
	return Value{Kind: ValJSON, Str: string(enc)}
}

func (v Value) IsNull() bool { return v.Kind == ValNull }

// CompareValue implements a strict weak total order across all ValueKinds.
// Int and Float are compared numerically against each other so mixed numeric
// queries in strict=false tables behave intuitively.
func CompareValue(a, b Value) int {
	// Treat Int and Float as same numeric rank for cross-comparison.
	aNum := a.Kind == ValInt || a.Kind == ValFloat
	bNum := b.Kind == ValInt || b.Kind == ValFloat
	if aNum && bNum {
		return compareNumeric(a, b)
	}
	if a.Kind != b.Kind {
		if a.Kind < b.Kind {
			return -1
		}
		return 1
	}
	switch a.Kind {
	case ValNull:
		return 0
	case ValBool:
		if a.Bool == b.Bool {
			return 0
		}
		if !a.Bool && b.Bool {
			return -1
		}
		return 1
	case ValString, ValUUID, ValJSON:
		return strings.Compare(a.Str, b.Str)
	case ValTime:
		if a.Time < b.Time {
			return -1
		}
		if a.Time > b.Time {
			return 1
		}
		return 0
	default:
		return 0
	}
}

// compareIntFloat compares an exact int64 against a float64 without losing precision
// above 2^53, preserving strict weak ordering transitivity for tidwall/btree!
func compareIntFloat(i int64, f float64) int {
	if math.IsNaN(f) {
		return 1 // NaN sorts strictly before all finite numbers
	}
	if f < -9223372036854775808.0 { // < math.MinInt64 (-2^63)
		return 1
	}
	if f >= 9223372036854775808.0 { // >= 2^63 (all int64 are strictly < 2^63)
		return -1
	}
	trunc := math.Trunc(f)
	fi := int64(trunc)
	if i < fi {
		return -1
	}
	if i > fi {
		return 1
	}
	// Integer parts match: compare 0 against fractional remainder (f - trunc).
	rem := f - trunc
	if rem > 0 {
		return -1
	}
	if rem < 0 {
		return 1
	}
	return 0
}

func compareNumeric(a, b Value) int {
	if a.Kind == ValInt && b.Kind == ValInt {
		if a.Int < b.Int {
			return -1
		}
		if a.Int > b.Int {
			return 1
		}
		return 0
	}
	if a.Kind == ValInt && b.Kind == ValFloat {
		return compareIntFloat(a.Int, b.Flt)
	}
	if a.Kind == ValFloat && b.Kind == ValInt {
		return -compareIntFloat(b.Int, a.Flt)
	}
	af, bf := a.Flt, b.Flt
	if math.IsNaN(af) && math.IsNaN(bf) {
		return 0
	}
	if math.IsNaN(af) {
		return -1
	}
	if math.IsNaN(bf) {
		return 1
	}
	if af < bf {
		return -1
	}
	if af > bf {
		return 1
	}
	return 0
}

// ToAny converts a canonical Value into a JSON-marshalable Go value.
func (v Value) ToAny() any {
	switch v.Kind {
	case ValNull:
		return nil
	case ValBool:
		return v.Bool
	case ValInt:
		return v.Int
	case ValFloat:
		return v.Flt
	case ValString, ValUUID:
		return v.Str
	case ValTime:
		return time.Unix(0, v.Time).UTC().Format(time.RFC3339Nano)
	case ValJSON:
		return json.RawMessage(v.Str)
	default:
		return nil
	}
}

// FormatPKString formats a Value into its canonical primary key string representation.
func (v Value) FormatPKString() string {
	switch v.Kind {
	case ValNull:
		return ""
	case ValBool:
		return strconv.FormatBool(v.Bool)
	case ValInt:
		return strconv.FormatInt(v.Int, 10)
	case ValFloat:
		return strconv.FormatFloat(v.Flt, 'g', -1, 64)
	case ValString, ValUUID, ValJSON:
		return v.Str
	case ValTime:
		return time.Unix(0, v.Time).UTC().Format(time.RFC3339Nano)
	default:
		return fmt.Sprintf("%v", v.ToAny())
	}
}

// FromAny infers a Value from an untyped decoded JSON value (preserving json.Number).
func FromAny(raw any) (Value, error) {
	if raw == nil {
		return NullValue(), nil
	}
	switch x := raw.(type) {
	case Value:
		return x, nil
	case bool:
		return BoolValue(x), nil
	case int:
		return IntValue(int64(x)), nil
	case int64:
		return IntValue(x), nil
	case int32:
		return IntValue(int64(x)), nil
	case uint64:
		if x > math.MaxInt64 {
			return FloatValue(float64(x)), nil
		}
		return IntValue(int64(x)), nil
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return NullValue(), fmt.Errorf("%w: non-finite float", ErrValidation)
		}
		return FloatValue(x), nil
	case json.Number:
		s := x.String()
		if !strings.ContainsAny(s, ".eE") {
			if i, err := strconv.ParseInt(s, 10, 64); err == nil {
				return IntValue(i), nil
			}
		}
		f, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return NullValue(), fmt.Errorf("%w: invalid number %q", ErrValidation, s)
		}
		return FloatValue(f), nil
	case string:
		return StringValue(x), nil
	case time.Time:
		return TimeValue(x), nil
	case json.RawMessage:
		return JSONValue(x), nil
	default:
		b, err := json.Marshal(x)
		if err != nil {
			return NullValue(), fmt.Errorf("%w: unsupported value %T: %v", ErrValidation, raw, err)
		}
		return JSONValue(b), nil
	}
}

// DecodeJSONMap decodes a JSON object into map[string]any using json.UseNumber
// to preserve 64-bit integer precision.
func DecodeJSONMap(data []byte) (map[string]any, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil {
		return nil, err
	}
	if m == nil {
		m = map[string]any{}
	}
	return m, nil
}

// AppendValueJSON appends the JSON encoding of v directly to dst without map/interface allocations.
func AppendValueJSON(dst []byte, v Value) []byte {
	switch v.Kind {
	case ValNull:
		return append(dst, "null"...)
	case ValBool:
		return strconv.AppendBool(dst, v.Bool)
	case ValInt:
		return strconv.AppendInt(dst, v.Int, 10)
	case ValFloat:
		if math.IsNaN(v.Flt) || math.IsInf(v.Flt, 0) {
			return append(dst, "null"...)
		}
		return strconv.AppendFloat(dst, v.Flt, 'g', -1, 64)
	case ValString, ValUUID:
		return appendJSONString(dst, v.Str)
	case ValTime:
		ts := time.Unix(0, v.Time).UTC().Format(time.RFC3339Nano)
		dst = append(dst, '"')
		dst = append(dst, ts...)
		return append(dst, '"')
	case ValJSON:
		if len(v.Str) == 0 {
			return append(dst, "null"...)
		}
		if !utf8.ValidString(v.Str) || !json.Valid([]byte(v.Str)) {
			return appendJSONString(dst, v.Str)
		}
		return append(dst, v.Str...)
	default:
		return append(dst, "null"...)
	}
}

// AppendRowJSON appends the JSON object encoding of rec.Cols (with optional selectCols projection)
// directly into dst with zero intermediate map[string]any allocations.
func AppendRowJSON(dst []byte, cols map[string]Value, selectCols []string) []byte {
	dst = append(dst, '{')
	first := true
	writeKV := func(k string, v Value) {
		if !first {
			dst = append(dst, ',')
		}
		first = false
		dst = appendJSONString(dst, k)
		dst = append(dst, ':')
		dst = AppendValueJSON(dst, v)
	}

	if len(selectCols) == 0 {
		for k, v := range cols {
			writeKV(k, v)
		}
	} else {
		writtenAll := false
		for _, col := range selectCols {
			if col == "*" {
				if !writtenAll {
					writtenAll = true
					for k, v := range cols {
						writeKV(k, v)
					}
				}
				continue
			}
			if v, ok := cols[col]; ok {
				writeKV(col, v)
			}
		}
	}
	return append(dst, '}')
}

func appendJSONString(dst []byte, s string) []byte {
	const hexDigits = "0123456789abcdef"
	dst = append(dst, '"')
	start := 0
	for i := 0; i < len(s); {
		if b := s[i]; b < utf8.RuneSelf {
			if b >= 0x20 && b != '"' && b != '\\' && b != '<' && b != '>' && b != '&' {
				i++
				continue
			}
			if start < i {
				dst = append(dst, s[start:i]...)
			}
			switch b {
			case '"':
				dst = append(dst, '\\', '"')
			case '\\':
				dst = append(dst, '\\', '\\')
			case '\n':
				dst = append(dst, '\\', 'n')
			case '\r':
				dst = append(dst, '\\', 'r')
			case '\t':
				dst = append(dst, '\\', 't')
			default:
				dst = append(dst, '\\', 'u', '0', '0', hexDigits[b>>4], hexDigits[b&0x0f])
			}
			i++
			start = i
			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			if start < i {
				dst = append(dst, s[start:i]...)
			}
			dst = append(dst, `\ufffd`...)
			i += size
			start = i
			continue
		}
		if r == '\u2028' || r == '\u2029' {
			if start < i {
				dst = append(dst, s[start:i]...)
			}
			dst = append(dst, `\u202`...)
			dst = append(dst, hexDigits[r&0x0f])
			i += size
			start = i
			continue
		}
		i += size
	}
	if start < len(s) {
		dst = append(dst, s[start:]...)
	}
	return append(dst, '"')
}
