package types

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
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
	if err := json.Compact(&buf, raw); err == nil {
		return Value{Kind: ValJSON, Str: buf.String()}
	}
	return Value{Kind: ValJSON, Str: string(raw)}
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
	var af, bf float64
	if a.Kind == ValInt {
		af = float64(a.Int)
	} else {
		af = a.Flt
	}
	if b.Kind == ValInt {
		bf = float64(b.Int)
	} else {
		bf = b.Flt
	}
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
	// Tie-break exact float equality if one is int and precision differs beyond 2^53.
	if a.Kind == ValInt && b.Kind == ValFloat {
		if b.Flt == float64(a.Int) {
			return 0
		}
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
