package schema

import (
	"encoding/json"
	"math"
	"testing"
	"time"

	"tgdb/internal/types"
)

func FuzzCoerceValue(f *testing.F) {
	f.Add("hello", int64(42), 3.14, true, []byte(`{"a":1}`))
	f.Add("true", int64(math.MinInt64), math.NaN(), false, []byte(`null`))
	f.Add("9223372036854775808", int64(math.MaxInt64), math.Inf(1), true, []byte(`[1,2,3]`))
	f.Add("NaN", int64(0), math.Inf(-1), false, []byte(`{invalid`))
	f.Add("1e308", int64(1700000000), 1e100, true, []byte{0xff, 0xfe, 0x00})
	f.Add("2025-01-02T03:04:05Z", int64(1700000000000), -1e100, false, []byte(`"str"`))
	f.Add("550e8400-e29b-41d4-a716-446655440000", int64(-1), 0.0, true, []byte(`""`))
	f.Add("2025-01-02", int64(1700000000000000000), -0.0, false, []byte(`123`))

	allTypes := []types.ColumnType{
		types.ColString,
		types.ColInt,
		types.ColFloat,
		types.ColBool,
		types.ColUUID,
		types.ColSerial,
		types.ColTimestamp,
		types.ColJSON,
		types.ColumnType("unknown_type"),
	}

	f.Fuzz(func(t *testing.T, s string, iv int64, fv float64, bv bool, raw []byte) {
		inputs := []any{
			nil,
			s,
			iv,
			int(iv),
			int32(iv),
			uint64(iv),
			fv,
			float32(fv),
			bv,
			json.Number(s),
			json.RawMessage(raw),
			raw,
			time.Unix(0, iv),
			map[string]any{"k": s, "n": json.Number(s)},
			types.StringValue(s),
			types.IntValue(iv),
			types.FloatValue(fv),
			types.BoolValue(bv),
			types.NullValue(),
		}
		if decoded, err := types.DecodeJSONMap(raw); err == nil {
			for _, v := range decoded {
				inputs = append(inputs, v)
			}
		}

		for _, ct := range allTypes {
			for _, in := range inputs {
				v, err := CoerceValue(ct, in)
				if err != nil {
					continue
				}
				if v.IsNull() {
					continue
				}
				switch ct {
				case types.ColFloat:
					if v.Kind != types.ValFloat {
						t.Fatalf("ColFloat returned non-float kind %v for input %T(%#v)", v.Kind, in, in)
					}
					if math.IsNaN(v.Flt) || math.IsInf(v.Flt, 0) {
						t.Fatalf("ColFloat accepted non-finite float %v for input %T(%#v)", v.Flt, in, in)
					}
				case types.ColInt, types.ColSerial:
					if v.Kind != types.ValInt {
						t.Fatalf("%s returned non-int kind %v for input %T(%#v)", ct, v.Kind, in, in)
					}
				case types.ColBool:
					if v.Kind != types.ValBool {
						t.Fatalf("ColBool returned non-bool kind %v for input %T(%#v)", v.Kind, in, in)
					}
				case types.ColJSON:
					if v.Kind != types.ValJSON {
						t.Fatalf("ColJSON returned non-json kind %v for input %T(%#v)", v.Kind, in, in)
					}
					if !json.Valid([]byte(v.Str)) {
						t.Fatalf("ColJSON returned invalid json %q for input %T(%#v)", v.Str, in, in)
					}
				}
			}
		}
	})
}
