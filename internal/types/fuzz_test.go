package types

import (
	"encoding/json"
	"math"
	"testing"
	"time"
	"unicode/utf8"
)

func FuzzAppendRowJSON(f *testing.F) {
	f.Add("normal", "hello world", int64(42), 3.14, true, []byte(`{"a":1}`))
	f.Add("ctrl\x00\x01\x08\x0b\x0c\x1f", "\n\r\t\"\\", int64(math.MinInt64), math.NaN(), false, []byte(`[]`))
	f.Add("xss", "</script><img src=x onerror=alert(1)>&<>", int64(math.MaxInt64), math.Inf(1), true, []byte(`null`))
	f.Add("emoji", "🚀🔥👨‍👩‍👧‍👦\u2028\u2029", int64(0), math.Inf(-1), false, []byte(`"str"`))
	f.Add("badutf8\xff\xfe", string([]byte{0xff, 0xfe, 0x80, 0xc3, 0x28, 0xed, 0xa0, 0x80}), int64(-1), math.Copysign(0, -1), true, []byte(`{"ok":true}`))
	f.Add("rawjson", "ok", int64(1), 1.5, false, []byte(`{invalid json`))
	f.Add("", "", int64(1<<53), math.MaxFloat64, false, []byte(""))

	f.Fuzz(func(t *testing.T, k1, v1 string, iv int64, fv float64, bv bool, rawJSON []byte) {
		cols := map[string]Value{
			"null_col":  NullValue(),
			"bool_col":  BoolValue(bv),
			"int_col":   IntValue(iv),
			"min_int":   IntValue(math.MinInt64),
			"max_int":   IntValue(math.MaxInt64),
			"flt_col":   FloatValue(fv),
			"nan_col":   FloatValue(math.NaN()),
			"pinf_col":  FloatValue(math.Inf(1)),
			"ninf_col":  FloatValue(math.Inf(-1)),
			"str_col":   StringValue(v1),
			"uuid_col":  UUIDValue(v1),
			"time_col":  TimeUnixNanoValue(iv),
			"now_col":   TimeValue(time.Unix(0, iv)),
			"json_col":  JSONValue(rawJSON),
			k1:          StringValue(v1),
		}

		out := AppendRowJSON(nil, cols, nil)
		if !json.Valid(out) {
			t.Fatalf("AppendRowJSON produced invalid JSON for key=%q val=%q rawJSON=%q: %q", k1, v1, rawJSON, string(out))
		}
		if !utf8.Valid(out) {
			t.Fatalf("AppendRowJSON produced invalid UTF-8 JSON (RFC 8259 violation) for key=%q val=%q: %q", k1, v1, string(out))
		}
		var parsed map[string]any
		if err := json.Unmarshal(out, &parsed); err != nil {
			t.Fatalf("json.Unmarshal failed on AppendRowJSON output: %v (output=%q)", err, string(out))
		}

		// Also test with explicit column projection and wildcard.
		proj := AppendRowJSON(nil, cols, []string{k1, "int_col", "flt_col", "json_col"})
		if !json.Valid(proj) || !utf8.Valid(proj) {
			t.Fatalf("AppendRowJSON (projected) produced invalid JSON/UTF-8: %q", string(proj))
		}
		wild := AppendRowJSON(nil, cols, []string{"*", "int_col"})
		if !json.Valid(wild) || !utf8.Valid(wild) {
			t.Fatalf("AppendRowJSON (wildcard) produced invalid JSON/UTF-8: %q", string(wild))
		}
	})
}

func FuzzDecodeJSONMapAndCompareValue(f *testing.F) {
	f.Add([]byte(`{"id":9007199254740993,"price":9007199254740992.0,"name":"alice"}`), int64(1<<53), float64(1<<53), "alice", int64((1<<53)+1), math.NaN(), "bob")
	f.Add([]byte(`{}`), int64(math.MinInt64), math.Inf(-1), "", int64(math.MaxInt64), math.Inf(1), "\x00")
	f.Add([]byte(`null`), int64(0), 0.0, "a", int64(-1), -0.0, "b")
	f.Add([]byte(`{"nested":{"arr":[1,2,true,null,"x"]}}`), int64(-9007199254740993), float64(-9007199254740992), "z", int64(42), 42.0, "A")
	f.Add([]byte(`{bad`), int64(1), 1.5, "\xff", int64(2), 1.5, "\xfe")

	f.Fuzz(func(t *testing.T, data []byte, i1 int64, f1 float64, s1 string, i2 int64, f2 float64, s2 string) {
		// DecodeJSONMap + FromAny must never panic.
		m, err := DecodeJSONMap(data)
		vals := []Value{
			NullValue(),
			BoolValue(false),
			BoolValue(true),
			IntValue(i1),
			IntValue(i2),
			FloatValue(f1),
			FloatValue(f2),
			StringValue(s1),
			StringValue(s2),
			UUIDValue(s1),
			TimeUnixNanoValue(i1),
			JSONValue(data),
		}
		if err == nil {
			for _, raw := range m {
				if v, ferr := FromAny(raw); ferr == nil {
					vals = append(vals, v)
				}
			}
		}

		// Cap slice size to keep O(n^3) check fast.
		if len(vals) > 16 {
			vals = vals[:16]
		}

		// Verify strict weak total order properties:
		// 1. Reflexivity: cmp(a, a) == 0
		// 2. Antisymmetry: cmp(a, b) == -cmp(b, a)
		// 3. Transitivity: a <= b && b <= c => a <= c (and strict variants)
		for i, a := range vals {
			if c := CompareValue(a, a); c != 0 {
				t.Fatalf("CompareValue not reflexive for %#v: got %d", a, c)
			}
			for j, b := range vals {
				ab := CompareValue(a, b)
				ba := CompareValue(b, a)
				if ab != -ba {
					t.Fatalf("CompareValue not antisymmetric: cmp(%#v, %#v)=%d, cmp(b, a)=%d", a, b, ab, ba)
				}
				if i == j {
					continue
				}
				for _, c := range vals {
					bc := CompareValue(b, c)
					ac := CompareValue(a, c)
					if ab <= 0 && bc <= 0 && ac > 0 {
						t.Fatalf("CompareValue not transitive (<=): a=%#v b=%#v c=%#v (ab=%d bc=%d ac=%d)", a, b, c, ab, bc, ac)
					}
					if ab < 0 && bc <= 0 && ac >= 0 {
						t.Fatalf("CompareValue not transitive (<,<=): a=%#v b=%#v c=%#v (ab=%d bc=%d ac=%d)", a, b, c, ab, bc, ac)
					}
					if ab <= 0 && bc < 0 && ac >= 0 {
						t.Fatalf("CompareValue not transitive (<=,<): a=%#v b=%#v c=%#v (ab=%d bc=%d ac=%d)", a, b, c, ab, bc, ac)
					}
					if ab == 0 && bc == 0 && ac != 0 {
						t.Fatalf("CompareValue equivalence not transitive: a=%#v b=%#v c=%#v (ab=%d bc=%d ac=%d)", a, b, c, ab, bc, ac)
					}
				}
			}
		}
	})
}
