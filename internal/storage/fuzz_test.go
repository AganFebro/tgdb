package storage

import (
	"strings"
	"testing"
)

func FuzzValidateBucketAndObjectPath(f *testing.F) {
	f.Add("avatars", "user/1/pic.png")
	f.Add("../etc", "../../etc/passwd")
	f.Add(".hidden", "..%2Fsecret")
	f.Add("pub", "a\\b\\c")
	f.Add("pub", "foo\x00bar.txt")
	f.Add("pub", "foo\r\nbar.txt")
	f.Add("pub", "///")
	f.Add("pub", "/./")
	f.Add("pub", "a/b/../c")
	f.Add("pub", strings.Repeat("a/", 600))
	f.Add(strings.Repeat("b", 100), "normal.txt")
	f.Add("", "")

	f.Fuzz(func(t *testing.T, bucket, objPath string) {
		if err := validateBucketName(bucket); err == nil {
			if bucket == "" || len(bucket) > 64 {
				t.Fatalf("validateBucketName accepted invalid length bucket %q", bucket)
			}
			if bucket[0] == '.' || bucket[0] == '-' || bucket[0] == '_' {
				t.Fatalf("validateBucketName accepted unsafe prefix bucket %q", bucket)
			}
			if strings.ContainsAny(bucket, "/\\\x00\r\n ") {
				t.Fatalf("validateBucketName accepted unsafe chars in bucket %q", bucket)
			}
		}

		cleaned, err := cleanObjectPath(objPath)
		if err == nil {
			if cleaned == "" || cleaned == "." || cleaned == ".." {
				t.Fatalf("cleanObjectPath returned degenerate path %q for input %q", cleaned, objPath)
			}
			if strings.HasPrefix(cleaned, "/") {
				t.Fatalf("cleanObjectPath returned leading slash %q for input %q", cleaned, objPath)
			}
			if len(cleaned) > maxObjectPathBytes {
				t.Fatalf("cleanObjectPath exceeded max length (%d > %d)", len(cleaned), maxObjectPathBytes)
			}
			for _, r := range cleaned {
				if r == '\\' || r < 0x20 || r == 0x7f {
					t.Fatalf("cleanObjectPath accepted unsafe rune %U in %q (input=%q)", r, cleaned, objPath)
				}
			}
			for _, seg := range strings.Split(cleaned, "/") {
				if seg == ".." || seg == "." || seg == "" {
					t.Fatalf("cleanObjectPath left unsafe segment %q in %q (input=%q)", seg, cleaned, objPath)
				}
			}
		}
	})
}
