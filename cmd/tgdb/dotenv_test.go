package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadDotEnv(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, ".env")
	data := "# comment\nTGDB_TEST_A=hello\nexport TGDB_TEST_B=\"world\"\nTGDB_TEST_EXIST=fromfile\n"
	if err := os.WriteFile(p, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TGDB_TEST_EXIST", "fromshell")
	os.Unsetenv("TGDB_TEST_A")
	os.Unsetenv("TGDB_TEST_B")
	t.Cleanup(func() {
		os.Unsetenv("TGDB_TEST_A")
		os.Unsetenv("TGDB_TEST_B")
	})

	if err := loadDotEnv(p); err != nil {
		t.Fatalf("loadDotEnv failed: %v", err)
	}
	if got := os.Getenv("TGDB_TEST_A"); got != "hello" {
		t.Fatalf("TGDB_TEST_A = %q, want hello", got)
	}
	if got := os.Getenv("TGDB_TEST_B"); got != "world" {
		t.Fatalf("TGDB_TEST_B = %q, want world", got)
	}
	if got := os.Getenv("TGDB_TEST_EXIST"); got != "fromshell" {
		t.Fatalf("existing env overwritten: got %q, want fromshell", got)
	}
}
