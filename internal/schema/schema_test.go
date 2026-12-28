package schema

import (
	"encoding/json"
	"testing"
	"time"

	"tgdb/internal/types"
)

func TestSchemaValidationAndInsertUpdate(t *testing.T) {
	s := &types.TableSchema{
		Name:   "users",
		Strict: true,
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColUUID, PrimaryKey: true, Default: "uuidv7"},
			{Name: "email", Type: types.ColString, NotNull: true, Unique: true},
			{Name: "age", Type: types.ColInt, Default: 18},
			{Name: "created_at", Type: types.ColTimestamp, Default: "now"},
		},
	}
	if err := ValidateTableSchema(s); err != nil {
		t.Fatalf("expected valid schema, got %v", err)
	}

	now := time.Date(2026, 12, 27, 1, 0, 0, 0, time.UTC)
	pk, cols, err := PrepareInsertRow(s, map[string]any{
		"email": "febrian@dev.io",
		"age":   json.Number("9007199254740993"), // > 2^53 int64 precision test!
	}, now, nil)
	if err != nil {
		t.Fatalf("PrepareInsertRow failed: %v", err)
	}
	if pk == "" {
		t.Fatal("expected generated uuidv7 pk")
	}
	if cols["age"].Kind != types.ValInt || cols["age"].Int != 9007199254740993 {
		t.Fatalf("int64 precision lost: got %+v", cols["age"])
	}

	// Unknown column rejected in strict mode.
	if _, _, err := PrepareInsertRow(s, map[string]any{
		"email":   "a@b.c",
		"unknown": 123,
	}, now, nil); err == nil {
		t.Fatal("expected error for unknown column in strict table")
	}

	// Update cannot change primary key.
	if _, err := PrepareUpdateRow(s, cols, map[string]any{
		"id": "00000000-0000-0000-0000-000000000000",
	}); err == nil {
		t.Fatal("expected error when mutating primary key")
	}

	// Lazy projection after ALTER TABLE ADD COLUMN with default.
	v2, err := ApplySchemaPatch(s, types.SchemaPatch{
		AddColumns: []types.ColumnDef{
			{Name: "role", Type: types.ColString, Default: "member"},
		},
	})
	if err != nil {
		t.Fatalf("ApplySchemaPatch failed: %v", err)
	}
	projected := ProjectRowLazily(v2, cols, now)
	if projected["role"].Str != "member" {
		t.Fatalf("expected lazy default 'member', got %+v", projected["role"])
	}
}
