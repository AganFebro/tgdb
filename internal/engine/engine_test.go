package engine

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"tgdb/internal/transport"
	"tgdb/internal/types"
)

func newTestDB(t *testing.T, tr transport.Transport) *DB {
	t.Helper()
	db := New(tr, Config{
		CheckpointInterval:  10 * time.Second,
		AsyncFlushInterval:  20 * time.Millisecond,
		DeleteBatchInterval: 20 * time.Millisecond,
	})
	if err := db.Open(context.Background()); err != nil {
		t.Fatalf("db.Open failed: %v", err)
	}
	return db
}

func TestEngineCRUDIndexesFKAndAlter(t *testing.T) {
	ctx := context.Background()
	tr := transport.NewMockTransport(3)
	db := newTestDB(t, tr)
	defer db.Close(ctx)

	// Create orgs + users (with FK to orgs.id, UNIQUE email, indexed age, serial PK on orgs).
	_, err := db.CreateTable(ctx, types.TableSchema{
		Name:   "orgs",
		Strict: true,
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColSerial, PrimaryKey: true},
			{Name: "name", Type: types.ColString, NotNull: true, Unique: true},
		},
	})
	if err != nil {
		t.Fatalf("create orgs failed: %v", err)
	}

	_, err = db.CreateTable(ctx, types.TableSchema{
		Name:   "users",
		Strict: true,
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColUUID, PrimaryKey: true, Default: "uuidv7"},
			{Name: "email", Type: types.ColString, Unique: true}, // nullable UNIQUE (SQL NULL semantics)
			{Name: "age", Type: types.ColInt, Index: true, Default: 18},
			{Name: "role", Type: types.ColString, Default: "user"},
			{Name: "org_id", Type: types.ColInt, References: "orgs.id"},
		},
	})
	if err != nil {
		t.Fatalf("create users failed: %v", err)
	}

	orgs, err := db.Insert(ctx, "orgs", []map[string]any{{"name": "Acme"}}, types.WriteOpts{Durability: types.DurabilitySync})
	if err != nil || len(orgs) != 1 || orgs[0].ID != "1" {
		t.Fatalf("insert org failed: %v %+v", err, orgs)
	}

	// Insert multiple rows, including two with NULL email (allowed under SQL UNIQUE).
	inserted, err := db.Insert(ctx, "users", []map[string]any{
		{"email": "alice@acme.io", "age": 30, "role": "admin", "org_id": 1},
		{"email": "bob@acme.io", "age": 22, "role": "user", "org_id": 1},
		{"email": nil, "age": 25, "org_id": 1},
		{"email": nil, "age": 40, "org_id": 1},
	}, types.WriteOpts{Durability: types.DurabilitySync})
	if err != nil || len(inserted) != 4 {
		t.Fatalf("insert users failed: %v", err)
	}

	// Duplicate non-null UNIQUE email rejected.
	if _, err := db.Insert(ctx, "users", []map[string]any{{"email": "alice@acme.io"}}, types.WriteOpts{}); !errors.Is(err, types.ErrConflict) {
		t.Fatalf("expected ErrConflict on duplicate email, got %v", err)
	}

	// Invalid FK rejected.
	if _, err := db.Insert(ctx, "users", []map[string]any{{"email": "orphan@x.io", "org_id": 999}}, types.WriteOpts{}); !errors.Is(err, types.ErrForeignKey) {
		t.Fatalf("expected ErrForeignKey, got %v", err)
	}

	// FK RESTRICT prevents deleting referenced org.
	if _, err := db.Delete(ctx, "orgs", []types.FilterCondition{{Column: "id", Op: types.OpEq, Value: types.IntValue(1)}}, types.WriteOpts{}); !errors.Is(err, types.ErrForeignKey) {
		t.Fatalf("expected ErrForeignKey RESTRICT on delete org, got %v", err)
	}

	// Secondary index range query + ORDER BY DESC + LIMIT.
	res, err := db.Query(ctx, types.QueryPlan{
		Table:   "users",
		Filters: []types.FilterCondition{{Column: "age", Op: types.OpGte, Value: types.IntValue(25)}},
		OrderBy: []types.OrderSpec{{Column: "age", Desc: true}},
		Limit:   2,
	})
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	if res.IndexUsed != "idx_range:age" || len(res.Rows) != 2 || res.TotalCount != 3 {
		t.Fatalf("unexpected query result: index=%s len=%d total=%d", res.IndexUsed, len(res.Rows), res.TotalCount)
	}
	if res.Rows[0].Cols["age"].Int != 40 || res.Rows[1].Cols["age"].Int != 30 {
		t.Fatalf("unexpected order: %d, %d", res.Rows[0].Cols["age"].Int, res.Rows[1].Cols["age"].Int)
	}

	// Optimistic concurrency lock mismatch rejected on Update.
	wrongVer := uint64(99)
	if _, err := db.Update(ctx, "users",
		[]types.FilterCondition{{Column: "email", Op: types.OpEq, Value: types.StringValue("alice@acme.io")}},
		map[string]any{"age": 31},
		types.WriteOpts{ExpectedVersion: &wrongVer},
	); !errors.Is(err, types.ErrConflict) {
		t.Fatalf("expected ErrConflict on version mismatch, got %v", err)
	}

	// Valid update increments _v.
	okVer := uint64(1)
	updated, err := db.Update(ctx, "users",
		[]types.FilterCondition{{Column: "email", Op: types.OpEq, Value: types.StringValue("alice@acme.io")}},
		map[string]any{"age": 31},
		types.WriteOpts{ExpectedVersion: &okVer},
	)
	if err != nil || len(updated) != 1 || updated[0].Ver != 2 {
		t.Fatalf("update failed: %v %+v", err, updated)
	}

	// ALTER TABLE adds column with default -> lazily visible on read.
	if _, err := db.AlterTable(ctx, "users", types.SchemaPatch{
		AddColumns: []types.ColumnDef{{Name: "plan", Type: types.ColString, Default: "free"}},
	}); err != nil {
		t.Fatalf("AlterTable failed: %v", err)
	}
	res2, err := db.Query(ctx, types.QueryPlan{
		Table:   "users",
		Filters: []types.FilterCondition{{Column: "email", Op: types.OpILike, Value: types.StringValue("ALICE%")}},
	})
	if err != nil || len(res2.Rows) != 1 || res2.Rows[0].Cols["plan"].Str != "free" {
		t.Fatalf("expected lazy default 'free', got err=%v rows=%+v", err, res2.Rows)
	}
}

func TestCrashRecoveryGapReplayAndSerialHighWater(t *testing.T) {
	ctx := context.Background()
	tr := transport.NewMockTransport(3)
	db1 := newTestDB(t, tr)

	_, err := db1.CreateTable(ctx, types.TableSchema{
		Name:   "tasks",
		Strict: true,
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColSerial, PrimaryKey: true},
			{Name: "title", Type: types.ColString, NotNull: true},
			{Name: "done", Type: types.ColBool, Default: false},
		},
	})
	if err != nil {
		t.Fatalf("create table: %v", err)
	}

	// Insert row 1 & 2 and checkpoint cleanly.
	_, err = db1.Insert(ctx, "tasks", []map[string]any{
		{"title": "task 1"},
		{"title": "task 2"},
	}, types.WriteOpts{Durability: types.DurabilitySync})
	if err != nil {
		t.Fatalf("insert 1-2: %v", err)
	}
	if err := db1.CheckpointNow(ctx); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}

	// Now perform writes AFTER checkpoint WITHOUT calling Close() (hard crash simulation!):
	// - Insert row 3 (recovered via ScanGap)
	// - In-place update row 1 (recovered via #_sys WAL -> FetchPayload)
	// - Delete row 2 (recovered via #_sys WAL tombstone — must NOT resurrect!)
	_, err = db1.Insert(ctx, "tasks", []map[string]any{{"title": "task 3 (post-ckpt)"}}, types.WriteOpts{Durability: types.DurabilitySync})
	if err != nil {
		t.Fatalf("insert 3: %v", err)
	}
	_, err = db1.Update(ctx, "tasks",
		[]types.FilterCondition{{Column: "id", Op: types.OpEq, Value: types.IntValue(1)}},
		map[string]any{"title": "task 1 updated", "done": true},
		types.WriteOpts{Durability: types.DurabilitySync},
	)
	if err != nil {
		t.Fatalf("update 1: %v", err)
	}
	_, err = db1.Delete(ctx, "tasks",
		[]types.FilterCondition{{Column: "id", Op: types.OpEq, Value: types.IntValue(2)}},
		types.WriteOpts{Durability: types.DurabilitySync},
	)
	if err != nil {
		t.Fatalf("delete 2: %v", err)
	}

	// Hard crash: cancel db1 background workers without flushing a final checkpoint!
	db1.cancel()
	db1.wg.Wait()

	// Cold-boot db2 against the SAME Telegram transport.
	db2 := newTestDB(t, tr)
	defer db2.Close(ctx)

	res, err := db2.Query(ctx, types.QueryPlan{
		Table:   "tasks",
		OrderBy: []types.OrderSpec{{Column: "id"}},
	})
	if err != nil {
		t.Fatalf("db2 query failed: %v", err)
	}
	if len(res.Rows) != 2 {
		t.Fatalf("expected 2 recovered rows (1 and 3, no zombie 2), got %d: %+v", len(res.Rows), res.Rows)
	}
	if res.Rows[0].ID != "1" || res.Rows[0].Cols["title"].Str != "task 1 updated" || !res.Rows[0].Cols["done"].Bool {
		t.Fatalf("row 1 update lost on recovery: %+v", res.Rows[0].Cols)
	}
	if res.Rows[1].ID != "3" || res.Rows[1].Cols["title"].Str != "task 3 (post-ckpt)" {
		t.Fatalf("row 3 insert lost on recovery: %+v", res.Rows[1].Cols)
	}

	// Next serial insert must be ID 4 (never reusing deleted ID 2 or colliding with 3!).
	r4, err := db2.Insert(ctx, "tasks", []map[string]any{{"title": "task 4"}}, types.WriteOpts{Durability: types.DurabilitySync})
	if err != nil || len(r4) != 1 || r4[0].ID != "4" {
		t.Fatalf("expected serial ID 4 after recovery, got err=%v rows=%+v", err, r4)
	}
}

func TestDeadOwnerBotCoWRehomeAndLargeDocOverflow(t *testing.T) {
	ctx := context.Background()
	tr := transport.NewMockTransport(3)
	db := newTestDB(t, tr)
	defer db.Close(ctx)

	_, err := db.CreateTable(ctx, types.TableSchema{
		Name:   "notes",
		Strict: true,
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColString, PrimaryKey: true},
			{Name: "body", Type: types.ColString, NotNull: true},
		},
	})
	if err != nil {
		t.Fatalf("create notes: %v", err)
	}

	ins, err := db.Insert(ctx, "notes", []map[string]any{{"id": "n1", "body": "short"}}, types.WriteOpts{Durability: types.DurabilitySync})
	if err != nil {
		t.Fatalf("insert: %v", err)
	}
	origBot := ins[0].Ref.BotID
	origMsg := ins[0].Ref.MsgID

	// Kill the bot that owns n1!
	tr.KillBot(origBot)

	// Update n1 with a >5000 char payload -> must transparently CoW re-home to a healthy bot AND overflow to .json doc!
	huge := strings.Repeat("hello-tgdb-", 500) // 5500 chars > 4096 UTF-16 limit
	upd, err := db.Update(ctx, "notes",
		[]types.FilterCondition{{Column: "id", Op: types.OpEq, Value: types.StringValue("n1")}},
		map[string]any{"body": huge},
		types.WriteOpts{Durability: types.DurabilitySync},
	)
	if err != nil {
		t.Fatalf("CoW update after owner bot death failed: %v", err)
	}
	if upd[0].Ref.BotID == origBot || upd[0].Ref.MsgID == origMsg || !upd[0].Ref.IsDoc {
		t.Fatalf("expected CoW re-home to healthy bot as doc, got ref=%+v (orig bot=%d msg=%d)", upd[0].Ref, origBot, origMsg)
	}
}

func TestSyncInsertRollbackAndPinClobberGuard(t *testing.T) {
	ctx := context.Background()
	tr := transport.NewMockTransport(2)
	db := newTestDB(t, tr)

	_, err := db.CreateTable(ctx, types.TableSchema{
		Name:   "items",
		Strict: true,
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColString, PrimaryKey: true},
			{Name: "code", Type: types.ColString, Unique: true},
		},
	})
	if err != nil {
		t.Fatalf("create items: %v", err)
	}

	// Inject Telegram write failure -> sync insert must roll back reservation cleanly.
	tr.FailNextWrites(1, types.ErrRateLimited)
	if _, err := db.Insert(ctx, "items", []map[string]any{{"id": "i1", "code": "ABC"}}, types.WriteOpts{Durability: types.DurabilitySync}); !errors.Is(err, types.ErrRateLimited) {
		t.Fatalf("expected ErrRateLimited, got %v", err)
	}
	// Retry must succeed with NO ghost UNIQUE conflict!
	if _, err := db.Insert(ctx, "items", []map[string]any{{"id": "i1", "code": "ABC"}}, types.WriteOpts{Durability: types.DurabilitySync}); err != nil {
		t.Fatalf("retry after rollback failed: %v", err)
	}

	if err := db.Close(ctx); err != nil {
		t.Fatalf("close: %v", err)
	}

	// Simulate a human pinning a random message -> cold start MUST fail closed!
	tr.ClobberPin(999, "hey guys meeting at 5pm")
	dbClobbered := New(tr, Config{})
	if err := dbClobbered.Open(ctx); !errors.Is(err, types.ErrCheckpointPinClobbered) {
		t.Fatalf("expected ErrCheckpointPinClobbered, got %v", err)
	}
}
