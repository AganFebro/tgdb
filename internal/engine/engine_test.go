package engine

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"tgdb/internal/crypto"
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
		Count:   true,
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

func TestAtomicTxNumericPKOrderingAndCrashRecovery(t *testing.T) {
	ctx := context.Background()
	tr := transport.NewMockTransport(3)
	db := newTestDB(t, tr)

	_, err := db.CreateTable(ctx, types.TableSchema{
		Name:   "accounts",
		Strict: true,
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColSerial, PrimaryKey: true},
			{Name: "name", Type: types.ColString, NotNull: true},
			{Name: "balance", Type: types.ColInt, NotNull: true},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.CreateTable(ctx, types.TableSchema{
		Name:   "ledger",
		Strict: true,
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColSerial, PrimaryKey: true},
			{Name: "account_id", Type: types.ColInt, NotNull: true, References: "accounts.id"},
			{Name: "delta", Type: types.ColInt, NotNull: true},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Insert 12 accounts to verify numeric PK ordering (1..12, NOT "1","10","11","12","2").
	var batch []map[string]any
	for i := 1; i <= 12; i++ {
		batch = append(batch, map[string]any{"name": "u", "balance": 100})
	}
	if _, err := db.Insert(ctx, "accounts", batch, types.WriteOpts{Durability: types.DurabilitySync}); err != nil {
		t.Fatal(err)
	}

	res, err := db.Query(ctx, types.QueryPlan{
		Table:   "accounts",
		OrderBy: []types.OrderSpec{{Column: "id", Desc: true}},
		Limit:   3,
	})
	if err != nil || len(res.Rows) != 3 {
		t.Fatalf("pk desc limit failed: err=%v len=%d", err, len(res.Rows))
	}
	if res.IndexUsed != "pk_order:id" {
		t.Fatalf("expected pk_order:id fast path, got %s", res.IndexUsed)
	}
	if res.Rows[0].ID != "12" || res.Rows[1].ID != "11" || res.Rows[2].ID != "10" {
		t.Fatalf("numeric PK order broken: got %s, %s, %s", res.Rows[0].ID, res.Rows[1].ID, res.Rows[2].ID)
	}

	// Atomic Tx: debit account 1 by -40, credit account 2 by +40, insert ledger entry!
	txRes, err := db.Tx(ctx, types.TxRequest{
		Ops: []types.TxOp{
			{
				Op:          types.TxOpUpdate,
				Table:       "accounts",
				Filters:     []types.FilterCondition{{Column: "id", Op: types.OpEq, Value: types.IntValue(1)}, {Column: "balance", Op: types.OpGte, Value: types.IntValue(40)}},
				Inc:         map[string]int64{"balance": -40},
				MinAffected: 1,
			},
			{
				Op:          types.TxOpUpdate,
				Table:       "accounts",
				Filters:     []types.FilterCondition{{Column: "id", Op: types.OpEq, Value: types.IntValue(2)}},
				Inc:         map[string]int64{"balance": 40},
				MinAffected: 1,
			},
			{
				Op:    types.TxOpInsert,
				Table: "ledger",
				Rows:  []map[string]any{{"account_id": 1, "delta": -40}},
			},
		},
	})
	if err != nil || txRes.TxID == "" || len(txRes.Results) != 3 {
		t.Fatalf("Tx failed: err=%v res=%+v", err, txRes)
	}

	// Failed Tx (balance < 999 fails MinAffected=1) MUST roll back everything atomically!
	_, err = db.Tx(ctx, types.TxRequest{
		Ops: []types.TxOp{
			{Op: types.TxOpUpdate, Table: "accounts", Filters: []types.FilterCondition{{Column: "id", Op: types.OpEq, Value: types.IntValue(2)}}, Inc: map[string]int64{"balance": 10}, MinAffected: 1},
			{Op: types.TxOpUpdate, Table: "accounts", Filters: []types.FilterCondition{{Column: "id", Op: types.OpEq, Value: types.IntValue(1)}, {Column: "balance", Op: types.OpGte, Value: types.IntValue(999)}}, Inc: map[string]int64{"balance": -999}, MinAffected: 1},
		},
	})
	if !errors.Is(err, types.ErrConflict) {
		t.Fatalf("expected ErrConflict on failed tx guard, got %v", err)
	}

	// Hard crash without Close() -> verify tx_v1 replays atomically on cold boot!
	db.cancel()
	db.wg.Wait()

	db2 := newTestDB(t, tr)
	defer db2.Close(ctx)

	a1, _ := db2.Query(ctx, types.QueryPlan{Table: "accounts", Filters: []types.FilterCondition{{Column: "id", Op: types.OpEq, Value: types.IntValue(1)}}})
	a2, _ := db2.Query(ctx, types.QueryPlan{Table: "accounts", Filters: []types.FilterCondition{{Column: "id", Op: types.OpEq, Value: types.IntValue(2)}}})
	led, _ := db2.Query(ctx, types.QueryPlan{Table: "ledger"})
	if a1.Rows[0].Cols["balance"].Int != 60 || a2.Rows[0].Cols["balance"].Int != 140 || len(led.Rows) != 1 {
		t.Fatalf("tx recovery mismatch: a1=%d a2=%d ledger=%d", a1.Rows[0].Cols["balance"].Int, a2.Rows[0].Cols["balance"].Int, len(led.Rows))
	}
}

func TestEncryptionAtRestKeyRotationAndDeleteReinsertReplay(t *testing.T) {
	ctx := context.Background()
	tr := transport.NewMockTransport(3)
	k1 := strings.Repeat("aa", 32)
	k2 := strings.Repeat("bb", 32)

	kr1, err := crypto.ParseKeyRing("k1:" + k1)
	if err != nil {
		t.Fatal(err)
	}
	db1 := New(tr, Config{KeyRing: kr1, CheckpointInterval: 10 * time.Second})
	if err := db1.Open(ctx); err != nil {
		t.Fatal(err)
	}

	_, err = db1.CreateTable(ctx, types.TableSchema{
		Name:   "secrets",
		Strict: true,
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColString, PrimaryKey: true},
			{Name: "secret", Type: types.ColString, NotNull: true},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Insert -> Update (v2) -> Delete -> Re-insert same PK (v1!) all AFTER checkpoint to test MsgID-ordered replay!
	if _, err := db1.Insert(ctx, "secrets", []map[string]any{{"id": "s1", "secret": "top-secret-1"}}, types.WriteOpts{Durability: types.DurabilitySync}); err != nil {
		t.Fatal(err)
	}
	if _, err := db1.Update(ctx, "secrets", []types.FilterCondition{{Column: "id", Op: types.OpEq, Value: types.StringValue("s1")}}, map[string]any{"secret": "top-secret-2"}, types.WriteOpts{Durability: types.DurabilitySync}); err != nil {
		t.Fatal(err)
	}
	if _, err := db1.Delete(ctx, "secrets", []types.FilterCondition{{Column: "id", Op: types.OpEq, Value: types.StringValue("s1")}}, types.WriteOpts{Durability: types.DurabilitySync}); err != nil {
		t.Fatal(err)
	}
	if _, err := db1.Insert(ctx, "secrets", []map[string]any{{"id": "s1", "secret": "reborn-secret"}}, types.WriteOpts{Durability: types.DurabilitySync}); err != nil {
		t.Fatal(err)
	}

	// Hard crash before final checkpoint, then boot with rotated KeyRing (k2 primary, k1 fallback)!
	db1.cancel()
	db1.wg.Wait()

	kr2, _ := crypto.ParseKeyRing("k2:" + k2 + ",k1:" + k1)
	db2 := New(tr, Config{KeyRing: kr2, CheckpointInterval: 10 * time.Second})
	if err := db2.Open(ctx); err != nil {
		t.Fatalf("db2.Open with rotated key ring failed: %v", err)
	}
	defer db2.Close(ctx)

	res, err := db2.Query(ctx, types.QueryPlan{Table: "secrets"})
	if err != nil || len(res.Rows) != 1 || res.Rows[0].Cols["secret"].Str != "reborn-secret" {
		t.Fatalf("delete+reinsert encrypted recovery failed: err=%v rows=%+v", err, res.Rows)
	}

	// Rekey all shards to k2!
	if err := db2.Rekey(ctx); err != nil {
		t.Fatalf("Rekey failed: %v", err)
	}
	if !db2.Stats().EncryptionEnabled || db2.Stats().PrimaryKeyID != "k2" {
		t.Fatalf("unexpected encryption stats: %+v", db2.Stats())
	}
}

func TestBoundedOutboxBackpressureAndSplitBrainFence(t *testing.T) {
	ctx := context.Background()
	tr := transport.NewMockTransport(2)
	db := New(tr, Config{
		CheckpointInterval: 10 * time.Second,
		AsyncFlushInterval: 10 * time.Second, // hold flush so we fill outbox deterministically
		MaxOutboxItems:     2,
	})
	if err := db.Open(ctx); err != nil {
		t.Fatal(err)
	}
	defer db.Close(ctx)

	_, _ = db.CreateTable(ctx, types.TableSchema{
		Name:   "events",
		Strict: true,
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColSerial, PrimaryKey: true},
			{Name: "msg", Type: types.ColString, NotNull: true},
		},
	})

	if _, err := db.Insert(ctx, "events", []map[string]any{{"msg": "a"}, {"msg": "b"}}, types.WriteOpts{Durability: types.DurabilityAsync}); err != nil {
		t.Fatalf("expected first 2 async inserts to fit, got %v", err)
	}
	if _, err := db.Insert(ctx, "events", []map[string]any{{"msg": "c"}}, types.WriteOpts{Durability: types.DurabilityAsync}); !errors.Is(err, types.ErrRateLimited) {
		t.Fatalf("expected ErrRateLimited backpressure on 3rd async insert, got %v", err)
	}

	// Simulate another instance pinning a higher Epoch -> CheckpointNow MUST self-fence with ErrFenced!
	higherManifest := []byte(`{"_tgdb":"tgdb_ckpt_v1","epoch":99,"seq":1,"safe_scan_from":1}`)
	if _, err := tr.PinManifest(ctx, db.snapshot.Load().SysTopicID, higherManifest); err != nil {
		t.Fatal(err)
	}
	if err := db.CheckpointNow(ctx); !errors.Is(err, types.ErrFenced) {
		t.Fatalf("expected ErrFenced on split-brain epoch, got %v", err)
	}
	if !db.Stats().Fenced {
		t.Fatal("expected Stats().Fenced == true")
	}
	if _, err := db.Insert(ctx, "events", []map[string]any{{"msg": "blocked"}}, types.WriteOpts{Durability: types.DurabilitySync}); !errors.Is(err, types.ErrFenced) {
		t.Fatalf("expected writes blocked after fence, got %v", err)
	}
}
