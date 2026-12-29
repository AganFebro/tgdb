package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"tgdb/internal/crypto"
	"tgdb/internal/transport"
	"tgdb/internal/types"
)

// jitterTransport wraps MockTransport with small random delays on write/checkpoint
// I/O paths so concurrent sync writes, Tx commits, and CheckpointNow genuinely race.
type jitterTransport struct {
	*transport.MockTransport
	maxDelay time.Duration
	seed     atomic.Int64
}

func newJitterTransport(numBots int, maxDelay time.Duration) *jitterTransport {
	jt := &jitterTransport{
		MockTransport: transport.NewMockTransport(numBots),
		maxDelay:      maxDelay,
	}
	jt.seed.Store(42)
	return jt
}

func (j *jitterTransport) maybeSleep(ctx context.Context) error {
	if j.maxDelay <= 0 {
		return nil
	}
	n := j.seed.Add(1)
	d := time.Duration((n*7919)%int64(j.maxDelay)) + time.Microsecond*50
	t := time.NewTimer(d)
	select {
	case <-ctx.Done():
		t.Stop()
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func (j *jitterTransport) PutRow(ctx context.Context, topicID int64, payload []byte, caption string) (types.RowRef, error) {
	if err := j.maybeSleep(ctx); err != nil {
		return types.RowRef{}, err
	}
	return j.MockTransport.PutRow(ctx, topicID, payload, caption)
}

func (j *jitterTransport) UpdateRow(ctx context.Context, ref types.RowRef, payload []byte, caption string) (types.RowRef, bool, error) {
	if err := j.maybeSleep(ctx); err != nil {
		return types.RowRef{}, false, err
	}
	return j.MockTransport.UpdateRow(ctx, ref, payload, caption)
}

func (j *jitterTransport) UploadBlob(ctx context.Context, topicID int64, name string, r io.Reader, caption string) (types.RowRef, error) {
	if err := j.maybeSleep(ctx); err != nil {
		return types.RowRef{}, err
	}
	return j.MockTransport.UploadBlob(ctx, topicID, name, r, caption)
}

func (j *jitterTransport) PinManifest(ctx context.Context, sysTopicID int64, manifest []byte) (types.RowRef, error) {
	if err := j.maybeSleep(ctx); err != nil {
		return types.RowRef{}, err
	}
	return j.MockTransport.PinManifest(ctx, sysTopicID, manifest)
}

func TestChaosMidCheckpointHardCrashLoop(t *testing.T) {
	const (
		iterations     = 15
		numAccounts    = 10
		initialBalance = int64(1000)
		totalBalance   = int64(numAccounts) * initialBalance
	)

	ctx := context.Background()
	tr := newJitterTransport(4, 600*time.Microsecond)

	// Bootstrap initial schema and accounts.
	db := New(tr, Config{
		CheckpointInterval:  10 * time.Second,
		CheckpointCooldown:  10 * time.Millisecond,
		AsyncFlushInterval:  10 * time.Millisecond,
		DeleteBatchInterval: 10 * time.Millisecond,
	})
	if err := db.Open(ctx); err != nil {
		t.Fatalf("initial Open failed: %v", err)
	}

	if _, err := db.CreateTable(ctx, types.TableSchema{
		Name:   "kv",
		Strict: true,
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColString, PrimaryKey: true},
			{Name: "val", Type: types.ColString, NotNull: true},
			{Name: "seq", Type: types.ColInt, NotNull: true},
		},
	}); err != nil {
		t.Fatalf("create kv: %v", err)
	}
	if _, err := db.CreateTable(ctx, types.TableSchema{
		Name:   "accounts",
		Strict: true,
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColSerial, PrimaryKey: true},
			{Name: "name", Type: types.ColString, NotNull: true},
			{Name: "balance", Type: types.ColInt, NotNull: true},
		},
	}); err != nil {
		t.Fatalf("create accounts: %v", err)
	}
	if _, err := db.CreateTable(ctx, types.TableSchema{
		Name:   "ledger",
		Strict: true,
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColSerial, PrimaryKey: true},
			{Name: "from_id", Type: types.ColInt, NotNull: true, References: "accounts.id"},
			{Name: "to_id", Type: types.ColInt, NotNull: true, References: "accounts.id"},
			{Name: "amount", Type: types.ColInt, NotNull: true},
		},
	}); err != nil {
		t.Fatalf("create ledger: %v", err)
	}

	acctBatch := make([]map[string]any, numAccounts)
	for i := 0; i < numAccounts; i++ {
		acctBatch[i] = map[string]any{
			"name":    fmt.Sprintf("acct-%d", i+1),
			"balance": initialBalance,
		}
	}
	if _, err := db.Insert(ctx, "accounts", acctBatch, types.WriteOpts{Durability: types.DurabilitySync}); err != nil {
		t.Fatalf("seed accounts: %v", err)
	}

	type kvExpected struct {
		val string
		seq int64
	}
	var (
		modelMu       sync.Mutex
		expectedKV    = make(map[string]kvExpected)
		deletedKV     = make(map[string]bool)
		expectedTxCnt int64
		totalIns      atomic.Int64
		totalUpd      atomic.Int64
		totalDel      atomic.Int64
		totalTx       atomic.Int64
		totalCkpt     atomic.Int64
	)

	// Each CRUD worker owns a disjoint keyspace ("w<worker>_k<n>") so the reference
	// model knows the exact acknowledged state of every key with zero race ambiguity.
	const numCRUDWorkers = 4
	workerNextSeq := make([]int64, numCRUDWorkers)
	workerLiveKeys := make([][]string, numCRUDWorkers)
	workerDeadKeys := make([][]string, numCRUDWorkers)

	for iter := 0; iter < iterations; iter++ {
		var stopWork atomic.Bool
		ckptCtx, ckptCancel := context.WithCancel(ctx)
		var workWG sync.WaitGroup
		var ckptWG sync.WaitGroup

		// Background Checkpointer racing continuously with writes.
		ckptWG.Add(1)
		go func(it int) {
			defer ckptWG.Done()
			for !stopWork.Load() {
				if err := db.CheckpointNow(ckptCtx); err == nil {
					totalCkpt.Add(1)
				}
				time.Sleep(2 * time.Millisecond)
			}
		}(iter)

		// 4 CRUD workers firing sync Inserts, sync Updates (both in-place & CoW),
		// sync Deletes, and Delete->Re-insert of previously deleted keys.
		for w := 0; w < numCRUDWorkers; w++ {
			workWG.Add(1)
			go func(workerID, it int) {
				defer workWG.Done()
				rng := rand.New(rand.NewSource(int64(it*1000 + workerID + 7)))
				for !stopWork.Load() {
					action := rng.Intn(10)
					live := workerLiveKeys[workerID]
					dead := workerDeadKeys[workerID]

					switch {
					case action < 3 || len(live) == 0:
						// Insert fresh key (or occasionally re-insert a previously deleted key!).
						var key string
						reinsert := false
						if len(dead) > 0 && rng.Intn(3) == 0 {
							idx := rng.Intn(len(dead))
							key = dead[idx]
							workerDeadKeys[workerID] = append(dead[:idx], dead[idx+1:]...)
							reinsert = true
						} else {
							workerNextSeq[workerID]++
							key = fmt.Sprintf("w%d_k%d", workerID, workerNextSeq[workerID])
						}
						seq := int64(it*10000 + rng.Intn(9999))
						val := fmt.Sprintf("ins_it%d_w%d_s%d", it, workerID, seq)
						if _, err := db.Insert(ctx, "kv", []map[string]any{
							{"id": key, "val": val, "seq": seq},
						}, types.WriteOpts{Durability: types.DurabilitySync}); err == nil {
							modelMu.Lock()
							expectedKV[key] = kvExpected{val: val, seq: seq}
							delete(deletedKV, key)
							modelMu.Unlock()
							workerLiveKeys[workerID] = append(workerLiveKeys[workerID], key)
							totalIns.Add(1)
						} else if reinsert {
							workerDeadKeys[workerID] = append(workerDeadKeys[workerID], key)
						}

					case action < 7:
						// Sync Update on an existing live key.
						idx := rng.Intn(len(live))
						key := live[idx]
						seq := int64(it*10000 + rng.Intn(9999) + 1)
						val := fmt.Sprintf("upd_it%d_w%d_s%d", it, workerID, seq)
						// Occasionally cross the 4096 UTF-16 boundary to trigger CoW re-home!
						if rng.Intn(10) == 0 {
							val = val + "_" + strings.Repeat("Z", 4150)
						}
						res, err := db.Update(ctx, "kv",
							[]types.FilterCondition{{Column: "id", Op: types.OpEq, Value: types.StringValue(key)}},
							map[string]any{"val": val, "seq": seq},
							types.WriteOpts{Durability: types.DurabilitySync},
						)
						if err == nil && len(res) == 1 {
							modelMu.Lock()
							expectedKV[key] = kvExpected{val: val, seq: seq}
							modelMu.Unlock()
							totalUpd.Add(1)
						}

					default:
						// Sync Delete on an existing live key.
						idx := rng.Intn(len(live))
						key := live[idx]
						res, err := db.Delete(ctx, "kv",
							[]types.FilterCondition{{Column: "id", Op: types.OpEq, Value: types.StringValue(key)}},
							types.WriteOpts{Durability: types.DurabilitySync},
						)
						if err == nil && len(res) == 1 {
							modelMu.Lock()
							delete(expectedKV, key)
							deletedKV[key] = true
							modelMu.Unlock()
							workerLiveKeys[workerID] = append(live[:idx], live[idx+1:]...)
							workerDeadKeys[workerID] = append(workerDeadKeys[workerID], key)
							totalDel.Add(1)
						}
					}
				}
			}(w, iter)
		}

		// 2 Tx workers firing continuous atomic transfers + ledger inserts.
		for w := 0; w < 2; w++ {
			workWG.Add(1)
			go func(workerID, it int) {
				defer workWG.Done()
				rng := rand.New(rand.NewSource(int64(it*5000 + workerID + 99)))
				for !stopWork.Load() {
					from := int64(rng.Intn(numAccounts) + 1)
					to := int64(rng.Intn(numAccounts) + 1)
					if from == to {
						to = (to % numAccounts) + 1
					}
					amt := int64(rng.Intn(25) + 1)
					_, err := db.Tx(ctx, types.TxRequest{
						Ops: []types.TxOp{
							{
								Op: types.TxOpUpdate,
								Table: "accounts",
								Filters: []types.FilterCondition{
									{Column: "id", Op: types.OpEq, Value: types.IntValue(from)},
									{Column: "balance", Op: types.OpGte, Value: types.IntValue(amt)},
								},
								Inc:         map[string]int64{"balance": -amt},
								MinAffected: 1,
							},
							{
								Op:          types.TxOpUpdate,
								Table:       "accounts",
								Filters:     []types.FilterCondition{{Column: "id", Op: types.OpEq, Value: types.IntValue(to)}},
								Inc:         map[string]int64{"balance": amt},
								MinAffected: 1,
							},
							{
								Op:    types.TxOpInsert,
								Table: "ledger",
								Rows:  []map[string]any{{"from_id": from, "to_id": to, "amount": amt}},
							},
						},
					})
					if err == nil {
						modelMu.Lock()
						expectedTxCnt++
						modelMu.Unlock()
						totalTx.Add(1)
					}
				}
			}(w, iter)
		}

		// Let writes & checkpoints race concurrently.
		time.Sleep(45 * time.Millisecond)

		// On odd iterations, abort CheckpointNow mid-flight while writes are active!
		if iter%2 == 1 {
			ckptCancel()
		}
		stopWork.Store(true)
		workWG.Wait()
		ckptCancel()
		ckptWG.Wait()

		// HARD CRASH: cancel background goroutines and wait WITHOUT calling db.Close()!
		db.cancel()
		db.wg.Wait()

		// Cold-boot a completely fresh DB against the SAME MockTransport.
		recovered := New(tr, Config{
			CheckpointInterval:  10 * time.Second,
			CheckpointCooldown:  10 * time.Millisecond,
			AsyncFlushInterval:  10 * time.Millisecond,
			DeleteBatchInterval: 10 * time.Millisecond,
		})
		if err := recovered.Open(ctx); err != nil {
			t.Fatalf("iter %d: cold recovery Open failed: %v", iter, err)
		}

		// Verify 100% of kv rows (ZERO lost writes, ZERO stale overwrites, ZERO resurrected deletes).
		kvRes, err := recovered.Query(ctx, types.QueryPlan{Table: "kv"})
		if err != nil {
			t.Fatalf("iter %d: query kv failed: %v", iter, err)
		}
		gotKV := make(map[string]kvExpected, len(kvRes.Rows))
		for _, r := range kvRes.Rows {
			gotKV[r.ID] = kvExpected{val: r.Cols["val"].Str, seq: r.Cols["seq"].Int}
		}

		for delKey := range deletedKV {
			if _, zombie := gotKV[delKey]; zombie {
				t.Fatalf("iter %d: ZOMBIE RESURRECTED deleted row %q: %+v", iter, delKey, gotKV[delKey])
			}
		}
		if len(gotKV) != len(expectedKV) {
			t.Fatalf("iter %d: kv row count mismatch: got=%d want=%d", iter, len(gotKV), len(expectedKV))
		}
		for k, want := range expectedKV {
			got, ok := gotKV[k]
			if !ok {
				t.Fatalf("iter %d: LOST committed kv row %q (want %+v)", iter, k, want)
			}
			if got.val != want.val || got.seq != want.seq {
				t.Fatalf("iter %d: CORRUPTED/STALE kv row %q: got=(seq=%d len=%d) want=(seq=%d len=%d)",
					iter, k, got.seq, len(got.val), want.seq, len(want.val))
			}
		}

		// Verify EXACT balance conservation across all accounts.
		acctRes, err := recovered.Query(ctx, types.QueryPlan{Table: "accounts"})
		if err != nil {
			t.Fatalf("iter %d: query accounts failed: %v", iter, err)
		}
		if len(acctRes.Rows) != numAccounts {
			t.Fatalf("iter %d: accounts count mismatch: got=%d want=%d", iter, len(acctRes.Rows), numAccounts)
		}
		var sumBal int64
		for _, r := range acctRes.Rows {
			b := r.Cols["balance"].Int
			if b < 0 {
				t.Fatalf("iter %d: negative account balance on id=%s: %d", iter, r.ID, b)
			}
			sumBal += b
		}
		if sumBal != totalBalance {
			t.Fatalf("iter %d: BALANCE CONSERVATION VIOLATED: sum=%d want=%d", iter, sumBal, totalBalance)
		}

		// Verify 100% of acknowledged Tx ledger entries survived.
		ledRes, err := recovered.Query(ctx, types.QueryPlan{Table: "ledger"})
		if err != nil {
			t.Fatalf("iter %d: query ledger failed: %v", iter, err)
		}
		if int64(len(ledRes.Rows)) != expectedTxCnt {
			t.Fatalf("iter %d: ledger count mismatch: got=%d want=%d", iter, len(ledRes.Rows), expectedTxCnt)
		}

		db = recovered
	}

	// Cleanly close final recovered DB.
	if err := db.Close(ctx); err != nil {
		t.Fatalf("final Close failed: %v", err)
	}
	t.Logf("TestChaosMidCheckpointHardCrashLoop: %d iterations PASSED | ins=%d upd=%d del=%d tx=%d ckpt=%d finalKV=%d",
		iterations, totalIns.Load(), totalUpd.Load(), totalDel.Load(), totalTx.Load(), totalCkpt.Load(), len(expectedKV))
}

func TestScale20kRowsMultiShardAndMemory(t *testing.T) {
	const (
		totalRows   = 20000
		batchSize   = 500
		payloadSize = 1536 // ~1.5 KB per row -> ~30+ MB uncompressed -> multi-part shard splitting (>12 MB)
	)

	ctx := context.Background()
	tr := transport.NewMockTransport(4)
	db := New(tr, Config{
		CheckpointInterval:  10 * time.Minute,
		AsyncFlushInterval:  10 * time.Minute,
		DeleteBatchInterval: 10 * time.Minute,
		MaxOutboxItems:      totalRows + 1000,
		MaxOutboxBytes:      64 * 1024 * 1024,
	})
	if err := db.Open(ctx); err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	if _, err := db.CreateTable(ctx, types.TableSchema{
		Name:   "big_items",
		Strict: true,
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColSerial, PrimaryKey: true},
			{Name: "group_id", Type: types.ColInt, Index: true, NotNull: true},
			{Name: "payload", Type: types.ColString, NotNull: true},
		},
	}); err != nil {
		t.Fatalf("CreateTable failed: %v", err)
	}

	// Use diverse pseudo-random alphanumeric payload chunks so gzip & shard framing are realistic.
	basePad := strings.Repeat("ABCDEFGHJKLMNPQRSTUVWXYZ0123456789abcdefghjkmnpqrstuvwxyz_-", payloadSize/59+1)
	insertStart := time.Now()
	for start := 0; start < totalRows; start += batchSize {
		rows := make([]map[string]any, batchSize)
		for i := 0; i < batchSize; i++ {
			idx := start + i + 1
			prefix := fmt.Sprintf("row-%06d-", idx)
			rows[i] = map[string]any{
				"group_id": idx % 100,
				"payload":  prefix + basePad[:payloadSize-len(prefix)],
			}
		}
		if _, err := db.Insert(ctx, "big_items", rows, types.WriteOpts{Durability: types.DurabilityAsync}); err != nil {
			t.Fatalf("Insert batch at %d failed: %v", start, err)
		}
	}
	insertDur := time.Since(insertStart)

	ckptStart := time.Now()
	if err := db.CheckpointNow(ctx); err != nil {
		t.Fatalf("CheckpointNow failed: %v", err)
	}
	ckptDur := time.Since(ckptStart)

	db.writeMu.Lock()
	shards := append([]types.ShardRef(nil), db.lastShards["big_items"]...)
	db.writeMu.Unlock()
	if len(shards) < 2 {
		t.Fatalf("expected multi-part shard splitting (>=2 shards for >12MB uncompressed), got %d shards", len(shards))
	}

	// Measure RAM after GC.
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	heapAllocMB := float64(ms.HeapAlloc) / (1024 * 1024)
	heapInuseMB := float64(ms.HeapInuse) / (1024 * 1024)

	// Measure PK ORDER BY id DESC LIMIT 20 query latency (warm).
	qStart := time.Now()
	res, err := db.Query(ctx, types.QueryPlan{
		Table:   "big_items",
		OrderBy: []types.OrderSpec{{Column: "id", Desc: true}},
		Limit:   20,
	})
	qDur := time.Since(qStart)
	if err != nil {
		t.Fatalf("PK DESC query failed: %v", err)
	}
	if res.IndexUsed != "pk_order:id" {
		t.Fatalf("expected IndexUsed=pk_order:id, got %q", res.IndexUsed)
	}
	if len(res.Rows) != 20 {
		t.Fatalf("expected 20 rows, got %d", len(res.Rows))
	}
	if res.Rows[0].ID != "20000" || res.Rows[1].ID != "19999" || res.Rows[2].ID != "19998" {
		t.Fatalf("unexpected top-3 PK order: [%s, %s, %s]", res.Rows[0].ID, res.Rows[1].ID, res.Rows[2].ID)
	}
	if qDur >= 5*time.Millisecond {
		t.Fatalf("PK ORDER BY id DESC LIMIT 20 took %v (want <5ms)", qDur)
	}

	// Hard-stop db1 after checkpoint and cold-restart into a fresh DB against the same MockTransport.
	db.cancel()
	db.wg.Wait()

	recoverStart := time.Now()
	db2 := New(tr, Config{
		CheckpointInterval:  10 * time.Minute,
		AsyncFlushInterval:  10 * time.Minute,
		DeleteBatchInterval: 10 * time.Minute,
	})
	if err := db2.Open(ctx); err != nil {
		t.Fatalf("cold restart Open failed: %v", err)
	}
	defer db2.Close(ctx)
	recoverDur := time.Since(recoverStart)

	// Verify all 20,000 rows survived and exact numeric PK order [20000, 19999, 19998].
	q2Start := time.Now()
	res2, err := db2.Query(ctx, types.QueryPlan{
		Table:   "big_items",
		OrderBy: []types.OrderSpec{{Column: "id", Desc: true}},
		Limit:   20,
	})
	q2Dur := time.Since(q2Start)
	if err != nil {
		t.Fatalf("post-restart query failed: %v", err)
	}
	if res2.IndexUsed != "pk_order:id" {
		t.Fatalf("post-restart expected IndexUsed=pk_order:id, got %q", res2.IndexUsed)
	}
	if q2Dur >= 5*time.Millisecond {
		t.Fatalf("post-restart PK ORDER BY id DESC LIMIT 20 took %v (want <5ms)", q2Dur)
	}
	if len(res2.Rows) != 20 || res2.Rows[0].ID != "20000" || res2.Rows[1].ID != "19999" || res2.Rows[2].ID != "19998" {
		t.Fatalf("post-restart PK order mismatch: got [%s, %s, %s]", res2.Rows[0].ID, res2.Rows[1].ID, res2.Rows[2].ID)
	}
	if !strings.HasPrefix(res2.Rows[0].Cols["payload"].Str, "row-020000-") {
		t.Fatalf("post-restart payload mismatch on row 20000: %q", res2.Rows[0].Cols["payload"].Str[:32])
	}
	// Verify exact total row count == 20,000 via Count query.
	cntRes, err := db2.Query(ctx, types.QueryPlan{
		Table: "big_items",
		Limit: 1,
		Count: true,
	})
	if err != nil {
		t.Fatalf("post-restart count query failed: %v", err)
	}
	if cntRes.TotalCount != totalRows {
		t.Fatalf("post-restart row count mismatch: got=%d want=%d", cntRes.TotalCount, totalRows)
	}

	t.Logf("TestScale20kRowsMultiShardAndMemory: rows=%d shards=%d insert=%v ckpt=%v recover=%v pk_desc_limit20=%v (post_restart=%v) HeapAlloc=%.2fMB HeapInuse=%.2fMB",
		totalRows, len(shards), insertDur, ckptDur, recoverDur, qDur, q2Dur, heapAllocMB, heapInuseMB)
}

func TestUTF16Emoji4096BoundaryOverflow(t *testing.T) {
	ctx := context.Background()
	tr := transport.NewMockTransport(3)
	db := newTestDB(t, tr)

	if _, err := db.CreateTable(ctx, types.TableSchema{
		Name:   "emojis",
		Strict: true,
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColString, PrimaryKey: true},
			{Name: "body", Type: types.ColString, NotNull: true},
		},
	}); err != nil {
		t.Fatalf("create emojis: %v", err)
	}

	// Helper that crafts a body filled with 4-byte UTF-8 emojis ("🚀" = 2 UTF-16 units)
	// so the serialized types.Envelope JSON has EXACTLY targetUTF16 UTF-16 code units!
	makeExactEmojiBody := func(id string, ver uint64, botID int64, targetUTF16 int) string {
		nowNS := time.Now().UTC().UnixNano()
		sampleRec := types.RowRecord{
			ID:        id,
			Ver:       ver,
			SchemaVer: 1,
			CreatedAt: nowNS,
			UpdatedAt: nowNS,
			Ref:       types.RowRef{BotID: botID},
			Cols: map[string]types.Value{
				"id":   types.StringValue(id),
				"body": types.StringValue(""),
			},
		}
		env, err := db.buildRowEnvelope("emojis", sampleRec)
		if err != nil {
			t.Fatalf("buildRowEnvelope failed: %v", err)
		}
		baseBytes, err := json.Marshal(env)
		if err != nil {
			t.Fatalf("marshal base envelope: %v", err)
		}
		baseUTF16 := transport.UTF16Len(string(baseBytes))
		need := targetUTF16 - baseUTF16
		if need < 2 {
			t.Fatalf("targetUTF16 %d too small for base %d", targetUTF16, baseUTF16)
		}
		rockets := need / 2
		rem := need % 2
		body := strings.Repeat("🚀", rockets)
		if rem == 1 {
			body += "x"
		}
		// Double-check exact UTF-16 length!
		sampleRec.Cols["body"] = types.StringValue(body)
		env2, _ := db.buildRowEnvelope("emojis", sampleRec)
		b2, _ := json.Marshal(env2)
		if got := transport.UTF16Len(string(b2)); got != targetUTF16 {
			t.Fatalf("exact UTF-16 calibration failed for id=%s: got=%d want=%d (utf8_bytes=%d)", id, got, targetUTF16, len(b2))
		}
		return body
	}

	// 1. Insert 4095, 4096, 4097 UTF-16 unit emoji rows (notice all three are >8000 UTF-8 bytes!).
	b4095 := makeExactEmojiBody("e4095", 1, 0, 4095)
	b4096 := makeExactEmojiBody("e4096", 1, 0, 4096)
	b4097 := makeExactEmojiBody("e4097", 1, 0, 4097)
	b4097Stay := makeExactEmojiBody("e4097_stay", 1, 0, 4097)

	ins4095, err := db.Insert(ctx, "emojis", []map[string]any{{"id": "e4095", "body": b4095}}, types.WriteOpts{Durability: types.DurabilitySync})
	if err != nil {
		t.Fatalf("insert e4095: %v", err)
	}
	ins4096, err := db.Insert(ctx, "emojis", []map[string]any{{"id": "e4096", "body": b4096}}, types.WriteOpts{Durability: types.DurabilitySync})
	if err != nil {
		t.Fatalf("insert e4096: %v", err)
	}
	ins4097, err := db.Insert(ctx, "emojis", []map[string]any{{"id": "e4097", "body": b4097}}, types.WriteOpts{Durability: types.DurabilitySync})
	if err != nil {
		t.Fatalf("insert e4097: %v", err)
	}
	ins4097Stay, err := db.Insert(ctx, "emojis", []map[string]any{{"id": "e4097_stay", "body": b4097Stay}}, types.WriteOpts{Durability: types.DurabilitySync})
	if err != nil {
		t.Fatalf("insert e4097_stay: %v", err)
	}

	// Verify exact stored UTF-16 lengths and text vs doc classification!
	checkStored := func(label string, ref types.RowRef, wantUTF16 int, wantDoc bool) {
		t.Helper()
		raw, err := tr.FetchPayload(ctx, ref)
		if err != nil {
			t.Fatalf("%s: FetchPayload failed: %v", label, err)
		}
		gotUTF16 := transport.UTF16Len(string(raw))
		if gotUTF16 != wantUTF16 {
			t.Fatalf("%s: stored envelope UTF-16 len=%d want=%d (utf8=%d)", label, gotUTF16, wantUTF16, len(raw))
		}
		if ref.IsDoc != wantDoc {
			t.Fatalf("%s: IsDoc=%v want=%v (utf16=%d utf8=%d)", label, ref.IsDoc, wantDoc, gotUTF16, len(raw))
		}
	}
	checkStored("insert-4095", ins4095[0].Ref, 4095, false)
	checkStored("insert-4096", ins4096[0].Ref, 4096, false)
	checkStored("insert-4097", ins4097[0].Ref, 4097, true)
	checkStored("insert-4097-stay", ins4097Stay[0].Ref, 4097, true)

	// 2. Updates across the 4096 UTF-16 boundary:
	// (a) e4095: text(4095) -> text(4096) in-place edit (same MsgID, !IsDoc)
	u4095To4096 := makeExactEmojiBody("e4095", 2, ins4095[0].Ref.BotID, 4096)
	upd1, err := db.Update(ctx, "emojis",
		[]types.FilterCondition{{Column: "id", Op: types.OpEq, Value: types.StringValue("e4095")}},
		map[string]any{"body": u4095To4096},
		types.WriteOpts{Durability: types.DurabilitySync},
	)
	if err != nil {
		t.Fatalf("update 4095->4096: %v", err)
	}
	if upd1[0].Ref.MsgID != ins4095[0].Ref.MsgID || upd1[0].Ref.IsDoc {
		t.Fatalf("expected 4095->4096 in-place text edit, got ref=%+v orig=%+v", upd1[0].Ref, ins4095[0].Ref)
	}
	checkStored("upd-4095->4096", upd1[0].Ref, 4096, false)

	// (b) e4096: text(4096) -> doc(4097) CoW re-home (new MsgID, IsDoc=true!)
	u4096To4097 := makeExactEmojiBody("e4096", 2, ins4096[0].Ref.BotID, 4097)
	upd2, err := db.Update(ctx, "emojis",
		[]types.FilterCondition{{Column: "id", Op: types.OpEq, Value: types.StringValue("e4096")}},
		map[string]any{"body": u4096To4097},
		types.WriteOpts{Durability: types.DurabilitySync},
	)
	if err != nil {
		t.Fatalf("update 4096->4097: %v", err)
	}
	if upd2[0].Ref.MsgID == ins4096[0].Ref.MsgID || !upd2[0].Ref.IsDoc {
		t.Fatalf("expected 4096->4097 text->doc CoW re-home, got ref=%+v orig=%+v", upd2[0].Ref, ins4096[0].Ref)
	}
	checkStored("upd-4096->4097", upd2[0].Ref, 4097, true)

	// (c) e4097: doc(4097) -> text(4095) CoW re-home (new MsgID, IsDoc=false!)
	u4097To4095 := makeExactEmojiBody("e4097", 2, ins4097[0].Ref.BotID, 4095)
	upd3, err := db.Update(ctx, "emojis",
		[]types.FilterCondition{{Column: "id", Op: types.OpEq, Value: types.StringValue("e4097")}},
		map[string]any{"body": u4097To4095},
		types.WriteOpts{Durability: types.DurabilitySync},
	)
	if err != nil {
		t.Fatalf("update 4097->4095: %v", err)
	}
	if upd3[0].Ref.MsgID == ins4097[0].Ref.MsgID || upd3[0].Ref.IsDoc {
		t.Fatalf("expected 4097->4095 doc->text CoW re-home, got ref=%+v orig=%+v", upd3[0].Ref, ins4097[0].Ref)
	}
	checkStored("upd-4097->4095", upd3[0].Ref, 4095, false)

	// 3. Hard-crash WITHOUT CheckpointNow/Close -> recover ALL 4 rows strictly via ScanGap!
	db.cancel()
	db.wg.Wait()

	db2 := newTestDB(t, tr)
	defer db2.Close(ctx)

	want := map[string]string{
		"e4095":      u4095To4096,
		"e4096":      u4096To4097,
		"e4097":      u4097To4095,
		"e4097_stay": b4097Stay,
	}
	res, err := db2.Query(ctx, types.QueryPlan{Table: "emojis"})
	if err != nil {
		t.Fatalf("post-crash query failed: %v", err)
	}
	if len(res.Rows) != len(want) {
		t.Fatalf("post-crash row count=%d want=%d", len(res.Rows), len(want))
	}
	for _, r := range res.Rows {
		w, ok := want[r.ID]
		if !ok {
			t.Fatalf("unexpected row %q", r.ID)
		}
		if r.Cols["body"].Str != w {
			t.Fatalf("row %q emoji body mismatch after ScanGap recovery: got len=%d want len=%d",
				r.ID, len(r.Cols["body"].Str), len(w))
		}
	}
}

func TestLiveKeyRotationUnderTrafficAndDropOldKey(t *testing.T) {
	ctx := context.Background()
	tr := newJitterTransport(3, 400*time.Microsecond)

	k1Hex := strings.Repeat("11", 32)
	k2Hex := strings.Repeat("22", 32)
	kr1, err := crypto.ParseKeyRing("k1:" + k1Hex)
	if err != nil {
		t.Fatalf("parse k1: %v", err)
	}

	// Phase 1: Boot with ONLY k1, create tables, insert + update + Tx under k1.
	db1 := New(tr, Config{
		KeyRing:             kr1,
		CheckpointInterval:  10 * time.Second,
		AsyncFlushInterval:  10 * time.Millisecond,
		DeleteBatchInterval: 10 * time.Millisecond,
	})
	if err := db1.Open(ctx); err != nil {
		t.Fatalf("db1.Open: %v", err)
	}

	if _, err := db1.CreateTable(ctx, types.TableSchema{
		Name:   "vault",
		Strict: true,
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColString, PrimaryKey: true},
			{Name: "secret", Type: types.ColString, NotNull: true},
		},
	}); err != nil {
		t.Fatalf("create vault: %v", err)
	}
	if _, err := db1.CreateTable(ctx, types.TableSchema{
		Name:   "wallets",
		Strict: true,
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColSerial, PrimaryKey: true},
			{Name: "balance", Type: types.ColInt, NotNull: true},
		},
	}); err != nil {
		t.Fatalf("create wallets: %v", err)
	}

	var modelMu sync.Mutex
	expectedVault := make(map[string]string)

	for i := 0; i < 40; i++ {
		id := fmt.Sprintf("k1_row_%02d", i)
		sec := fmt.Sprintf("secret-v1-%02d", i)
		if _, err := db1.Insert(ctx, "vault", []map[string]any{{"id": id, "secret": sec}}, types.WriteOpts{Durability: types.DurabilitySync}); err != nil {
			t.Fatalf("k1 insert %s: %v", id, err)
		}
		expectedVault[id] = sec
	}
	for i := 0; i < 10; i++ {
		id := fmt.Sprintf("k1_row_%02d", i)
		sec := fmt.Sprintf("secret-v2-%02d", i)
		if _, err := db1.Update(ctx, "vault",
			[]types.FilterCondition{{Column: "id", Op: types.OpEq, Value: types.StringValue(id)}},
			map[string]any{"secret": sec},
			types.WriteOpts{Durability: types.DurabilitySync},
		); err != nil {
			t.Fatalf("k1 update %s: %v", id, err)
		}
		expectedVault[id] = sec
	}
	walletInit := make([]map[string]any, 6)
	for i := range walletInit {
		walletInit[i] = map[string]any{"balance": 100}
	}
	if _, err := db1.Insert(ctx, "wallets", walletInit, types.WriteOpts{Durability: types.DurabilitySync}); err != nil {
		t.Fatalf("k1 wallets insert: %v", err)
	}
	// Checkpoint under k1, then do post-checkpoint k1 writes + Tx and hard-crash!
	if err := db1.CheckpointNow(ctx); err != nil {
		t.Fatalf("k1 checkpoint: %v", err)
	}
	for i := 40; i < 50; i++ {
		id := fmt.Sprintf("k1_row_%02d", i)
		sec := fmt.Sprintf("secret-postckpt-%02d", i)
		if _, err := db1.Insert(ctx, "vault", []map[string]any{{"id": id, "secret": sec}}, types.WriteOpts{Durability: types.DurabilitySync}); err != nil {
			t.Fatalf("k1 post-ckpt insert: %v", err)
		}
		expectedVault[id] = sec
	}
	if _, err := db1.Tx(ctx, types.TxRequest{
		Ops: []types.TxOp{
			{Op: types.TxOpUpdate, Table: "wallets", Filters: []types.FilterCondition{{Column: "id", Op: types.OpEq, Value: types.IntValue(1)}}, Inc: map[string]int64{"balance": -30}, MinAffected: 1},
			{Op: types.TxOpUpdate, Table: "wallets", Filters: []types.FilterCondition{{Column: "id", Op: types.OpEq, Value: types.IntValue(2)}}, Inc: map[string]int64{"balance": 30}, MinAffected: 1},
		},
	}); err != nil {
		t.Fatalf("k1 tx: %v", err)
	}
	db1.cancel()
	db1.wg.Wait()

	// Phase 2: Rotate to k2,k1 -> boot db2, run Rekey(ctx) WHILE concurrent reads/writes/Tx happen!
	kr21, err := crypto.ParseKeyRing("k2:" + k2Hex + ",k1:" + k1Hex)
	if err != nil {
		t.Fatalf("parse k2,k1: %v", err)
	}
	db2 := New(tr, Config{
		KeyRing:             kr21,
		CheckpointInterval:  10 * time.Second,
		AsyncFlushInterval:  10 * time.Millisecond,
		DeleteBatchInterval: 10 * time.Millisecond,
	})
	if err := db2.Open(ctx); err != nil {
		t.Fatalf("db2.Open (k2,k1): %v", err)
	}

	var stopTraffic atomic.Bool
	var trafficWG sync.WaitGroup
	var readErrs atomic.Int64

	// Concurrent reader
	trafficWG.Add(1)
	go func() {
		defer trafficWG.Done()
		for !stopTraffic.Load() {
			if _, err := db2.Query(ctx, types.QueryPlan{Table: "vault", Limit: 20}); err != nil {
				readErrs.Add(1)
			}
		}
	}()

	// Concurrent writer (inserts new k2 rows & updates some k1 rows)
	trafficWG.Add(1)
	go func() {
		defer trafficWG.Done()
		for i := 0; !stopTraffic.Load() && i < 60; i++ {
			id := fmt.Sprintf("k2_live_%03d", i)
			sec := fmt.Sprintf("live-secret-%03d", i)
			if _, err := db2.Insert(ctx, "vault", []map[string]any{{"id": id, "secret": sec}}, types.WriteOpts{Durability: types.DurabilitySync}); err == nil {
				modelMu.Lock()
				expectedVault[id] = sec
				modelMu.Unlock()
			}
			// Update an existing k1 row during live Rekey!
			updID := fmt.Sprintf("k1_row_%02d", i%10)
			updSec := fmt.Sprintf("rotated-upd-%03d", i)
			if res, err := db2.Update(ctx, "vault",
				[]types.FilterCondition{{Column: "id", Op: types.OpEq, Value: types.StringValue(updID)}},
				map[string]any{"secret": updSec},
				types.WriteOpts{Durability: types.DurabilitySync},
			); err == nil && len(res) == 1 {
				modelMu.Lock()
				expectedVault[updID] = updSec
				modelMu.Unlock()
			}
		}
	}()

	// Concurrent Tx worker
	trafficWG.Add(1)
	go func() {
		defer trafficWG.Done()
		rng := rand.New(rand.NewSource(777))
		for !stopTraffic.Load() {
			a := int64(rng.Intn(6) + 1)
			b := int64(rng.Intn(6) + 1)
			if a == b {
				b = (b % 6) + 1
			}
			_, _ = db2.Tx(ctx, types.TxRequest{
				Ops: []types.TxOp{
					{
						Op:      types.TxOpUpdate,
						Table:   "wallets",
						Filters: []types.FilterCondition{{Column: "id", Op: types.OpEq, Value: types.IntValue(a)}, {Column: "balance", Op: types.OpGte, Value: types.IntValue(5)}},
						Inc:     map[string]int64{"balance": -5},
						MinAffected: 1,
					},
					{
						Op:          types.TxOpUpdate,
						Table:       "wallets",
						Filters:     []types.FilterCondition{{Column: "id", Op: types.OpEq, Value: types.IntValue(b)}},
						Inc:         map[string]int64{"balance": 5},
						MinAffected: 1,
					},
				},
			})
		}
	}()

	// Trigger live Rekey while concurrent reads/writes/Tx are hammering db2!
	time.Sleep(10 * time.Millisecond)
	if err := db2.Rekey(ctx); err != nil {
		t.Fatalf("db2.Rekey under traffic failed: %v", err)
	}
	time.Sleep(15 * time.Millisecond)
	stopTraffic.Store(true)
	trafficWG.Wait()

	if readErrs.Load() > 0 {
		t.Fatalf("concurrent reads failed during Rekey: %d errors", readErrs.Load())
	}

	// Final checkpoint under k2, then shut down db2.
	if err := db2.CheckpointNow(ctx); err != nil {
		t.Fatalf("db2 final CheckpointNow failed: %v", err)
	}
	db2.cancel()
	db2.wg.Wait()

	// Phase 3: Cold-restart with ONLY k2 (old k1 completely dropped!).
	kr2Only, err := crypto.ParseKeyRing("k2:" + k2Hex)
	if err != nil {
		t.Fatalf("parse k2 only: %v", err)
	}
	db3 := New(tr, Config{
		KeyRing:            kr2Only,
		CheckpointInterval: 10 * time.Second,
	})
	if err := db3.Open(ctx); err != nil {
		t.Fatalf("cold restart with ONLY k2 failed (old k1 leaked into recovery!): %v", err)
	}
	defer db3.Close(ctx)

	vaultRes, err := db3.Query(ctx, types.QueryPlan{Table: "vault"})
	if err != nil {
		t.Fatalf("db3 query vault: %v", err)
	}
	if len(vaultRes.Rows) != len(expectedVault) {
		t.Fatalf("db3 vault row count=%d want=%d", len(vaultRes.Rows), len(expectedVault))
	}
	for _, r := range vaultRes.Rows {
		wantSec, ok := expectedVault[r.ID]
		if !ok {
			t.Fatalf("db3 unexpected vault row %q", r.ID)
		}
		if r.Cols["secret"].Str != wantSec {
			t.Fatalf("db3 vault row %q mismatch: got=%q want=%q", r.ID, r.Cols["secret"].Str, wantSec)
		}
	}

	walletRes, err := db3.Query(ctx, types.QueryPlan{Table: "wallets"})
	if err != nil {
		t.Fatalf("db3 query wallets: %v", err)
	}
	var sum int64
	for _, r := range walletRes.Rows {
		sum += r.Cols["balance"].Int
	}
	if sum != 600 {
		t.Fatalf("db3 wallets balance conservation violated: got=%d want=600", sum)
	}
	// Verify every shard in db3 is encrypted under k2.
	db3.writeMu.Lock()
	for tbl, list := range db3.lastShards {
		for _, sh := range list {
			if !sh.Encrypted || sh.KeyID != "k2" {
				db3.writeMu.Unlock()
				t.Fatalf("table %s shard not encrypted with k2: %+v", tbl, sh)
			}
		}
	}
	db3.writeMu.Unlock()

	_ = bytes.Equal // keep stdlib check clean if needed
	t.Logf("TestLiveKeyRotationUnderTrafficAndDropOldKey: PASSED | vaultRows=%d walletSum=%d primaryKey=%s",
		len(vaultRes.Rows), sum, db3.Stats().PrimaryKeyID)
}

// barrierTransport pauses PutRow for a matching payload substring until released,
// and optionally rejects payloads matching failSubstr.
type barrierTransport struct {
	*transport.MockTransport
	matchSubstr string
	failSubstr  string
	entered     chan struct{}
	release     chan struct{}
	once        sync.Once
}

func (b *barrierTransport) PutRow(ctx context.Context, topicID int64, payload []byte, caption string) (types.RowRef, error) {
	if b.failSubstr != "" && (bytes.Contains(payload, []byte(b.failSubstr)) || strings.Contains(caption, b.failSubstr)) {
		return types.RowRef{}, types.ErrRateLimited
	}
	if b.matchSubstr != "" && bytes.Contains(payload, []byte(b.matchSubstr)) {
		b.once.Do(func() { close(b.entered) })
		select {
		case <-b.release:
		case <-ctx.Done():
			return types.RowRef{}, ctx.Err()
		}
	}
	return b.MockTransport.PutRow(ctx, topicID, payload, caption)
}

// TestChaosConcurrentUniqueConstraintRaceOnSyncUpdateAndTx checks whether concurrent
// sync Update or Tx operations on different PKs can violate a UNIQUE column constraint
// because Phase 1 validates against db.snapshot without reserving unique keys across Phase 2 I/O.
func TestChaosConcurrentUniqueConstraintRaceOnSyncUpdateAndTx(t *testing.T) {
	ctx := context.Background()
	tr := newJitterTransport(3, 5*time.Millisecond)
	db := newTestDB(t, tr)
	defer db.Close(ctx)

	if _, err := db.CreateTable(ctx, types.TableSchema{
		Name:   "users",
		Strict: true,
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColString, PrimaryKey: true},
			{Name: "email", Type: types.ColString, Unique: true},
		},
	}); err != nil {
		t.Fatalf("create users: %v", err)
	}

	if _, err := db.Insert(ctx, "users", []map[string]any{
		{"id": "u1", "email": "a@x.io"},
		{"id": "u2", "email": "b@x.io"},
	}, types.WriteOpts{Durability: types.DurabilitySync}); err != nil {
		t.Fatalf("seed users: %v", err)
	}

	// 1. Race two concurrent sync Updates setting different PKs to the SAME UNIQUE email.
	var wg sync.WaitGroup
	var updOK atomic.Int32
	start := make(chan struct{})
	for _, id := range []string{"u1", "u2"} {
		wg.Add(1)
		go func(pk string) {
			defer wg.Done()
			<-start
			if _, err := db.Update(ctx, "users",
				[]types.FilterCondition{{Column: "id", Op: types.OpEq, Value: types.StringValue(pk)}},
				map[string]any{"email": "collide@x.io"},
				types.WriteOpts{Durability: types.DurabilitySync},
			); err == nil {
				updOK.Add(1)
			}
		}(id)
	}
	close(start)
	wg.Wait()

	res, err := db.Query(ctx, types.QueryPlan{
		Table:   "users",
		Filters: []types.FilterCondition{{Column: "email", Op: types.OpEq, Value: types.StringValue("collide@x.io")}},
	})
	if err != nil {
		t.Fatalf("query collide: %v", err)
	}
	if len(res.Rows) > 1 {
		t.Errorf("UNIQUE VIOLATION on concurrent sync Update: %d rows share email=collide@x.io (updOK=%d)", len(res.Rows), updOK.Load())
	}

	// 2. Race two concurrent Tx inserts creating different PKs with the SAME UNIQUE email.
	var txOK atomic.Int32
	start2 := make(chan struct{})
	for _, id := range []string{"u3", "u4"} {
		wg.Add(1)
		go func(pk string) {
			defer wg.Done()
			<-start2
			if _, err := db.Tx(ctx, types.TxRequest{
				Ops: []types.TxOp{{
					Op:    types.TxOpInsert,
					Table: "users",
					Rows:  []map[string]any{{"id": pk, "email": "txcollide@x.io"}},
				}},
			}); err == nil {
				txOK.Add(1)
			}
		}(id)
	}
	close(start2)
	wg.Wait()

	res2, err := db.Query(ctx, types.QueryPlan{
		Table:   "users",
		Filters: []types.FilterCondition{{Column: "email", Op: types.OpEq, Value: types.StringValue("txcollide@x.io")}},
	})
	if err != nil {
		t.Fatalf("query txcollide: %v", err)
	}
	if len(res2.Rows) > 1 {
		t.Errorf("UNIQUE VIOLATION on concurrent Tx Insert: %d rows share email=txcollide@x.io (txOK=%d)", len(res2.Rows), txOK.Load())
	}
}

// TestChaosCheckpointTimeTravelOnHeldWatermarkReplay checks whether ScanGap replay
// can overwrite a newer checkpointed row version with an older message from the gap
// when an unrelated in-flight write held SafeScanFrom back.
func TestChaosCheckpointTimeTravelOnHeldWatermarkReplay(t *testing.T) {
	ctx := context.Background()
	bt := &barrierTransport{
		MockTransport: transport.NewMockTransport(3),
		matchSubstr:   "slow_blocker",
		failSubstr:    "wal_v1", // simulate async outbox flush temporarily rate-limited while CheckpointNow persists v2 in shard!
		entered:       make(chan struct{}),
		release:       make(chan struct{}),
	}
	db1 := New(bt, Config{
		CheckpointInterval:  10 * time.Minute,
		AsyncFlushInterval:  10 * time.Minute, // hold async outbox so v2 is only in shard at checkpoint
		DeleteBatchInterval: 10 * time.Minute,
	})
	if err := db1.Open(ctx); err != nil {
		t.Fatalf("db1.Open: %v", err)
	}

	if _, err := db1.CreateTable(ctx, types.TableSchema{
		Name:   "docs",
		Strict: true,
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColString, PrimaryKey: true},
			{Name: "val", Type: types.ColString, NotNull: true},
		},
	}); err != nil {
		t.Fatalf("create docs: %v", err)
	}

	// Start an unrelated slow sync write that holds inFlightWatermark back at M0.
	slowCtx, slowCancel := context.WithCancel(ctx)
	var slowWG sync.WaitGroup
	slowWG.Add(1)
	go func() {
		defer slowWG.Done()
		_, _ = db1.Insert(slowCtx, "docs", []map[string]any{
			{"id": "slow_blocker", "val": "holding-watermark"},
		}, types.WriteOpts{Durability: types.DurabilitySync})
	}()
	<-bt.entered

	// While slow_blocker holds SafeScanFrom back:
	// 1) Sync-insert "victim" v1 (gets MsgID M1 > SafeScanFrom).
	if _, err := db1.Insert(ctx, "docs", []map[string]any{
		{"id": "victim", "val": "v1-old"},
	}, types.WriteOpts{Durability: types.DurabilitySync}); err != nil {
		t.Fatalf("insert victim v1: %v", err)
	}
	// 2) Async-update "victim" to v2 (committed in db1.snapshot!).
	if _, err := db1.Update(ctx, "docs",
		[]types.FilterCondition{{Column: "id", Op: types.OpEq, Value: types.StringValue("victim")}},
		map[string]any{"val": "v2-checkpointed"},
		types.WriteOpts{Durability: types.DurabilityAsync},
	); err != nil {
		t.Fatalf("async update victim v2: %v", err)
	}
	// 3) CheckpointNow durably saves victim=v2 in the table shard, with SafeScanFrom=M0 < M1!
	if err := db1.CheckpointNow(ctx); err != nil {
		t.Fatalf("CheckpointNow: %v", err)
	}

	// Abort slow write & hard-crash db1 without Close().
	slowCancel()
	close(bt.release)
	slowWG.Wait()
	db1.cancel()
	db1.wg.Wait()

	// Cold-boot db2: shard loads victim(v2), then ScanGap(M0) encounters victim(v1) at M1!
	db2 := New(bt.MockTransport, Config{CheckpointInterval: 10 * time.Minute})
	if err := db2.Open(ctx); err != nil {
		t.Fatalf("db2.Open: %v", err)
	}
	defer db2.Close(ctx)

	res, err := db2.Query(ctx, types.QueryPlan{
		Table:   "docs",
		Filters: []types.FilterCondition{{Column: "id", Op: types.OpEq, Value: types.StringValue("victim")}},
	})
	if err != nil || len(res.Rows) != 1 {
		t.Fatalf("query victim failed: err=%v len=%d", err, len(res.Rows))
	}
	if res.Rows[0].Ver != 2 || res.Rows[0].Cols["val"].Str != "v2-checkpointed" {
		t.Fatalf("TIME-TRAVEL REGRESSION: checkpointed victim(v2, 'v2-checkpointed') was overwritten by stale gap msg! got ver=%d val=%q",
			res.Rows[0].Ver, res.Rows[0].Cols["val"].Str)
	}
}

// --- Round 2: Deep Concurrency, DDL, Split-Brain & Recovery Torture ---

// TestChaosFKParentDeleteVsChildInsertAndTxRace races sync Delete(parents, p)
// against concurrent sync Insert(children, parent_id=p), Update(children, parent_id=p),
// and Tx(Insert children, parent_id=p) under delayed transport I/O.
// Asserts ZERO orphaned children both live and after cold crash-recovery.
func TestChaosFKParentDeleteVsChildInsertAndTxRace(t *testing.T) {
	ctx := context.Background()
	tr := newJitterTransport(4, 5*time.Millisecond)
	db := newTestDB(t, tr)

	if _, err := db.CreateTable(ctx, types.TableSchema{
		Name:   "parents",
		Strict: true,
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColString, PrimaryKey: true},
		},
	}); err != nil {
		t.Fatalf("create parents: %v", err)
	}
	if _, err := db.CreateTable(ctx, types.TableSchema{
		Name:   "children",
		Strict: true,
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColString, PrimaryKey: true},
			{Name: "parent_id", Type: types.ColString, NotNull: true, References: "parents.id"},
		},
	}); err != nil {
		t.Fatalf("create children: %v", err)
	}

	// Anchor parent for Update-repoint races.
	if _, err := db.Insert(ctx, "parents", []map[string]any{{"id": "p_anchor"}}, types.WriteOpts{Durability: types.DurabilitySync}); err != nil {
		t.Fatalf("insert p_anchor: %v", err)
	}

	const rounds = 20
	for i := 0; i < rounds; i++ {
		pid := fmt.Sprintf("p_%02d", i)
		if _, err := db.Insert(ctx, "parents", []map[string]any{{"id": pid}}, types.WriteOpts{Durability: types.DurabilitySync}); err != nil {
			t.Fatalf("round %d insert parent: %v", i, err)
		}
		repointChildID := fmt.Sprintf("c_upd_%02d", i)
		if _, err := db.Insert(ctx, "children", []map[string]any{
			{"id": repointChildID, "parent_id": "p_anchor"},
		}, types.WriteOpts{Durability: types.DurabilitySync}); err != nil {
			t.Fatalf("round %d insert repoint child: %v", i, err)
		}

		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(4)

		go func() {
			defer wg.Done()
			<-start
			_, _ = db.Delete(ctx, "parents",
				[]types.FilterCondition{{Column: "id", Op: types.OpEq, Value: types.StringValue(pid)}},
				types.WriteOpts{Durability: types.DurabilitySync},
			)
		}()
		go func() {
			defer wg.Done()
			<-start
			_, _ = db.Insert(ctx, "children", []map[string]any{
				{"id": fmt.Sprintf("c_ins_%02d", i), "parent_id": pid},
			}, types.WriteOpts{Durability: types.DurabilitySync})
		}()
		go func() {
			defer wg.Done()
			<-start
			_, _ = db.Tx(ctx, types.TxRequest{
				Ops: []types.TxOp{{
					Op:    types.TxOpInsert,
					Table: "children",
					Rows:  []map[string]any{{"id": fmt.Sprintf("c_tx_%02d", i), "parent_id": pid}},
				}},
			})
		}()
		go func() {
			defer wg.Done()
			<-start
			_, _ = db.Update(ctx, "children",
				[]types.FilterCondition{{Column: "id", Op: types.OpEq, Value: types.StringValue(repointChildID)}},
				map[string]any{"parent_id": pid},
				types.WriteOpts{Durability: types.DurabilitySync},
			)
		}()

		close(start)
		wg.Wait()
	}

	assertNoOrphans := func(stage string, target *DB) {
		t.Helper()
		pRes, err := target.Query(ctx, types.QueryPlan{Table: "parents"})
		if err != nil {
			t.Fatalf("%s: query parents: %v", stage, err)
		}
		liveParents := make(map[string]bool, len(pRes.Rows))
		for _, r := range pRes.Rows {
			liveParents[r.ID] = true
		}
		cRes, err := target.Query(ctx, types.QueryPlan{Table: "children"})
		if err != nil {
			t.Fatalf("%s: query children: %v", stage, err)
		}
		var orphans []string
		for _, c := range cRes.Rows {
			pid := c.Cols["parent_id"].Str
			if !liveParents[pid] {
				orphans = append(orphans, fmt.Sprintf("%s->%s", c.ID, pid))
			}
		}
		if len(orphans) > 0 {
			t.Errorf("%s: FK VIOLATION — %d orphaned children found: %v", stage, len(orphans), orphans)
		}
	}

	assertNoOrphans("live", db)

	// Hard crash and cold restart -> verify ZERO orphans after ScanGap recovery too.
	db.cancel()
	db.wg.Wait()

	db2 := newTestDB(t, tr)
	defer db2.Close(ctx)
	assertNoOrphans("post-restart", db2)
}

// TestChaosConcurrentDDLVsInFlightWrites races AlterTable (NOT NULL, UNIQUE, DROP COLUMN)
// and DropTable against in-flight sync Insert/Update/Tx operations under slow transport I/O.
func TestChaosConcurrentDDLVsInFlightWrites(t *testing.T) {
	ctx := context.Background()
	tr := newJitterTransport(4, 4*time.Millisecond)
	db := newTestDB(t, tr)

	// --- Part A: AlterTable vs in-flight Insert/Update/Tx ---
	if _, err := db.CreateTable(ctx, types.TableSchema{
		Name:   "widgets",
		Strict: true,
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColString, PrimaryKey: true},
			{Name: "name", Type: types.ColString, NotNull: true},
			{Name: "tag", Type: types.ColString, Index: true},
			{Name: "legacy", Type: types.ColString, Default: "old"},
		},
	}); err != nil {
		t.Fatalf("create widgets: %v", err)
	}
	for i := 0; i < 10; i++ {
		if _, err := db.Insert(ctx, "widgets", []map[string]any{
			{"id": fmt.Sprintf("seed_%d", i), "name": fmt.Sprintf("w%d", i), "tag": "init", "legacy": "v1"},
		}, types.WriteOpts{Durability: types.DurabilitySync}); err != nil {
			t.Fatalf("seed widgets: %v", err)
		}
	}

	var stopA atomic.Bool
	var wgA sync.WaitGroup
	// Writer 1: sync Insert
	wgA.Add(1)
	go func() {
		defer wgA.Done()
		for i := 0; !stopA.Load(); i++ {
			_, _ = db.Insert(ctx, "widgets", []map[string]any{
				{"id": fmt.Sprintf("ins_%d", i), "name": fmt.Sprintf("n%d", i), "tag": "live"},
			}, types.WriteOpts{Durability: types.DurabilitySync})
		}
	}()
	// Writer 2: sync Update
	wgA.Add(1)
	go func() {
		defer wgA.Done()
		for i := 0; !stopA.Load(); i++ {
			id := fmt.Sprintf("seed_%d", i%10)
			_, _ = db.Update(ctx, "widgets",
				[]types.FilterCondition{{Column: "id", Op: types.OpEq, Value: types.StringValue(id)}},
				map[string]any{"tag": fmt.Sprintf("t%d", i)},
				types.WriteOpts{Durability: types.DurabilitySync},
			)
		}
	}()
	// Writer 3: Tx Insert + Update
	wgA.Add(1)
	go func() {
		defer wgA.Done()
		for i := 0; !stopA.Load(); i++ {
			_, _ = db.Tx(ctx, types.TxRequest{
				Ops: []types.TxOp{
					{Op: types.TxOpInsert, Table: "widgets", Rows: []map[string]any{
						{"id": fmt.Sprintf("tx_%d", i), "name": "txw", "tag": "tx"},
					}},
					{Op: types.TxOpUpdate, Table: "widgets",
						Filters: []types.FilterCondition{{Column: "id", Op: types.OpEq, Value: types.StringValue("seed_0")}},
						Patch:   map[string]any{"tag": fmt.Sprintf("txupd_%d", i)},
					},
				},
			})
		}
	}()

	time.Sleep(12 * time.Millisecond)
	if _, err := db.AlterTable(ctx, "widgets", types.SchemaPatch{
		AddColumns: []types.ColumnDef{{Name: "code", Type: types.ColString, Unique: true}},
	}); err != nil {
		t.Fatalf("AlterTable add unique code failed: %v", err)
	}
	time.Sleep(10 * time.Millisecond)
	if _, err := db.AlterTable(ctx, "widgets", types.SchemaPatch{
		AddColumns: []types.ColumnDef{{Name: "tier", Type: types.ColString, NotNull: true, Default: "basic"}},
	}); err != nil {
		t.Fatalf("AlterTable add not-null tier failed: %v", err)
	}
	time.Sleep(10 * time.Millisecond)
	if _, err := db.AlterTable(ctx, "widgets", types.SchemaPatch{
		DropColumns: []string{"legacy"},
	}); err != nil {
		t.Fatalf("AlterTable drop legacy failed: %v", err)
	}
	time.Sleep(12 * time.Millisecond)
	stopA.Store(true)
	wgA.Wait()

	// Verify schema invariants on ALL live rows in widgets!
	wRes, err := db.Query(ctx, types.QueryPlan{Table: "widgets"})
	if err != nil {
		t.Fatalf("query widgets after AlterTable: %v", err)
	}
	for _, r := range wRes.Rows {
		v, ok := r.Cols["tier"]
		if !ok || v.IsNull() || v.Str == "" {
			t.Errorf("DDL INVARIANT VIOLATION: row %q (sv=%d) has NULL/empty NOT NULL column 'tier': %+v", r.ID, r.SchemaVer, r.Cols)
		}
		if _, hasLegacy := r.Cols["legacy"]; hasLegacy {
			t.Errorf("DDL INVARIANT VIOLATION: row %q (sv=%d) still contains dropped column 'legacy'!", r.ID, r.SchemaVer)
		}
	}

	// --- Part B: DropTable vs in-flight sync Insert/Update/Tx ---
	if _, err := db.CreateTable(ctx, types.TableSchema{
		Name:   "ephemeral",
		Strict: true,
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColString, PrimaryKey: true},
			{Name: "val", Type: types.ColString, NotNull: true},
		},
	}); err != nil {
		t.Fatalf("create ephemeral: %v", err)
	}
	for i := 0; i < 5; i++ {
		if _, err := db.Insert(ctx, "ephemeral", []map[string]any{
			{"id": fmt.Sprintf("e%d", i), "val": "v0"},
		}, types.WriteOpts{Durability: types.DurabilitySync}); err != nil {
			t.Fatalf("seed ephemeral: %v", err)
		}
	}

	var stopB atomic.Bool
	var wgB sync.WaitGroup
	var droppedAt atomic.Int64
	var postDropOK atomic.Int64
	for w := 0; w < 3; w++ {
		wgB.Add(1)
		go func(wid int) {
			defer wgB.Done()
			for i := 0; !stopB.Load(); i++ {
				startedAfterDrop := droppedAt.Load() > 0
				var err error
				switch wid {
				case 0:
					_, err = db.Insert(ctx, "ephemeral", []map[string]any{
						{"id": fmt.Sprintf("d_%d_%d", wid, i), "val": "live"},
					}, types.WriteOpts{Durability: types.DurabilitySync})
				case 1:
					_, err = db.Update(ctx, "ephemeral",
						[]types.FilterCondition{{Column: "id", Op: types.OpEq, Value: types.StringValue(fmt.Sprintf("e%d", i%5))}},
						map[string]any{"val": fmt.Sprintf("u%d", i)},
						types.WriteOpts{Durability: types.DurabilitySync},
					)
				case 2:
					_, err = db.Tx(ctx, types.TxRequest{
						Ops: []types.TxOp{{
							Op:    types.TxOpInsert,
							Table: "ephemeral",
							Rows:  []map[string]any{{"id": fmt.Sprintf("tx_%d", i), "val": "tx"}},
						}},
					})
				}
				if startedAfterDrop && err == nil {
					postDropOK.Add(1)
				}
			}
		}(w)
	}

	time.Sleep(10 * time.Millisecond)
	if err := db.DropTable(ctx, "ephemeral"); err != nil {
		t.Fatalf("DropTable ephemeral failed: %v", err)
	}
	droppedAt.Store(time.Now().UnixNano())
	time.Sleep(15 * time.Millisecond)
	stopB.Store(true)
	wgB.Wait()

	if postDropOK.Load() > 0 {
		t.Errorf("writes started AFTER DropTable succeeded (%d times)!", postDropOK.Load())
	}
	if _, err := db.GetTable("ephemeral"); !errors.Is(err, types.ErrTableNotFound) {
		t.Fatalf("expected ErrTableNotFound for dropped ephemeral, got %v", err)
	}

	// Also verify deterministic Phase-2-in-flight Insert vs AlterTable(Add NOT NULL + INDEX column):
	// An Insert in Phase 2 Telegram I/O when AlterTable adds `tier (NotNull, Index, Default:"basic")`
	// MUST still be findable via `idx:tier` (`WHERE tier = 'basic'`) after it commits!
	btDDL := &barrierTransport{
		MockTransport: transport.NewMockTransport(3),
		matchSubstr:   "inflight_ddl_row",
		entered:       make(chan struct{}),
		release:       make(chan struct{}),
	}
	dbDDL := newTestDB(t, btDDL)
	defer dbDDL.Close(ctx)
	if _, err := dbDDL.CreateTable(ctx, types.TableSchema{
		Name:   "ddl_race",
		Strict: true,
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColString, PrimaryKey: true},
			{Name: "name", Type: types.ColString, NotNull: true},
		},
	}); err != nil {
		t.Fatalf("create ddl_race: %v", err)
	}
	var insErr error
	var ddlWG sync.WaitGroup
	ddlWG.Add(1)
	go func() {
		defer ddlWG.Done()
		_, insErr = dbDDL.Insert(ctx, "ddl_race", []map[string]any{
			{"id": "inflight_ddl_row", "name": "racing"},
		}, types.WriteOpts{Durability: types.DurabilitySync})
	}()
	<-btDDL.entered
	// While inflight_ddl_row is in Phase 2 Telegram I/O, add indexed NOT NULL column `tier`!
	if _, err := dbDDL.AlterTable(ctx, "ddl_race", types.SchemaPatch{
		AddColumns: []types.ColumnDef{{Name: "tier", Type: types.ColString, NotNull: true, Index: true, Default: "basic"}},
	}); err != nil {
		close(btDDL.release)
		ddlWG.Wait()
		t.Fatalf("AlterTable ddl_race failed: %v", err)
	}
	close(btDDL.release)
	ddlWG.Wait()

	if insErr == nil {
		// If the in-flight insert was allowed to commit after AlterTable, it MUST be indexed under tier="basic"!
		idxRes, err := dbDDL.Query(ctx, types.QueryPlan{
			Table:   "ddl_race",
			Filters: []types.FilterCondition{{Column: "tier", Op: types.OpEq, Value: types.StringValue("basic")}},
		})
		if err != nil {
			t.Fatalf("idx:tier query failed: %v", err)
		}
		if len(idxRes.Rows) != 1 || idxRes.Rows[0].ID != "inflight_ddl_row" {
			t.Errorf("DDL+INDEX CORRUPTION: committed row 'inflight_ddl_row' missing from newly added idx:tier (got %d rows, idx=%q)!",
				len(idxRes.Rows), idxRes.IndexUsed)
		}
	}

	// Hard crash and cold restart -> verify widgets intact + ephemeral stays dropped!
	db.cancel()
	db.wg.Wait()

	db2 := newTestDB(t, tr)
	defer db2.Close(ctx)

	if _, err := db2.GetTable("ephemeral"); !errors.Is(err, types.ErrTableNotFound) {
		t.Fatalf("dropped table 'ephemeral' resurrected after cold restart: err=%v", err)
	}
	wRes2, err := db2.Query(ctx, types.QueryPlan{Table: "widgets"})
	if err != nil {
		t.Fatalf("post-restart query widgets failed: %v", err)
	}
	for _, r := range wRes2.Rows {
		v, ok := r.Cols["tier"]
		if !ok || v.IsNull() || v.Str == "" {
			t.Errorf("post-restart DDL INVARIANT VIOLATION: row %q has NULL/empty 'tier': %+v", r.ID, r.Cols)
		}
		if _, hasLegacy := r.Cols["legacy"]; hasLegacy {
			t.Errorf("post-restart DDL INVARIANT VIOLATION: row %q still contains dropped 'legacy'", r.ID)
		}
	}
}

// countingFailTransport counts PutRow calls and can inject transient rate-limit errors.
type countingFailTransport struct {
	*transport.MockTransport
	failPuts atomic.Bool
	putCalls atomic.Int64
}

func (c *countingFailTransport) PutRow(ctx context.Context, topicID int64, payload []byte, caption string) (types.RowRef, error) {
	c.putCalls.Add(1)
	if c.failPuts.Load() {
		return types.RowRef{}, types.ErrRateLimited
	}
	return c.MockTransport.PutRow(ctx, topicID, payload, caption)
}

// TestChaosAsyncOutboxSaturationAndGracefulCloseDurability floods async writes while
// transport returns 429 until backpressure kicks in, verifies no retry hot-loop, and
// verifies Close() persists 100% of acknowledged async rows across cold restart.
func TestChaosAsyncOutboxSaturationAndGracefulCloseDurability(t *testing.T) {
	ctx := context.Background()
	tr := &countingFailTransport{MockTransport: transport.NewMockTransport(3)}
	db := New(tr, Config{
		CheckpointInterval:  10 * time.Minute,
		AsyncFlushInterval:  30 * time.Millisecond,
		DeleteBatchInterval: 10 * time.Minute,
		MaxOutboxItems:      40,
	})
	if err := db.Open(ctx); err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		if db.opened.Load() {
			db.cancel()
			db.wg.Wait()
		}
	}()
	if _, err := db.CreateTable(ctx, types.TableSchema{
		Name:   "logs",
		Strict: true,
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColSerial, PrimaryKey: true},
			{Name: "msg", Type: types.ColString, NotNull: true},
		},
	}); err != nil {
		t.Fatalf("create logs: %v", err)
	}

	// Inject persistent 429 on PutRow so outbox cannot drain.
	tr.failPuts.Store(true)
	tr.putCalls.Store(0)

	acked := make(map[string]string)
	hitBackpressure := false
	for i := 0; i < 100; i++ {
		msg := fmt.Sprintf("async-msg-%03d", i)
		rows, err := db.Insert(ctx, "logs", []map[string]any{{"msg": msg}}, types.WriteOpts{Durability: types.DurabilityAsync})
		if err != nil {
			if errors.Is(err, types.ErrRateLimited) {
				hitBackpressure = true
				break
			}
			t.Fatalf("unexpected async insert error at %d: %v", i, err)
		}
		acked[rows[0].ID] = msg
	}
	if !hitBackpressure {
		t.Fatalf("expected ErrRateLimited backpressure when saturating MaxOutboxItems=40 (acked=%d)", len(acked))
	}
	if len(acked) == 0 || len(acked) > 45 {
		t.Fatalf("unexpected acked count before backpressure: %d", len(acked))
	}

	// Verify NO retry hot-loop while transport is returning 429!
	beforeCalls := tr.putCalls.Load()
	time.Sleep(150 * time.Millisecond)
	deltaCalls := tr.putCalls.Load() - beforeCalls
	if deltaCalls > 15 {
		t.Fatalf("async outbox retry hot-loop detected: %d PutRow calls in 150ms (tick=30ms)", deltaCalls)
	}

	// Unblock transport and immediately call Close() WHILE rows are STILL queued in outbox!
	tr.failPuts.Store(false)
	if err := db.Close(ctx); err != nil {
		t.Fatalf("db.Close failed: %v", err)
	}

	// Cold-boot db2 and verify 100% of acked async rows survived!
	db2 := New(tr, Config{
		CheckpointInterval:  10 * time.Minute,
		AsyncFlushInterval:  10 * time.Minute, // hold flush so next batch stays in outbox until Close()!
		DeleteBatchInterval: 10 * time.Minute,
		MaxOutboxItems:      100,
	})
	if err := db2.Open(ctx); err != nil {
		t.Fatalf("db2.Open: %v", err)
	}

	res, err := db2.Query(ctx, types.QueryPlan{Table: "logs"})
	if err != nil {
		t.Fatalf("db2 query logs: %v", err)
	}
	if len(res.Rows) != len(acked) {
		t.Fatalf("Case A: lost acked async rows on Close(): got=%d want=%d", len(res.Rows), len(acked))
	}
	for _, r := range res.Rows {
		if acked[r.ID] != r.Cols["msg"].Str {
			t.Fatalf("Case A row %s mismatch: got=%q want=%q", r.ID, r.Cols["msg"].Str, acked[r.ID])
		}
	}

	// Case B: Queue 25 more async rows with transport temporarily failing so they are
	// GUARANTEED un-flushed in outbox, then unblock + immediate Close()!
	tr.failPuts.Store(true)
	for i := 0; i < 25; i++ {
		msg := fmt.Sprintf("unflushed-close-%03d", i)
		rows, err := db2.Insert(ctx, "logs", []map[string]any{{"msg": msg}}, types.WriteOpts{Durability: types.DurabilityAsync})
		if err != nil {
			t.Fatalf("Case B async insert %d: %v", i, err)
		}
		acked[rows[0].ID] = msg
	}
	tr.failPuts.Store(false)
	if err := db2.Close(ctx); err != nil {
		t.Fatalf("db2.Close failed: %v", err)
	}

	// Cold-boot db3 -> verify 100% of Case A + Case B survived!
	db3 := newTestDB(t, tr)
	defer db3.Close(ctx)
	res3, err := db3.Query(ctx, types.QueryPlan{Table: "logs"})
	if err != nil {
		t.Fatalf("db3 query logs: %v", err)
	}
	if len(res3.Rows) != len(acked) {
		t.Fatalf("Case B: lost unflushed async rows on Close(): got=%d want=%d", len(res3.Rows), len(acked))
	}
	for _, r := range res3.Rows {
		if acked[r.ID] != r.Cols["msg"].Str {
			t.Fatalf("Case B row %s mismatch: got=%q want=%q", r.ID, r.Cols["msg"].Str, acked[r.ID])
		}
	}
	t.Logf("TestChaosAsyncOutboxSaturationAndGracefulCloseDurability: PASSED | acked=%d retryCallsIn150ms=%d",
		len(acked), deltaCalls)
}

// TestChaosDualInstanceSplitBrainRace runs Instance A (epoch N) and Instance B (epoch N+1)
// against the same MockTransport, racing CheckpointNow + Insert + Tx on A while B takes over.
// Verifies A self-fences (ErrFenced), stops clobbering pins, and B's data is 100% intact.
func TestChaosDualInstanceSplitBrainRace(t *testing.T) {
	ctx := context.Background()
	tr := newJitterTransport(4, 2*time.Millisecond)

	// Boot Instance A (Epoch 1), create table, seed initial rows.
	dbA := New(tr, Config{
		CheckpointInterval:  10 * time.Second,
		CheckpointCooldown:  5 * time.Millisecond,
		AsyncFlushInterval:  10 * time.Millisecond,
		DeleteBatchInterval: 10 * time.Millisecond,
	})
	if err := dbA.Open(ctx); err != nil {
		t.Fatalf("dbA.Open: %v", err)
	}
	if _, err := dbA.CreateTable(ctx, types.TableSchema{
		Name:   "orders",
		Strict: true,
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColString, PrimaryKey: true},
			{Name: "owner", Type: types.ColString, NotNull: true},
		},
	}); err != nil {
		t.Fatalf("create orders: %v", err)
	}
	if _, err := dbA.Insert(ctx, "orders", []map[string]any{
		{"id": "init_1", "owner": "A"},
		{"id": "init_2", "owner": "A"},
	}, types.WriteOpts{Durability: types.DurabilitySync}); err != nil {
		t.Fatalf("seed orders: %v", err)
	}
	if err := dbA.CheckpointNow(ctx); err != nil {
		t.Fatalf("dbA checkpoint: %v", err)
	}
	if dbA.Stats().Epoch != 1 {
		t.Fatalf("expected dbA Epoch=1, got %d", dbA.Stats().Epoch)
	}

	// Boot Instance B against the SAME transport -> B recovers Epoch 1 and bumps to Epoch 2!
	dbB := New(tr, Config{
		CheckpointInterval:  10 * time.Second,
		CheckpointCooldown:  5 * time.Millisecond,
		AsyncFlushInterval:  10 * time.Millisecond,
		DeleteBatchInterval: 10 * time.Millisecond,
	})
	if err := dbB.Open(ctx); err != nil {
		t.Fatalf("dbB.Open: %v", err)
	}
	if dbB.Stats().Epoch != 2 {
		t.Fatalf("expected dbB Epoch=2, got %d", dbB.Stats().Epoch)
	}

	// Race A trying to CheckpointNow / Insert / Tx while B writes its authoritative rows & checkpoints!
	var wg sync.WaitGroup
	var aSawFence atomic.Bool

	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			if err := dbA.CheckpointNow(ctx); errors.Is(err, types.ErrFenced) {
				aSawFence.Store(true)
			}
			if _, err := dbA.Insert(ctx, "orders", []map[string]any{
				{"id": fmt.Sprintf("stale_a_%d", i), "owner": "A"},
			}, types.WriteOpts{Durability: types.DurabilitySync}); errors.Is(err, types.ErrFenced) {
				aSawFence.Store(true)
			}
			if _, err := dbA.Tx(ctx, types.TxRequest{
				Ops: []types.TxOp{{
					Op:    types.TxOpInsert,
					Table: "orders",
					Rows:  []map[string]any{{"id": fmt.Sprintf("stale_tx_a_%d", i), "owner": "A"}},
				}},
			}); errors.Is(err, types.ErrFenced) {
				aSawFence.Store(true)
			}
		}
	}()

	expectedB := map[string]string{"init_1": "A", "init_2": "A"}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			id := fmt.Sprintf("auth_b_%02d", i)
			if _, err := dbB.Insert(ctx, "orders", []map[string]any{
				{"id": id, "owner": "B"},
			}, types.WriteOpts{Durability: types.DurabilitySync}); err != nil {
				t.Errorf("dbB insert %s failed: %v", id, err)
				return
			}
			expectedB[id] = "B"
			if i%5 == 4 {
				if err := dbB.CheckpointNow(ctx); err != nil {
					t.Errorf("dbB checkpoint failed: %v", err)
					return
				}
			}
		}
	}()
	wg.Wait()

	// Instance A MUST have self-fenced!
	if !aSawFence.Load() || !dbA.Stats().Fenced {
		t.Fatalf("Instance A failed to self-fence! sawFence=%v fenced=%v", aSawFence.Load(), dbA.Stats().Fenced)
	}
	// Verify A stays strictly fenced on ALL write/checkpoint operations and Close returns ErrFenced.
	if err := dbA.CheckpointNow(ctx); !errors.Is(err, types.ErrFenced) {
		t.Fatalf("fenced dbA.CheckpointNow expected ErrFenced, got %v", err)
	}
	if _, err := dbA.Insert(ctx, "orders", []map[string]any{{"id": "after_fence", "owner": "A"}}, types.WriteOpts{Durability: types.DurabilitySync}); !errors.Is(err, types.ErrFenced) {
		t.Fatalf("fenced dbA.Insert expected ErrFenced, got %v", err)
	}
	if _, err := dbA.Tx(ctx, types.TxRequest{Ops: []types.TxOp{{Op: types.TxOpInsert, Table: "orders", Rows: []map[string]any{{"id": "after_fence_tx", "owner": "A"}}}}}); !errors.Is(err, types.ErrFenced) {
		t.Fatalf("fenced dbA.Tx expected ErrFenced, got %v", err)
	}
	if err := dbA.Close(ctx); !errors.Is(err, types.ErrFenced) {
		t.Fatalf("fenced dbA.Close expected ErrFenced, got %v", err)
	}

	// Instance B must still be healthy (not fenced) and close cleanly.
	if dbB.Stats().Fenced {
		t.Fatalf("authoritative Instance B should NOT be fenced!")
	}
	if err := dbB.Close(ctx); err != nil {
		t.Fatalf("dbB.Close failed: %v", err)
	}

	// Cold-boot Instance C -> verify Epoch=3 and 100% of Instance B's data is intact!
	dbC := newTestDB(t, tr)
	defer dbC.Close(ctx)
	if dbC.Stats().Epoch != 3 {
		t.Fatalf("expected dbC Epoch=3, got %d", dbC.Stats().Epoch)
	}
	resC, err := dbC.Query(ctx, types.QueryPlan{Table: "orders"})
	if err != nil {
		t.Fatalf("dbC query orders: %v", err)
	}
	gotC := make(map[string]string, len(resC.Rows))
	for _, r := range resC.Rows {
		gotC[r.ID] = r.Cols["owner"].Str
	}
	for id, wantOwner := range expectedB {
		if gotC[id] != wantOwner {
			t.Fatalf("Instance B row %q missing or corrupted on cold restart: got=%q want=%q", id, gotC[id], wantOwner)
		}
	}
}

// TestChaosSecondaryIndexConsistencyUnderConcurrentMutationsAndCrash races concurrent
// Updates (toggling indexed values A->B->C->A), Deletes, Inserts, Tx, and CheckpointNow,
// then verifies live AND post-crash that EVERY secondary index query returns the EXACT
// same row set as a full table scan (zero stale or duplicate index pointers!).
func TestChaosSecondaryIndexConsistencyUnderConcurrentMutationsAndCrash(t *testing.T) {
	ctx := context.Background()
	tr := newJitterTransport(4, 1*time.Millisecond)
	db := newTestDB(t, tr)

	if _, err := db.CreateTable(ctx, types.TableSchema{
		Name:   "products",
		Strict: true,
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColSerial, PrimaryKey: true},
			{Name: "sku", Type: types.ColString, Unique: true, NotNull: true},
			{Name: "category", Type: types.ColString, Index: true, NotNull: true},
			{Name: "price", Type: types.ColInt, Index: true, NotNull: true},
		},
	}); err != nil {
		t.Fatalf("create products: %v", err)
	}

	cats := []string{"A", "B", "C"}
	seed := make([]map[string]any, 40)
	for i := 0; i < 40; i++ {
		seed[i] = map[string]any{
			"sku":      fmt.Sprintf("SKU-INIT-%03d", i+1),
			"category": cats[i%3],
			"price":    int64(10 + (i%5)*10),
		}
	}
	if _, err := db.Insert(ctx, "products", seed, types.WriteOpts{Durability: types.DurabilitySync}); err != nil {
		t.Fatalf("seed products: %v", err)
	}

	var stop atomic.Bool
	var wg sync.WaitGroup
	var skuSeq atomic.Int64

	// 3 Update workers flipping category A->B->C->A, price, and SKU!
	for w := 0; w < 3; w++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(100 + wid)))
			for !stop.Load() {
				id := int64(rng.Intn(40) + 1)
				nextCat := cats[rng.Intn(len(cats))]
				nextPrice := int64(10 + rng.Intn(5)*10)
				patch := map[string]any{"category": nextCat, "price": nextPrice}
				if rng.Intn(4) == 0 {
					patch["sku"] = fmt.Sprintf("SKU-U-%d-%d", wid, skuSeq.Add(1))
				}
				_, _ = db.Update(ctx, "products",
					[]types.FilterCondition{{Column: "id", Op: types.OpEq, Value: types.IntValue(id)}},
					patch,
					types.WriteOpts{Durability: types.DurabilitySync},
				)
			}
		}(w)
	}

	// 1 Insert/Delete churn worker.
	wg.Add(1)
	go func() {
		defer wg.Done()
		var created []int64
		for !stop.Load() {
			n := skuSeq.Add(1)
			rows, err := db.Insert(ctx, "products", []map[string]any{{
				"sku":      fmt.Sprintf("SKU-DYN-%d", n),
				"category": cats[n%3],
				"price":    int64(10 + (n%5)*10),
			}}, types.WriteOpts{Durability: types.DurabilitySync})
			if err == nil && len(rows) == 1 {
				created = append(created, rows[0].Cols["id"].Int)
			}
			if len(created) > 8 {
				delID := created[0]
				created = created[1:]
				_, _ = db.Delete(ctx, "products",
					[]types.FilterCondition{{Column: "id", Op: types.OpEq, Value: types.IntValue(delID)}},
					types.WriteOpts{Durability: types.DurabilitySync},
				)
			}
		}
	}()

	// 2 Tx workers updating indexed columns + inserting/deleting atomically.
	for w := 0; w < 2; w++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(500 + wid)))
			for !stop.Load() {
				id := int64(rng.Intn(40) + 1)
				n := skuSeq.Add(1)
				_, _ = db.Tx(ctx, types.TxRequest{
					Ops: []types.TxOp{
						{
							Op:      types.TxOpUpdate,
							Table:   "products",
							Filters: []types.FilterCondition{{Column: "id", Op: types.OpEq, Value: types.IntValue(id)}},
							Patch:   map[string]any{"category": cats[rng.Intn(len(cats))], "price": int64(10 + rng.Intn(5)*10)},
						},
						{
							Op:    types.TxOpInsert,
							Table: "products",
							Rows: []map[string]any{{
								"sku":      fmt.Sprintf("SKU-TX-%d-%d", wid, n),
								"category": cats[n%3],
								"price":    int64(10 + (n%5)*10),
							}},
						},
					},
				})
			}
		}(w)
	}

	// Concurrent Checkpointer.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for !stop.Load() {
			_ = db.CheckpointNow(ctx)
			time.Sleep(8 * time.Millisecond)
		}
	}()

	time.Sleep(120 * time.Millisecond)
	stop.Store(true)
	wg.Wait()

	auditIndexes := func(stage string, target *DB) {
		t.Helper()
		full, err := target.Query(ctx, types.QueryPlan{Table: "products"})
		if err != nil {
			t.Fatalf("%s: full scan failed: %v", stage, err)
		}

		// 1. Check non-unique index equality (category = A, B, C) vs full scan.
		for _, cat := range cats {
			wantIDs := make([]string, 0)
			for _, r := range full.Rows {
				if r.Cols["category"].Str == cat {
					wantIDs = append(wantIDs, r.ID)
				}
			}
			sort.Strings(wantIDs)

			idxRes, err := target.Query(ctx, types.QueryPlan{
				Table:   "products",
				Filters: []types.FilterCondition{{Column: "category", Op: types.OpEq, Value: types.StringValue(cat)}},
			})
			if err != nil {
				t.Fatalf("%s: idx category=%s query failed: %v", stage, cat, err)
			}
			if idxRes.IndexUsed != "idx:category" {
				t.Fatalf("%s: expected idx:category, got %q", stage, idxRes.IndexUsed)
			}
			gotIDs := make([]string, len(idxRes.Rows))
			for i, r := range idxRes.Rows {
				gotIDs[i] = r.ID
				if r.Cols["category"].Str != cat {
					t.Fatalf("%s: STALE INDEX POINTER on category=%s returned row %s with category=%q",
						stage, cat, r.ID, r.Cols["category"].Str)
				}
			}
			sort.Strings(gotIDs)
			if strings.Join(gotIDs, ",") != strings.Join(wantIDs, ",") {
				t.Fatalf("%s: category=%s index mismatch! idx=%d full=%d", stage, cat, len(gotIDs), len(wantIDs))
			}
		}

		// 2. Check range index (price >= 30 and price < 30) vs full scan.
		var wantGte, wantLt []string
		for _, r := range full.Rows {
			if r.Cols["price"].Int >= 30 {
				wantGte = append(wantGte, r.ID)
			} else {
				wantLt = append(wantLt, r.ID)
			}
		}
		sort.Strings(wantGte)
		sort.Strings(wantLt)

		gteRes, err := target.Query(ctx, types.QueryPlan{
			Table:   "products",
			Filters: []types.FilterCondition{{Column: "price", Op: types.OpGte, Value: types.IntValue(30)}},
		})
		if err != nil || gteRes.IndexUsed != "idx_range:price" {
			t.Fatalf("%s: price>=30 query err=%v idx=%q", stage, err, gteRes.IndexUsed)
		}
		gotGte := make([]string, len(gteRes.Rows))
		for i, r := range gteRes.Rows {
			gotGte[i] = r.ID
		}
		sort.Strings(gotGte)
		if strings.Join(gotGte, ",") != strings.Join(wantGte, ",") {
			t.Fatalf("%s: price>=30 index mismatch! idx=%d full=%d", stage, len(gotGte), len(wantGte))
		}

		ltRes, err := target.Query(ctx, types.QueryPlan{
			Table:   "products",
			Filters: []types.FilterCondition{{Column: "price", Op: types.OpLt, Value: types.IntValue(30)}},
		})
		if err != nil || ltRes.IndexUsed != "idx_range:price" {
			t.Fatalf("%s: price<30 query err=%v idx=%q", stage, err, ltRes.IndexUsed)
		}
		gotLt := make([]string, len(ltRes.Rows))
		for i, r := range ltRes.Rows {
			gotLt[i] = r.ID
		}
		sort.Strings(gotLt)
		if strings.Join(gotLt, ",") != strings.Join(wantLt, ",") {
			t.Fatalf("%s: price<30 index mismatch! idx=%d full=%d", stage, len(gotLt), len(wantLt))
		}

		// 3. Check idx_order:price DESC returns exact full count with monotonic non-increasing prices and zero duplicates.
		ordRes, err := target.Query(ctx, types.QueryPlan{
			Table:   "products",
			OrderBy: []types.OrderSpec{{Column: "price", Desc: true}},
			Limit:   len(full.Rows) + 100,
		})
		if err != nil || ordRes.IndexUsed != "idx_order:price" {
			t.Fatalf("%s: idx_order:price query err=%v idx=%q", stage, err, ordRes.IndexUsed)
		}
		if len(ordRes.Rows) != len(full.Rows) {
			t.Fatalf("%s: idx_order:price count mismatch: idx=%d full=%d", stage, len(ordRes.Rows), len(full.Rows))
		}
		seen := make(map[string]bool, len(ordRes.Rows))
		for i, r := range ordRes.Rows {
			if seen[r.ID] {
				t.Fatalf("%s: DUPLICATE INDEX ENTRY for row %s in idx_order:price", stage, r.ID)
			}
			seen[r.ID] = true
			if i > 0 && ordRes.Rows[i-1].Cols["price"].Int < r.Cols["price"].Int {
				t.Fatalf("%s: idx_order:price out of DESC order at %d: %d < %d",
					stage, i, ordRes.Rows[i-1].Cols["price"].Int, r.Cols["price"].Int)
			}
		}

		// 4. Check UNIQUE index (sku) for every live row.
		for _, r := range full.Rows {
			sku := r.Cols["sku"].Str
			sRes, err := target.Query(ctx, types.QueryPlan{
				Table:   "products",
				Filters: []types.FilterCondition{{Column: "sku", Op: types.OpEq, Value: types.StringValue(sku)}},
			})
			if err != nil || sRes.IndexUsed != "idx:sku" || len(sRes.Rows) != 1 || sRes.Rows[0].ID != r.ID {
				t.Fatalf("%s: UNIQUE sku=%q lookup mismatch: err=%v idx=%q len=%d wantID=%s",
					stage, sku, err, sRes.IndexUsed, len(sRes.Rows), r.ID)
			}
		}
	}

	auditIndexes("live", db)

	// Hard crash WITHOUT Close() -> cold restart -> re-audit ALL secondary indexes!
	db.cancel()
	db.wg.Wait()

	db2 := newTestDB(t, tr)
	defer db2.Close(ctx)
	auditIndexes("post-crash", db2)
}
