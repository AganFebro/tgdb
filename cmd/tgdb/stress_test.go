package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"tgdb/internal/transport"
)

func percentile(durs []time.Duration, pct float64) time.Duration {
	if len(durs) == 0 {
		return 0
	}
	cp := make([]time.Duration, len(durs))
	copy(cp, durs)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	idx := int(float64(len(cp)-1) * pct)
	return cp[idx]
}

func TestStress1200ItemsAndParallelExecution(t *testing.T) {
	tr := transport.NewMockTransport(5)
	keyRing := "k1:" + strings.Repeat("5a", 32)
	db1, ts1 := buildIntegrationStack(t, tr, keyRing)

	hc := &http.Client{
		Transport: &http.Transport{
			MaxIdleConns:        128,
			MaxIdleConnsPerHost: 128,
		},
		Timeout: 30 * time.Second,
	}

	doJSON := func(method, urlStr, key string, body any, extraHeaders map[string]string) (*http.Response, []byte) {
		var r io.Reader
		if body != nil {
			b, _ := json.Marshal(body)
			r = bytes.NewReader(b)
		}
		req, err := http.NewRequest(method, urlStr, r)
		if err != nil {
			t.Fatalf("new req: %v", err)
		}
		if key != "" {
			req.Header.Set("Authorization", "Bearer "+key)
		}
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		for k, v := range extraHeaders {
			req.Header.Set(k, v)
		}
		resp, err := hc.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, urlStr, err)
		}
		raw, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		return resp, raw
	}

	// 1. Create catalog, wallets, and orders tables.
	tables := []map[string]any{
		{
			"name":   "items",
			"strict": true,
			"acl":    map[string]bool{"public_read": true, "public_write": false},
			"columns": []map[string]any{
				{"name": "id", "type": "serial", "primary_key": true},
				{"name": "sku", "type": "string", "not_null": true, "unique": true},
				{"name": "category", "type": "string", "not_null": true, "index": true},
				{"name": "price_cents", "type": "int", "not_null": true, "index": true},
				{"name": "stock", "type": "int", "not_null": true},
			},
		},
		{
			"name":   "wallets",
			"strict": true,
			"acl":    map[string]bool{"public_read": false, "public_write": false},
			"columns": []map[string]any{
				{"name": "id", "type": "serial", "primary_key": true},
				{"name": "owner", "type": "string", "not_null": true, "unique": true},
				{"name": "balance_cents", "type": "int", "not_null": true},
			},
		},
		{
			"name":   "tx_orders",
			"strict": true,
			"acl":    map[string]bool{"public_read": false, "public_write": false},
			"columns": []map[string]any{
				{"name": "id", "type": "serial", "primary_key": true},
				{"name": "wallet_id", "type": "int", "not_null": true, "references": "wallets.id"},
				{"name": "item_id", "type": "int", "not_null": true, "references": "items.id"},
				{"name": "amount_cents", "type": "int", "not_null": true},
			},
		},
	}
	for _, tbl := range tables {
		resp, raw := doJSON(http.MethodPost, ts1.URL+"/admin/v1/tables", "svc_secret", tbl, nil)
		if resp.StatusCode != http.StatusCreated {
			t.Fatalf("create table %v failed (%d): %s", tbl["name"], resp.StatusCode, raw)
		}
	}

	// Seed 1 buyer wallet with $500.00 (50,000 cents).
	resp, raw := doJSON(http.MethodPost, ts1.URL+"/rest/v1/wallets", "svc_secret", map[string]any{
		"owner":         "stress_buyer",
		"balance_cents": 50000,
	}, nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("seed wallet failed (%d): %s", resp.StatusCode, raw)
	}

	// Upload a public blob into #_storage to benchmark RAM LRU cache + singleflight.
	resp, raw = doJSON(http.MethodPost, ts1.URL+"/storage/v1/bucket", "svc_secret", map[string]any{"name": "bench", "public": true}, nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create bucket failed (%d): %s", resp.StatusCode, raw)
	}
	blobPayload := bytes.Repeat([]byte("TGDB-CACHED-BLOB-"), 1024) // ~17 KB
	upReq, _ := http.NewRequest(http.MethodPost, ts1.URL+"/storage/v1/object/bench/asset.bin", bytes.NewReader(blobPayload))
	upReq.Header.Set("Authorization", "Bearer svc_secret")
	upReq.Header.Set("Content-Type", "application/octet-stream")
	upResp, err := hc.Do(upReq)
	if err != nil || (upResp.StatusCode != http.StatusOK && upResp.StatusCode != http.StatusCreated) {
		t.Fatalf("upload blob failed: err=%v resp=%v", err, upResp)
	}
	upResp.Body.Close()

	// 2. PARALLEL INSERT OF 1,200 ITEMS (12 concurrent workers × 100 items each in async mode!).
	const workers = 12
	const batchSize = 100
	const totalItems = workers * batchSize
	cats := []string{"hardware", "apparel", "merch", "digital"}

	tInsertStart := time.Now()
	var insWG sync.WaitGroup
	var insErr atomic.Value
	for w := 0; w < workers; w++ {
		insWG.Add(1)
		go func(workerID int) {
			defer insWG.Done()
			batch := make([]map[string]any, batchSize)
			for i := 0; i < batchSize; i++ {
				n := workerID*batchSize + i + 1
				batch[i] = map[string]any{
					"sku":         fmt.Sprintf("SKU-%05d", n),
					"category":    cats[n%len(cats)],
					"price_cents": 100 + (n%50)*100,
					"stock":       100,
				}
			}
			r, b := doJSON(http.MethodPost, ts1.URL+"/rest/v1/items", "svc_secret", batch, map[string]string{
				"X-TGDB-Durability": "async",
				"Prefer":            "return=minimal",
			})
			if r.StatusCode != http.StatusCreated {
				insErr.Store(fmt.Errorf("worker %d insert status=%d body=%s", workerID, r.StatusCode, b))
			}
		}(w)
	}
	insWG.Wait()
	if v := insErr.Load(); v != nil {
		t.Fatal(v)
	}
	insertDur := time.Since(tInsertStart)

	// Verify exact count = 1,200 AND numeric PK reverse order (1200, 1199, 1198)!
	resp, raw = doJSON(http.MethodGet, ts1.URL+"/rest/v1/items?order=id.desc&limit=3", "anon_public", nil, map[string]string{
		"Prefer": "count=exact",
	})
	if resp.StatusCode != http.StatusOK || resp.Header.Get("X-Total-Count") != "1200" {
		t.Fatalf("expected 1200 items, status=%d X-Total-Count=%q", resp.StatusCode, resp.Header.Get("X-Total-Count"))
	}
	var top3 []map[string]any
	_ = json.Unmarshal(raw, &top3)
	if len(top3) != 3 || int(top3[0]["id"].(float64)) != 1200 || int(top3[1]["id"].(float64)) != 1199 {
		t.Fatalf("expected numeric PK desc 1200, 1199, got %+v", top3)
	}

	// 3. PARALLEL MIXED EXECUTION:
	// - 30 concurrent readers (600 total queries)
	// - 20 concurrent atomic /rest/v1/tx buyers racing on item #1 (40 total tx attempts, 200 cents each)
	// - 10 concurrent blob readers (100 total downloads hitting RAM LRU + singleflight)
	var readMu, txMu, blobMu sync.Mutex
	var readDurs, txDurs, blobDurs []time.Duration
	var txCommitted, txConflicts atomic.Int64
	var mixedWG sync.WaitGroup

	// 30 concurrent readers
	for r := 0; r < 30; r++ {
		mixedWG.Add(1)
		go func(id int) {
			defer mixedWG.Done()
			urls := []string{
				ts1.URL + "/rest/v1/items?order=id.desc&limit=20",
				ts1.URL + "/rest/v1/items?category=eq.hardware&limit=25",
				ts1.URL + "/rest/v1/items?price_cents=gte.2500&order=price_cents.desc&limit=20",
			}
			for j := 0; j < 20; j++ {
				u := urls[(id+j)%len(urls)]
				t0 := time.Now()
				resp, _ := doJSON(http.MethodGet, u, "anon_public", nil, nil)
				d := time.Since(t0)
				if resp.StatusCode != http.StatusOK {
					t.Errorf("read %s failed: %d", u, resp.StatusCode)
				}
				readMu.Lock()
				readDurs = append(readDurs, d)
				readMu.Unlock()
			}
		}(r)
	}

	// 20 concurrent atomic /rest/v1/tx buyers (each runs 2 purchases = 40 racing atomic checkouts on item #1!)
	for b := 0; b < 20; b++ {
		mixedWG.Add(1)
		go func() {
			defer mixedWG.Done()
			for k := 0; k < 2; k++ {
				t0 := time.Now()
				txReq := map[string]any{
					"ops": []map[string]any{
						{
							"op":           "update",
							"table":        "wallets",
							"filters":      []map[string]any{{"column": "id", "op": "eq", "value": 1}, {"column": "balance_cents", "op": "gte", "value": 200}},
							"inc":          map[string]int64{"balance_cents": -200},
							"min_affected": 1,
						},
						{
							"op":           "update",
							"table":        "items",
							"filters":      []map[string]any{{"column": "id", "op": "eq", "value": 1}, {"column": "stock", "op": "gte", "value": 1}},
							"inc":          map[string]int64{"stock": -1},
							"min_affected": 1,
						},
						{
							"op":    "insert",
							"table": "tx_orders",
							"rows":  []map[string]any{{"wallet_id": 1, "item_id": 1, "amount_cents": 200}},
						},
					},
				}
				resp, _ := doJSON(http.MethodPost, ts1.URL+"/rest/v1/tx", "svc_secret", txReq, nil)
				d := time.Since(t0)
				switch resp.StatusCode {
				case http.StatusOK:
					txCommitted.Add(1)
				case http.StatusConflict:
					// Expected when two goroutines race for the same pending row lock!
					txConflicts.Add(1)
				default:
					t.Errorf("unexpected tx status %d", resp.StatusCode)
				}
				txMu.Lock()
				txDurs = append(txDurs, d)
				txMu.Unlock()
			}
		}()
	}

	// 10 concurrent blob readers (100 downloads)
	for g := 0; g < 10; g++ {
		mixedWG.Add(1)
		go func() {
			defer mixedWG.Done()
			for j := 0; j < 10; j++ {
				t0 := time.Now()
				resp, data := doJSON(http.MethodGet, ts1.URL+"/storage/v1/object/bench/asset.bin", "", nil, nil)
				d := time.Since(t0)
				if resp.StatusCode != http.StatusOK || !bytes.Equal(data, blobPayload) {
					t.Errorf("blob download mismatch: status=%d len=%d", resp.StatusCode, len(data))
				}
				blobMu.Lock()
				blobDurs = append(blobDurs, d)
				blobMu.Unlock()
			}
		}()
	}

	mixedWG.Wait()

	// Verify strict ACID conservation across wallets, items, and tx_orders!
	committed := txCommitted.Load()
	if committed == 0 {
		t.Fatal("expected >0 committed concurrent atomic transactions")
	}

	// 4. Encrypted Cold Restart Recovery of all 1,200 items + exact ACID state!
	ts1.Close()
	if err := db1.Close(context.Background()); err != nil {
		t.Fatalf("db1.Close: %v", err)
	}

	tBoot := time.Now()
	db2, ts2 := buildIntegrationStack(t, tr, keyRing)
	bootDur := time.Since(tBoot)
	defer func() {
		ts2.Close()
		_ = db2.Close(context.Background())
	}()

	resp, _ = doJSON(http.MethodGet, ts2.URL+"/rest/v1/items?limit=1", "anon_public", nil, map[string]string{"Prefer": "count=exact"})
	if resp.Header.Get("X-Total-Count") != "1200" {
		t.Fatalf("expected 1200 recovered items after encrypted cold restart, got %q", resp.Header.Get("X-Total-Count"))
	}

	_, wRaw := doJSON(http.MethodGet, ts2.URL+"/rest/v1/wallets?id=eq.1", "svc_secret", nil, nil)
	_, iRaw := doJSON(http.MethodGet, ts2.URL+"/rest/v1/items?id=eq.1", "anon_public", nil, nil)
	oResp, _ := doJSON(http.MethodGet, ts2.URL+"/rest/v1/tx_orders?limit=1", "svc_secret", nil, map[string]string{"Prefer": "count=exact"})

	var wRows, iRows []map[string]any
	_ = json.Unmarshal(wRaw, &wRows)
	_ = json.Unmarshal(iRaw, &iRows)
	gotBalance := int64(wRows[0]["balance_cents"].(float64))
	gotStock := int64(iRows[0]["stock"].(float64))
	wantBalance := 50000 - committed*200
	wantStock := 100 - committed

	if gotBalance != wantBalance || gotStock != wantStock || oResp.Header.Get("X-Total-Count") != fmt.Sprintf("%d", committed) {
		t.Fatalf("ACID invariant broken after restart! committed=%d balance=%d(want %d) stock=%d(want %d) orders=%s",
			committed, gotBalance, wantBalance, gotStock, wantStock, oResp.Header.Get("X-Total-Count"))
	}

	t.Logf("=== TGDB 1,200-ITEM PARALLEL STRESS SUMMARY (Encrypted, 5 Bots, -race) ===")
	t.Logf("Parallel Insert (1,200 items, 12 workers): total=%v (%.0f rows/sec)", insertDur, float64(totalItems)/insertDur.Seconds())
	t.Logf("Parallel Reads  (600 queries, 30 workers): p50=%v p95=%v p99=%v", percentile(readDurs, 0.50), percentile(readDurs, 0.95), percentile(readDurs, 0.99))
	t.Logf("Parallel Tx     (40 racing, committed=%d conflicts=%d): p50=%v p95=%v", committed, txConflicts.Load(), percentile(txDurs, 0.50), percentile(txDurs, 0.95))
	t.Logf("Parallel Blobs  (100 downloads, RAM LRU): p50=%v p95=%v p99=%v", percentile(blobDurs, 0.50), percentile(blobDurs, 0.95), percentile(blobDurs, 0.99))
	t.Logf("Encrypted Cold Restart (1,200 items): %v", bootDur)
}
