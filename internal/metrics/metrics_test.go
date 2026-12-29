package metrics

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"tgdb/internal/storage"
	"tgdb/internal/transport"
	"tgdb/internal/types"
)

type stubEngine struct {
	types.Engine
	stats types.EngineStats
}

func (s *stubEngine) Stats() types.EngineStats { return s.stats }
func (s *stubEngine) Tx(ctx context.Context, req types.TxRequest) (types.TxResult, error) {
	return types.TxResult{}, nil
}
func (s *stubEngine) Rekey(ctx context.Context) error { return nil }

func TestCollectorPrometheusExposition(t *testing.T) {
	eng := &stubEngine{
		stats: types.EngineStats{
			Epoch:             7,
			CheckpointSeq:     42,
			SafeScanFrom:      1024,
			PendingOutbox:     3,
			PendingOutboxByte: 4096,
			PendingDeletes:    5,
			Fenced:            true,
			Tables: []types.TableStats{
				{Name: "users", RowCount: 150},
				{Name: "orders", RowCount: 320},
			},
			Bots: []types.BotStats{
				{BotID: 70001, Username: "tgdb_bot_1", Healthy: true, TotalRequests: 99, RateLimitHits: 2, Errors: 1},
				{BotID: 70002, Username: "tgdb_bot_2", Healthy: false, TotalRequests: 10, RateLimitHits: 5, Errors: 4},
			},
		},
	}

	tr := transport.NewMockTransport(1)
	store := storage.NewService(eng, tr)
	col := New(eng, store)

	// Record HTTP metrics concurrently to verify race safety.
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			col.RecordHTTP("GET", "/rest/v1", http.StatusOK, 12*time.Millisecond)
			col.RecordHTTP("POST", "/rest/v1", http.StatusBadRequest, 5*time.Millisecond)
			col.RecordHTTP("GET", "/storage/v1", http.StatusInternalServerError, 20*time.Millisecond)
		}()
	}
	wg.Wait()

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rr := httptest.NewRecorder()
	col.Handler().ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", rr.Code)
	}
	if ct := rr.Header().Get("Content-Type"); ct != prometheusContentType {
		t.Fatalf("unexpected Content-Type: %q", ct)
	}

	body := rr.Body.String()
	expectedLines := []string{
		"# TYPE tgdb_epoch gauge",
		"tgdb_epoch 7",
		"tgdb_checkpoint_seq 42",
		"tgdb_safe_scan_from 1024",
		"tgdb_fenced 1",
		"tgdb_outbox_items 3",
		"tgdb_outbox_bytes 4096",
		"tgdb_delete_queue_items 5",
		"tgdb_tables_total 2",
		`tgdb_table_rows{table="orders"} 320`,
		`tgdb_table_rows{table="users"} 150`,
		`tgdb_bot_healthy{bot_id="70001",username="tgdb_bot_1"} 1`,
		`tgdb_bot_healthy{bot_id="70002",username="tgdb_bot_2"} 0`,
		`tgdb_bot_requests_total{bot_id="70001",username="tgdb_bot_1"} 99`,
		`tgdb_bot_rate_limit_hits_total{bot_id="70001",username="tgdb_bot_1"} 2`,
		`tgdb_bot_errors_total{bot_id="70002",username="tgdb_bot_2"} 4`,
		"tgdb_blob_cache_hits_total 0",
		"tgdb_blob_cache_misses_total 0",
		"tgdb_blob_cache_bytes 0",
		"tgdb_blob_cache_entries 0",
		`tgdb_http_requests_total{method="GET",route="/rest/v1",status_class="2xx"} 10`,
		`tgdb_http_requests_total{method="POST",route="/rest/v1",status_class="4xx"} 10`,
		`tgdb_http_requests_total{method="GET",route="/storage/v1",status_class="5xx"} 10`,
		`tgdb_http_request_duration_ms_sum{method="GET",route="/rest/v1",status_class="2xx"} 120.000`,
		`tgdb_http_request_duration_ms_count{method="GET",route="/rest/v1",status_class="2xx"} 10`,
	}

	for _, want := range expectedLines {
		if !strings.Contains(body, want) {
			t.Errorf("missing expected metric line %q in output:\n%s", want, body)
		}
	}

	// Verify every non-empty, non-comment line follows "<metric>[{...}] <number>"
	for _, line := range strings.Split(strings.TrimSpace(body), "\n") {
		if line == "" || strings.HasPrefix(line, "# HELP ") || strings.HasPrefix(line, "# TYPE ") {
			continue
		}
		parts := strings.Split(line, " ")
		if len(parts) != 2 {
			t.Errorf("malformed prometheus metric line: %q", line)
		}
	}
}

func TestCollectorNilDependenciesSafe(t *testing.T) {
	col := New(nil, nil)
	col.RecordHTTP("get", "route\"with\\slash\nend", 201, 2*time.Millisecond)

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rr := httptest.NewRecorder()
	col.Handler().ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", rr.Code)
	}
	body := rr.Body.String()
	if !strings.Contains(body, "tgdb_fenced 0") {
		t.Fatalf("expected tgdb_fenced 0, got:\n%s", body)
	}
	if !strings.Contains(body, `route="route\"with\\slash\nend"`) {
		t.Fatalf("expected escaped label value, got:\n%s", body)
	}
}
