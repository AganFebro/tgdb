package api

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"tgdb/internal/auth"
	"tgdb/internal/realtime"
	"tgdb/internal/schema"
	"tgdb/internal/storage"
	"tgdb/internal/transport"
	"tgdb/internal/types"
)

// mockEngine is a lightweight in-memory types.Engine used for API unit tests.
type mockEngine struct {
	mu             sync.RWMutex
	schemas        map[string]*types.TableSchema
	rows           map[string]map[string]types.RowRecord
	seqs           map[string]int64
	subs           map[string]map[chan types.ChangeEvent]struct{}
	storageTopicID int64
	checkpointSeq  uint64
	lastWriteOpts  types.WriteOpts
	tr             transport.Transport
}

func newMockEngine(tr transport.Transport, storageTopicID int64) *mockEngine {
	return &mockEngine{
		schemas:        make(map[string]*types.TableSchema),
		rows:           make(map[string]map[string]types.RowRecord),
		seqs:           make(map[string]int64),
		subs:           make(map[string]map[chan types.ChangeEvent]struct{}),
		storageTopicID: storageTopicID,
		tr:             tr,
	}
}

func (m *mockEngine) Open(ctx context.Context) error  { return nil }
func (m *mockEngine) Close(ctx context.Context) error { return nil }
func (m *mockEngine) StorageTopicID() int64           { return m.storageTopicID }

func (m *mockEngine) CreateTable(ctx context.Context, s types.TableSchema) (*types.TableSchema, error) {
	if err := schema.ValidateTableSchema(&s); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.schemas[s.Name]; exists {
		return nil, types.ErrTableExists
	}
	cp := s.Clone()
	cp.Version = 1
	cp.CreatedAt = time.Now().UnixMilli()
	cp.UpdatedAt = cp.CreatedAt
	m.schemas[s.Name] = cp
	m.rows[s.Name] = make(map[string]types.RowRecord)
	return cp.Clone(), nil
}

func (m *mockEngine) AlterTable(ctx context.Context, table string, patch types.SchemaPatch) (*types.TableSchema, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur, ok := m.schemas[table]
	if !ok {
		return nil, types.ErrTableNotFound
	}
	next, err := schema.ApplySchemaPatch(cur, patch)
	if err != nil {
		return nil, err
	}
	next.UpdatedAt = time.Now().UnixMilli()
	m.schemas[table] = next
	return next.Clone(), nil
}

func (m *mockEngine) DropTable(ctx context.Context, table string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.schemas[table]; !ok {
		return types.ErrTableNotFound
	}
	delete(m.schemas, table)
	delete(m.rows, table)
	return nil
}

func (m *mockEngine) GetTable(name string) (*types.TableSchema, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	sc, ok := m.schemas[name]
	if !ok {
		return nil, types.ErrTableNotFound
	}
	return sc.Clone(), nil
}

func (m *mockEngine) ListTables() []*types.TableSchema {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*types.TableSchema, 0, len(m.schemas))
	for _, sc := range m.schemas {
		out = append(out, sc.Clone())
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (m *mockEngine) Query(ctx context.Context, q types.QueryPlan) (types.QueryResult, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	tblRows, ok := m.rows[q.Table]
	if !ok {
		return types.QueryResult{}, types.ErrTableNotFound
	}
	matched := make([]types.RowRecord, 0, len(tblRows))
	for _, rec := range tblRows {
		if matchesFilters(rec, q.Filters) {
			matched = append(matched, rec)
		}
	}
	sort.Slice(matched, func(i, j int) bool {
		for _, o := range q.OrderBy {
			cmp := types.CompareValue(matched[i].Cols[o.Column], matched[j].Cols[o.Column])
			if cmp != 0 {
				if o.Desc {
					return cmp > 0
				}
				return cmp < 0
			}
		}
		return matched[i].ID < matched[j].ID
	})
	total := len(matched)
	if q.Offset > 0 {
		if q.Offset >= len(matched) {
			matched = nil
		} else {
			matched = matched[q.Offset:]
		}
	}
	if q.Limit > 0 && len(matched) > q.Limit {
		matched = matched[:q.Limit]
	}
	return types.QueryResult{Rows: matched, TotalCount: total}, nil
}

func (m *mockEngine) Insert(ctx context.Context, table string, rows []map[string]any, opts types.WriteOpts) ([]types.RowRecord, error) {
	m.mu.Lock()
	m.lastWriteOpts = opts
	sc, ok := m.schemas[table]
	if !ok {
		m.mu.Unlock()
		return nil, types.ErrTableNotFound
	}
	now := time.Now()
	inserted := make([]types.RowRecord, 0, len(rows))
	var events []types.ChangeEvent
	for _, input := range rows {
		pk, cols, err := schema.PrepareInsertRow(sc, input, now, func() int64 {
			m.seqs[table]++
			return m.seqs[table]
		})
		if err != nil {
			m.mu.Unlock()
			return nil, err
		}
		if _, exists := m.rows[table][pk]; exists {
			m.mu.Unlock()
			return nil, types.ErrConflict
		}
		rec := types.RowRecord{
			ID:        pk,
			Ver:       1,
			SchemaVer: sc.Version,
			CreatedAt: now.UnixMilli(),
			UpdatedAt: now.UnixMilli(),
			Cols:      cols,
		}
		m.rows[table][pk] = rec
		inserted = append(inserted, rec)
		events = append(events, types.ChangeEvent{
			Op:        types.OpInsert,
			Table:     table,
			ID:        pk,
			Version:   rec.Ver,
			Timestamp: now.UnixMilli(),
			Record:    rec.ToPublicMap(nil),
		})
	}
	m.mu.Unlock()
	for _, ev := range events {
		m.publish(ev)
	}
	return inserted, nil
}

func (m *mockEngine) Update(ctx context.Context, table string, filters []types.FilterCondition, patch map[string]any, opts types.WriteOpts) ([]types.RowRecord, error) {
	m.mu.Lock()
	m.lastWriteOpts = opts
	sc, ok := m.schemas[table]
	if !ok {
		m.mu.Unlock()
		return nil, types.ErrTableNotFound
	}
	updated := make([]types.RowRecord, 0)
	var events []types.ChangeEvent
	for pk, rec := range m.rows[table] {
		if !matchesFilters(rec, filters) {
			continue
		}
		if opts.ExpectedVersion != nil && rec.Ver != *opts.ExpectedVersion {
			m.mu.Unlock()
			return nil, types.ErrConflict
		}
		oldMap := rec.ToPublicMap(nil)
		nextCols, err := schema.PrepareUpdateRow(sc, rec.Cols, patch)
		if err != nil {
			m.mu.Unlock()
			return nil, err
		}
		rec.Cols = nextCols
		rec.Ver++
		rec.UpdatedAt = time.Now().UnixMilli()
		m.rows[table][pk] = rec
		updated = append(updated, rec)
		events = append(events, types.ChangeEvent{
			Op:        types.OpUpdate,
			Table:     table,
			ID:        pk,
			Version:   rec.Ver,
			Timestamp: rec.UpdatedAt,
			Record:    rec.ToPublicMap(nil),
			OldRecord: oldMap,
		})
	}
	m.mu.Unlock()
	for _, ev := range events {
		m.publish(ev)
	}
	return updated, nil
}

func (m *mockEngine) Delete(ctx context.Context, table string, filters []types.FilterCondition, opts types.WriteOpts) ([]types.RowRecord, error) {
	m.mu.Lock()
	m.lastWriteOpts = opts
	if _, ok := m.schemas[table]; !ok {
		m.mu.Unlock()
		return nil, types.ErrTableNotFound
	}
	deleted := make([]types.RowRecord, 0)
	var events []types.ChangeEvent
	for pk, rec := range m.rows[table] {
		if !matchesFilters(rec, filters) {
			continue
		}
		delete(m.rows[table], pk)
		deleted = append(deleted, rec)
		events = append(events, types.ChangeEvent{
			Op:        types.OpDelete,
			Table:     table,
			ID:        pk,
			Version:   rec.Ver,
			Timestamp: time.Now().UnixMilli(),
			OldRecord: rec.ToPublicMap(nil),
		})
	}
	m.mu.Unlock()
	for _, ev := range events {
		m.publish(ev)
	}
	return deleted, nil
}

func (m *mockEngine) Subscribe(table string) (<-chan types.ChangeEvent, func()) {
	ch := make(chan types.ChangeEvent, 32)
	m.mu.Lock()
	if m.subs[table] == nil {
		m.subs[table] = make(map[chan types.ChangeEvent]struct{})
	}
	m.subs[table][ch] = struct{}{}
	m.mu.Unlock()
	var once sync.Once
	return ch, func() {
		once.Do(func() {
			m.mu.Lock()
			delete(m.subs[table], ch)
			m.mu.Unlock()
		})
	}
}

func (m *mockEngine) publish(ev types.ChangeEvent) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for ch := range m.subs[ev.Table] {
		select {
		case ch <- ev:
		default:
		}
	}
	if ev.Table != "*" {
		for ch := range m.subs["*"] {
			select {
			case ch <- ev:
			default:
			}
		}
	}
}

func (m *mockEngine) CheckpointNow(ctx context.Context) error {
	m.mu.Lock()
	m.checkpointSeq++
	m.mu.Unlock()
	return nil
}

func (m *mockEngine) Stats() types.EngineStats {
	m.mu.RLock()
	defer m.mu.RUnlock()
	tables := make([]types.TableStats, 0, len(m.schemas))
	for name, sc := range m.schemas {
		tables = append(tables, types.TableStats{
			Name:     name,
			RowCount: len(m.rows[name]),
			Version:  sc.Version,
		})
	}
	return types.EngineStats{
		Epoch:         1,
		CheckpointSeq: m.checkpointSeq,
		Tables:        tables,
		Bots:          m.tr.BotStats(),
		TransportName: m.tr.Name(),
		MaxBlobBytes:  m.tr.MaxBlobBytes(),
	}
}

func matchesFilters(rec types.RowRecord, filters []types.FilterCondition) bool {
	for _, f := range filters {
		v := rec.Cols[f.Column]
		switch f.Op {
		case types.OpEq:
			if types.CompareValue(v, f.Value) != 0 {
				return false
			}
		case types.OpNeq:
			if types.CompareValue(v, f.Value) == 0 {
				return false
			}
		case types.OpGt:
			if types.CompareValue(v, f.Value) <= 0 {
				return false
			}
		case types.OpGte:
			if types.CompareValue(v, f.Value) < 0 {
				return false
			}
		case types.OpLt:
			if types.CompareValue(v, f.Value) >= 0 {
				return false
			}
		case types.OpLte:
			if types.CompareValue(v, f.Value) > 0 {
				return false
			}
		case types.OpIs:
			if types.CompareValue(v, f.Value) != 0 {
				return false
			}
		case types.OpIn:
			found := false
			for _, candidate := range f.Values {
				if types.CompareValue(v, candidate) == 0 {
					found = true
					break
				}
			}
			if !found {
				return false
			}
		case types.OpLike:
			pat := strings.ReplaceAll(f.Value.Str, "%", "")
			if !strings.Contains(v.Str, pat) {
				return false
			}
		case types.OpILike:
			pat := strings.ToLower(strings.ReplaceAll(f.Value.Str, "%", ""))
			if !strings.Contains(strings.ToLower(v.Str), pat) {
				return false
			}
		}
	}
	return true
}

func newTestAPI(t *testing.T) (*Server, *mockEngine, *transport.MockTransport) {
	t.Helper()
	tr := transport.NewMockTransport(2)
	topicID, err := tr.CreateTopic(context.Background(), "#_storage")
	if err != nil {
		t.Fatalf("CreateTopic failed: %v", err)
	}
	eng := newMockEngine(tr, topicID)
	store := storage.NewService(eng, tr)
	hub := realtime.NewHub(eng)
	hub.PingInterval = 50 * time.Millisecond
	authn := auth.New(auth.Config{
		ServiceKey: "test-service-key",
		AnonKey:    "test-anon-key",
	})
	studioStub := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("STUDIO:" + r.URL.Path))
	})
	srv := NewServer(eng, tr, store, hub, authn, studioStub)
	return srv, eng, tr
}

func TestHealthCORSAndStudioMount(t *testing.T) {
	srv, _, _ := newTestAPI(t)

	// Health (unauthenticated)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/health", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if rec.Header().Get("Access-Control-Allow-Origin") != "*" {
		t.Fatal("missing CORS allow-origin header")
	}
	var h map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &h)
	if h["status"] != "ok" || h["transport"] != "mock" {
		t.Fatalf("unexpected health body: %v", h)
	}

	// Preflight OPTIONS
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodOptions, "/rest/v1/users", nil))
	if rec.Code != http.StatusNoContent {
		t.Fatalf("expected 204 for OPTIONS, got %d", rec.Code)
	}

	// Root redirect to /studio/
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusFound || rec.Header().Get("Location") != "/studio/" {
		t.Fatalf("expected redirect to /studio/, got %d loc=%q", rec.Code, rec.Header().Get("Location"))
	}

	// Studio mounted at /studio/
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/studio/app.js", nil))
	if rec.Code != http.StatusOK || rec.Body.String() != "STUDIO:/app.js" {
		t.Fatalf("unexpected studio response: %d %q", rec.Code, rec.Body.String())
	}
}

func TestAdminEndpointsAndAuth(t *testing.T) {
	srv, _, _ := newTestAPI(t)

	// Anon forbidden on admin
	req := httptest.NewRequest(http.MethodGet, "/admin/v1/tables", nil)
	req.Header.Set("apikey", "test-anon-key")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for anon on admin, got %d", rec.Code)
	}

	// Missing auth -> 401
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/v1/tables", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without key, got %d", rec.Code)
	}

	// Create table
	createBody := `{
		"name":"users",
		"strict":true,
		"acl":{"public_read":true,"public_write":false},
		"columns":[
			{"name":"id","type":"serial","primary_key":true},
			{"name":"name","type":"string","not_null":true},
			{"name":"age","type":"int"},
			{"name":"big_id","type":"int"}
		]
	}`
	req = httptest.NewRequest(http.MethodPost, "/admin/v1/tables", strings.NewReader(createBody))
	req.Header.Set("Authorization", "Bearer test-service-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("expected 201 create table, got %d: %s", rec.Code, rec.Body.String())
	}

	// Alter table
	req = httptest.NewRequest(http.MethodPatch, "/admin/v1/tables/users", strings.NewReader(`{"add_columns":[{"name":"role","type":"string","default":"member"}]}`))
	req.Header.Set("apikey", "test-service-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 alter table, got %d: %s", rec.Code, rec.Body.String())
	}

	// Checkpoint & Stats
	req = httptest.NewRequest(http.MethodPost, "/admin/v1/checkpoint", nil)
	req.Header.Set("apikey", "test-service-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 checkpoint, got %d", rec.Code)
	}

	req = httptest.NewRequest(http.MethodGet, "/admin/v1/stats", nil)
	req.Header.Set("apikey", "test-service-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 stats, got %d", rec.Code)
	}
	var stats types.EngineStats
	if err := json.Unmarshal(rec.Body.Bytes(), &stats); err != nil {
		t.Fatalf("unmarshal stats: %v", err)
	}
	if stats.CheckpointSeq != 1 || len(stats.Bots) != 2 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
}

func TestRestCRUDFiltersOptimisticLockAndACL(t *testing.T) {
	srv, eng, _ := newTestAPI(t)

	// Create table with public_read=true, public_write=false
	_, err := eng.CreateTable(context.Background(), types.TableSchema{
		Name:   "users",
		Strict: true,
		ACL:    types.TableACL{PublicRead: true, PublicWrite: false},
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColSerial, PrimaryKey: true},
			{Name: "name", Type: types.ColString, NotNull: true},
			{Name: "age", Type: types.ColInt},
			{Name: "big", Type: types.ColInt},
		},
	})
	if err != nil {
		t.Fatalf("CreateTable: %v", err)
	}

	// Anon insert should be 403
	req := httptest.NewRequest(http.MethodPost, "/rest/v1/users", strings.NewReader(`{"name":"anon"}`))
	req.Header.Set("apikey", "test-anon-key")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for anon write, got %d", rec.Code)
	}

	// Service bulk insert with 64-bit integer precision + async durability
	bulkJSON := `[
		{"name":"Alice","age":30,"big":9007199254740993},
		{"name":"Bob","age":20,"big":10},
		{"name":"Charlie","age":40}
	]`
	req = httptest.NewRequest(http.MethodPost, "/rest/v1/users", strings.NewReader(bulkJSON))
	req.Header.Set("Authorization", "Bearer test-service-key")
	req.Header.Set("X-TGDB-Durability", "async")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("expected 201 bulk insert, got %d: %s", rec.Code, rec.Body.String())
	}
	if eng.lastWriteOpts.Durability != types.DurabilityAsync {
		t.Fatalf("expected DurabilityAsync, got %v", eng.lastWriteOpts.Durability)
	}
	if !strings.Contains(rec.Body.String(), "9007199254740993") {
		t.Fatalf("lost 64-bit int precision in response: %s", rec.Body.String())
	}

	// Single insert with Prefer: return=minimal
	req = httptest.NewRequest(http.MethodPost, "/rest/v1/users", strings.NewReader(`{"name":"Dana","age":25}`))
	req.Header.Set("apikey", "test-service-key")
	req.Header.Set("Prefer", "return=minimal")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated || rec.Body.Len() != 0 {
		t.Fatalf("expected 201 empty body for return=minimal, got %d %q", rec.Code, rec.Body.String())
	}

	// Anon SELECT with PostgREST filters, order, limit, select, count
	req = httptest.NewRequest(http.MethodGet, "/rest/v1/users?age=gte.25&name=in.(Alice,Charlie,Dana)&select=name,age&order=age.desc&limit=2&count=exact", nil)
	req.Header.Set("apikey", "test-anon-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 select, got %d: %s", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("X-Total-Count") != "3" {
		t.Fatalf("expected X-Total-Count=3, got %q", rec.Header().Get("X-Total-Count"))
	}
	var rows []map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &rows)
	if len(rows) != 2 || rows[0]["name"] != "Charlie" || rows[1]["name"] != "Alice" {
		t.Fatalf("unexpected select rows: %+v", rows)
	}

	// is.null filter
	req = httptest.NewRequest(http.MethodGet, "/rest/v1/users?big=is.null", nil)
	req.Header.Set("apikey", "test-anon-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Header().Get("X-Total-Count") != "2" {
		t.Fatalf("expected 2 rows with big=is.null, got code=%d count=%s", rec.Code, rec.Header().Get("X-Total-Count"))
	}

	// PATCH without filter rejected (safety guard)
	req = httptest.NewRequest(http.MethodPatch, "/rest/v1/users", strings.NewReader(`{"age":99}`))
	req.Header.Set("apikey", "test-service-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on unfiltered PATCH, got %d", rec.Code)
	}

	// PATCH with wrong If-Match version -> 409 Conflict
	req = httptest.NewRequest(http.MethodPatch, "/rest/v1/users?name=eq.Alice", strings.NewReader(`{"age":31}`))
	req.Header.Set("apikey", "test-service-key")
	req.Header.Set("If-Match", `"99"`)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusConflict {
		t.Fatalf("expected 409 on version mismatch, got %d: %s", rec.Code, rec.Body.String())
	}

	// PATCH with correct X-TGDB-Version -> 200 OK
	req = httptest.NewRequest(http.MethodPatch, "/rest/v1/users?name=eq.Alice", strings.NewReader(`{"age":31}`))
	req.Header.Set("apikey", "test-service-key")
	req.Header.Set("X-TGDB-Version", "1")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on matching version PATCH, got %d: %s", rec.Code, rec.Body.String())
	}

	// DELETE without filter rejected
	req = httptest.NewRequest(http.MethodDelete, "/rest/v1/users", nil)
	req.Header.Set("apikey", "test-service-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on unfiltered DELETE, got %d", rec.Code)
	}

	// DELETE with filter and return=minimal -> 204
	req = httptest.NewRequest(http.MethodDelete, "/rest/v1/users?name=eq.Bob", nil)
	req.Header.Set("apikey", "test-service-key")
	req.Header.Set("Prefer", "return=minimal")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("expected 204 on minimal DELETE, got %d", rec.Code)
	}
}

func TestStorageEndpoints(t *testing.T) {
	srv, _, _ := newTestAPI(t)

	// Create public and private buckets
	for _, body := range []string{`{"name":"public-assets","public":true}`, `{"name":"private-docs","public":false}`} {
		req := httptest.NewRequest(http.MethodPost, "/storage/v1/bucket", strings.NewReader(body))
		req.Header.Set("apikey", "test-service-key")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusCreated {
			t.Fatalf("create bucket failed: %d %s", rec.Code, rec.Body.String())
		}
	}

	// Raw upload to public bucket
	req := httptest.NewRequest(http.MethodPost, "/storage/v1/object/public-assets/hello/readme.txt", strings.NewReader("public hello"))
	req.Header.Set("apikey", "test-service-key")
	req.Header.Set("Content-Type", "text/plain")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("raw upload failed: %d %s", rec.Code, rec.Body.String())
	}

	// Unauthenticated download of public object succeeds
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/storage/v1/object/public-assets/hello/readme.txt", nil))
	if rec.Code != http.StatusOK || rec.Body.String() != "public hello" || rec.Header().Get("Content-Type") != "text/plain" {
		t.Fatalf("public download failed: %d ct=%q body=%q", rec.Code, rec.Header().Get("Content-Type"), rec.Body.String())
	}

	// Multipart upload to private bucket
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	fw, _ := mw.CreateFormFile("file", "secret.txt")
	_, _ = io.WriteString(fw, "top secret")
	_ = mw.Close()

	req = httptest.NewRequest(http.MethodPut, "/storage/v1/object/private-docs/dir/secret.txt", &buf)
	req.Header.Set("apikey", "test-service-key")
	req.Header.Set("Content-Type", mw.FormDataContentType())
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("multipart upload failed: %d %s", rec.Code, rec.Body.String())
	}

	// Unauthenticated download of private object -> 401
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/storage/v1/object/private-docs/dir/secret.txt", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for unauth private download, got %d", rec.Code)
	}

	// Authenticated download of private object -> 200
	req = httptest.NewRequest(http.MethodGet, "/storage/v1/object/private-docs/dir/secret.txt", nil)
	req.Header.Set("apikey", "test-anon-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Body.String() != "top secret" {
		t.Fatalf("auth private download failed: %d %q", rec.Code, rec.Body.String())
	}

	// List objects with prefix
	req = httptest.NewRequest(http.MethodGet, "/storage/v1/object/list/public-assets?prefix=hello/", nil)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("list objects failed: %d %s", rec.Code, rec.Body.String())
	}
	var objs []types.StorageObject
	_ = json.Unmarshal(rec.Body.Bytes(), &objs)
	if len(objs) != 1 || objs[0].Path != "hello/readme.txt" {
		t.Fatalf("unexpected listed objects: %+v", objs)
	}

	// DELETE object
	req = httptest.NewRequest(http.MethodDelete, "/storage/v1/object/public-assets/hello/readme.txt", nil)
	req.Header.Set("apikey", "test-service-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("delete object failed: %d %s", rec.Code, rec.Body.String())
	}

	// List & delete bucket
	req = httptest.NewRequest(http.MethodGet, "/storage/v1/bucket", nil)
	req.Header.Set("apikey", "test-anon-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("list buckets failed: %d %s", rec.Code, rec.Body.String())
	}
	req = httptest.NewRequest(http.MethodDelete, "/storage/v1/bucket/private-docs", nil)
	req.Header.Set("apikey", "test-service-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("delete bucket failed: %d %s", rec.Code, rec.Body.String())
	}
}

func TestMapErrorStatuses(t *testing.T) {
	cases := []struct {
		err        error
		wantStatus int
	}{
		{types.ErrValidation, http.StatusBadRequest},
		{types.ErrUnauthorized, http.StatusUnauthorized},
		{types.ErrForbidden, http.StatusForbidden},
		{types.ErrNotFound, http.StatusNotFound},
		{types.ErrTableNotFound, http.StatusNotFound},
		{types.ErrConflict, http.StatusConflict},
		{types.ErrTableExists, http.StatusConflict},
		{types.ErrForeignKey, http.StatusConflict},
		{types.ErrEpochMismatch, http.StatusConflict},
		{types.ErrCheckpointPinClobbered, http.StatusConflict},
		{types.ErrPayloadTooLarge, http.StatusRequestEntityTooLarge},
		{types.ErrRateLimited, http.StatusTooManyRequests},
		{io.ErrUnexpectedEOF, http.StatusInternalServerError},
	}
	for _, tc := range cases {
		got, _ := mapError(tc.err)
		if got != tc.wantStatus {
			t.Fatalf("mapError(%v) = %d, want %d", tc.err, got, tc.wantStatus)
		}
	}
}

func TestRealtimeEndpoints(t *testing.T) {
	srv, eng, _ := newTestAPI(t)
	_, _ = eng.CreateTable(context.Background(), types.TableSchema{
		Name:   "events",
		Strict: true,
		ACL:    types.TableACL{PublicRead: true},
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColSerial, PrimaryKey: true},
			{Name: "msg", Type: types.ColString},
		},
	})

	ts := httptest.NewServer(srv)
	defer ts.Close()

	// Unauthenticated SSE -> 401
	resp, err := http.Get(ts.URL + "/realtime/v1/sse?table=events")
	if err != nil {
		t.Fatalf("SSE unauth req failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 for unauth SSE, got %d", resp.StatusCode)
	}

	// Authenticated SSE via ?apikey=
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/realtime/v1/sse?table=events&apikey=test-anon-key", nil)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("SSE auth req failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 SSE, got %d", resp.StatusCode)
	}
	scanner := bufio.NewScanner(resp.Body)
	for scanner.Scan() {
		if strings.HasPrefix(scanner.Text(), "data: ") {
			break // connected event received
		}
	}

	// Trigger an insert via engine and expect SSE event
	_, err = eng.Insert(context.Background(), "events", []map[string]any{{"msg": "hello"}}, types.WriteOpts{})
	if err != nil {
		t.Fatalf("insert failed: %v", err)
	}
	gotEvent := false
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "data: ") {
			var ev types.ChangeEvent
			if json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &ev) == nil && ev.Table == "events" {
				gotEvent = true
				break
			}
		}
	}
	if !gotEvent {
		t.Fatal("expected SSE ChangeEvent after insert")
	}
	cancel()

	// Authenticated WebSocket via ?apikey=
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/realtime/v1/ws?table=events&apikey=test-service-key"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("WS dial failed: %v", err)
	}
	defer conn.Close()

	_, _ = eng.Insert(context.Background(), "events", []map[string]any{{"msg": "ws-hello"}}, types.WriteOpts{})
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	var wsEv types.ChangeEvent
	if err := conn.ReadJSON(&wsEv); err != nil {
		t.Fatalf("WS read failed: %v", err)
	}
	if wsEv.Table != "events" || wsEv.Op != types.OpInsert {
		t.Fatalf("unexpected WS event: %+v", wsEv)
	}
}
