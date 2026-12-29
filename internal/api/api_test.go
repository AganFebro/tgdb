package api

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"tgdb/internal/auth"
	"tgdb/internal/metrics"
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
	rekeyCalls     int
	fenced         bool
	injectQueryErr error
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
	if m.injectQueryErr != nil {
		return types.QueryResult{}, m.injectQueryErr
	}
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
	total := -1
	if q.Count {
		total = len(matched)
	}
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

func (m *mockEngine) Tx(ctx context.Context, req types.TxRequest) (types.TxResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.fenced {
		return types.TxResult{}, types.ErrFenced
	}
	m.lastWriteOpts = types.WriteOpts{Durability: req.Durability}

	// Snapshot rows & seqs for full atomic rollback on error.
	snapRows := make(map[string]map[string]types.RowRecord, len(m.rows))
	for tbl, tblMap := range m.rows {
		cp := make(map[string]types.RowRecord, len(tblMap))
		for k, v := range tblMap {
			colsCp := make(map[string]types.Value, len(v.Cols))
			for ck, cv := range v.Cols {
				colsCp[ck] = cv
			}
			v.Cols = colsCp
			cp[k] = v
		}
		snapRows[tbl] = cp
	}
	snapSeqs := make(map[string]int64, len(m.seqs))
	for k, v := range m.seqs {
		snapSeqs[k] = v
	}

	rollback := func() {
		m.rows = snapRows
		m.seqs = snapSeqs
	}

	now := time.Now()
	res := types.TxResult{
		TxID:    fmt.Sprintf("tx-%d", now.UnixNano()),
		Results: make([]types.TxOpResult, 0, len(req.Ops)),
	}

	for _, op := range req.Ops {
		sc, ok := m.schemas[op.Table]
		if !ok {
			rollback()
			return types.TxResult{}, types.ErrTableNotFound
		}

		switch op.Op {
		case types.TxOpInsert:
			stepRows := make([]types.RowRecord, 0, len(op.Rows))
			for _, input := range op.Rows {
				pk, cols, err := schema.PrepareInsertRow(sc, input, now, func() int64 {
					m.seqs[op.Table]++
					return m.seqs[op.Table]
				})
				if err != nil {
					rollback()
					return types.TxResult{}, err
				}
				if _, exists := m.rows[op.Table][pk]; exists {
					rollback()
					return types.TxResult{}, types.ErrConflict
				}
				rec := types.RowRecord{
					ID:        pk,
					Ver:       1,
					SchemaVer: sc.Version,
					CreatedAt: now.UnixMilli(),
					UpdatedAt: now.UnixMilli(),
					Cols:      cols,
				}
				m.rows[op.Table][pk] = rec
				stepRows = append(stepRows, rec)
			}
			res.Results = append(res.Results, types.TxOpResult{Op: op.Op, Table: op.Table, Rows: stepRows})

		case types.TxOpUpdate:
			stepRows := make([]types.RowRecord, 0)
			for pk, rec := range m.rows[op.Table] {
				if !matchesFilters(rec, op.Filters) {
					continue
				}
				if op.ExpectedVersion != nil && rec.Ver != *op.ExpectedVersion {
					rollback()
					return types.TxResult{}, types.ErrConflict
				}
				mergedPatch := make(map[string]any, len(op.Patch)+len(op.Inc))
				for k, v := range op.Patch {
					mergedPatch[k] = v
				}
				for col, delta := range op.Inc {
					curVal := rec.Cols[col]
					mergedPatch[col] = curVal.Int + delta
				}
				nextCols, err := schema.PrepareUpdateRow(sc, rec.Cols, mergedPatch)
				if err != nil {
					rollback()
					return types.TxResult{}, err
				}
				rec.Cols = nextCols
				rec.Ver++
				rec.UpdatedAt = now.UnixMilli()
				m.rows[op.Table][pk] = rec
				stepRows = append(stepRows, rec)
			}
			if op.MinAffected > 0 && len(stepRows) < op.MinAffected {
				rollback()
				return types.TxResult{}, fmt.Errorf("%w: matched %d rows, need >= %d", types.ErrConflict, len(stepRows), op.MinAffected)
			}
			if op.MaxAffected > 0 && len(stepRows) > op.MaxAffected {
				rollback()
				return types.TxResult{}, fmt.Errorf("%w: matched %d rows, need <= %d", types.ErrConflict, len(stepRows), op.MaxAffected)
			}
			res.Results = append(res.Results, types.TxOpResult{Op: op.Op, Table: op.Table, Rows: stepRows})

		case types.TxOpDelete:
			stepRows := make([]types.RowRecord, 0)
			for pk, rec := range m.rows[op.Table] {
				if !matchesFilters(rec, op.Filters) {
					continue
				}
				delete(m.rows[op.Table], pk)
				stepRows = append(stepRows, rec)
			}
			if op.MinAffected > 0 && len(stepRows) < op.MinAffected {
				rollback()
				return types.TxResult{}, fmt.Errorf("%w: matched %d rows, need >= %d", types.ErrConflict, len(stepRows), op.MinAffected)
			}
			if op.MaxAffected > 0 && len(stepRows) > op.MaxAffected {
				rollback()
				return types.TxResult{}, fmt.Errorf("%w: matched %d rows, need <= %d", types.ErrConflict, len(stepRows), op.MaxAffected)
			}
			res.Results = append(res.Results, types.TxOpResult{Op: op.Op, Table: op.Table, Rows: stepRows})

		default:
			rollback()
			return types.TxResult{}, types.ErrValidation
		}
	}

	return res, nil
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

func (m *mockEngine) Rekey(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fenced {
		return types.ErrFenced
	}
	m.rekeyCalls++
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
		Fenced:        m.fenced,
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

func newTestAPIWithConfig(t *testing.T, authCfg auth.Config, srvCfg ServerConfig) (*Server, *mockEngine, *transport.MockTransport) {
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
	if authCfg.ServiceKey == "" {
		authCfg.ServiceKey = "test-service-key"
	}
	if authCfg.AnonKey == "" {
		authCfg.AnonKey = "test-anon-key"
	}
	authn := auth.New(authCfg)
	studioStub := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("STUDIO:" + r.URL.Path))
	})
	if srvCfg.Metrics == nil && srvCfg.ExposeMetrics {
		srvCfg.Metrics = metrics.New(eng, store)
	}
	srv := NewServerWithConfig(eng, tr, store, hub, authn, studioStub, srvCfg)
	return srv, eng, tr
}

func newTestAPI(t *testing.T) (*Server, *mockEngine, *transport.MockTransport) {
	t.Helper()
	return newTestAPIWithConfig(t, auth.Config{
		ServiceKey:           "test-service-key",
		AnonKey:              "test-anon-key",
		AllowAnonymousStudio: true,
		AllowQueryAPIKey:     true,
	}, ServerConfig{})
}

func TestHealthCORSAndStudioMount(t *testing.T) {
	srv, eng, _ := newTestAPI(t)

	// Health (unauthenticated), strict CORS => NO wildcard '*', Referrer-Policy set
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/health", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if rec.Header().Get("Access-Control-Allow-Origin") != "" {
		t.Fatalf("expected no wildcard CORS header by default, got %q", rec.Header().Get("Access-Control-Allow-Origin"))
	}
	if rec.Header().Get("Referrer-Policy") != "no-referrer" {
		t.Fatalf("expected Referrer-Policy: no-referrer, got %q", rec.Header().Get("Referrer-Policy"))
	}
	var h map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &h)
	if h["status"] != "ok" || h["transport"] != "mock" {
		t.Fatalf("unexpected health body: %v", h)
	}

	// /health/live & /health/ready
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/health/live", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for /health/live, got %d", rec.Code)
	}

	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/health/ready", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for /health/ready, got %d", rec.Code)
	}

	// When fenced, /health/ready MUST return 503
	eng.mu.Lock()
	eng.fenced = true
	eng.mu.Unlock()
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/health/ready", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 for fenced /health/ready, got %d", rec.Code)
	}
	eng.mu.Lock()
	eng.fenced = false
	eng.mu.Unlock()

	// Disallowed cross-origin preflight OPTIONS -> 403 without ACAO
	optReq := httptest.NewRequest(http.MethodOptions, "/rest/v1/users", nil)
	optReq.Header.Set("Origin", "https://evil.example")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, optReq)
	if rec.Code != http.StatusForbidden || rec.Header().Get("Access-Control-Allow-Origin") != "" {
		t.Fatalf("expected 403 and empty ACAO for disallowed origin, got %d %q", rec.Code, rec.Header().Get("Access-Control-Allow-Origin"))
	}

	// Configured AllowedOrigins reflects only matching origin
	corsSrv, _, _ := newTestAPIWithConfig(t, auth.Config{AllowAnonymousStudio: false}, ServerConfig{
		AllowedOrigins: []string{"https://app.example.com"},
	})
	req := httptest.NewRequest(http.MethodOptions, "/rest/v1/users", nil)
	req.Header.Set("Origin", "https://app.example.com")
	rec = httptest.NewRecorder()
	corsSrv.ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent || rec.Header().Get("Access-Control-Allow-Origin") != "https://app.example.com" {
		t.Fatalf("expected 204 and matching ACAO, got %d %q", rec.Code, rec.Header().Get("Access-Control-Allow-Origin"))
	}

	// Studio auth gating when AllowAnonymousStudio == false
	rec = httptest.NewRecorder()
	corsSrv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/studio/app.js", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 on studio when AllowAnonymousStudio=false, got %d", rec.Code)
	}
	authStudioReq := httptest.NewRequest(http.MethodGet, "/studio/app.js", nil)
	authStudioReq.Header.Set("apikey", "test-service-key")
	rec = httptest.NewRecorder()
	corsSrv.ServeHTTP(rec, authStudioReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on studio with valid key, got %d", rec.Code)
	}

	// DisableStudio == true -> /studio/ returns 404
	noStudioSrv, _, _ := newTestAPIWithConfig(t, auth.Config{AllowAnonymousStudio: true}, ServerConfig{
		DisableStudio: true,
	})
	rec = httptest.NewRecorder()
	noStudioSrv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/studio/", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 when DisableStudio=true, got %d", rec.Code)
	}

	// Root redirect to /studio/ when Studio enabled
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
	srv, eng, _ := newTestAPI(t)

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

	// Checkpoint, Rekey & Stats
	req = httptest.NewRequest(http.MethodPost, "/admin/v1/checkpoint", nil)
	req.Header.Set("apikey", "test-service-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 checkpoint, got %d", rec.Code)
	}

	// Anon forbidden on /admin/v1/rekey
	req = httptest.NewRequest(http.MethodPost, "/admin/v1/rekey", nil)
	req.Header.Set("apikey", "test-anon-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for anon on rekey, got %d", rec.Code)
	}

	// Service allowed on /admin/v1/rekey
	req = httptest.NewRequest(http.MethodPost, "/admin/v1/rekey", nil)
	req.Header.Set("apikey", "test-service-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || eng.rekeyCalls != 1 {
		t.Fatalf("expected 200 rekey and 1 call, got code=%d calls=%d", rec.Code, eng.rekeyCalls)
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

	// Anon SELECT with PostgREST filters, order, limit, select, Prefer: count=exact
	req = httptest.NewRequest(http.MethodGet, "/rest/v1/users?age=gte.25&name=in.(Alice,Charlie,Dana)&select=name,age&order=age.desc&limit=2", nil)
	req.Header.Set("apikey", "test-anon-key")
	req.Header.Set("Prefer", "count=exact")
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

	// SELECT without count=exact MUST NOT emit X-Total-Count
	req = httptest.NewRequest(http.MethodGet, "/rest/v1/users?big=is.null", nil)
	req.Header.Set("apikey", "test-anon-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for big=is.null, got %d", rec.Code)
	}
	if rec.Header().Get("X-Total-Count") != "" {
		t.Fatalf("expected empty X-Total-Count when count=exact not requested, got %q", rec.Header().Get("X-Total-Count"))
	}
	var nullRows []map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &nullRows)
	if len(nullRows) != 2 {
		t.Fatalf("expected 2 rows with big=is.null, got %d", len(nullRows))
	}

	// Verify 64-bit integer precision preserved via AppendRowJSON streaming in SELECT
	req = httptest.NewRequest(http.MethodGet, "/rest/v1/users?name=eq.Alice", nil)
	req.Header.Set("apikey", "test-anon-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if !strings.Contains(rec.Body.String(), "9007199254740993") {
		t.Fatalf("expected exact 64-bit int in streamed SELECT response: %s", rec.Body.String())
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

func TestRestDoSGuardrails(t *testing.T) {
	srv, eng, _ := newTestAPI(t)
	_, err := eng.CreateTable(context.Background(), types.TableSchema{
		Name:   "items",
		Strict: true,
		ACL:    types.TableACL{PublicRead: true, PublicWrite: false},
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColSerial, PrimaryKey: true},
			{Name: "val", Type: types.ColInt},
		},
	})
	if err != nil {
		t.Fatalf("CreateTable: %v", err)
	}

	// Insert 120 rows via engine and verify default limit = 100
	rows := make([]map[string]any, 120)
	for i := range rows {
		rows[i] = map[string]any{"val": i}
	}
	if _, err := eng.Insert(context.Background(), "items", rows, types.WriteOpts{}); err != nil {
		t.Fatalf("seed rows: %v", err)
	}

	req := httptest.NewRequest(http.MethodGet, "/rest/v1/items", nil)
	req.Header.Set("apikey", "test-anon-key")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("default limit query failed: %d", rec.Code)
	}
	var got []map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &got)
	if len(got) != 100 {
		t.Fatalf("expected default limit 100 rows, got %d", len(got))
	}

	// limit > 1000 -> 400
	req = httptest.NewRequest(http.MethodGet, "/rest/v1/items?limit=1001", nil)
	req.Header.Set("apikey", "test-anon-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for limit=1001, got %d", rec.Code)
	}

	// in.(...) > 500 items -> 400
	var sb strings.Builder
	for i := 0; i < 501; i++ {
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString(strconv.Itoa(i))
	}
	req = httptest.NewRequest(http.MethodGet, "/rest/v1/items?val=in.("+sb.String()+")", nil)
	req.Header.Set("apikey", "test-anon-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for 501-item in.() filter, got %d", rec.Code)
	}

	// Batch insert > 500 rows -> 400
	tooMany := make([]map[string]any, 501)
	for i := range tooMany {
		tooMany[i] = map[string]any{"val": i}
	}
	bodyBytes, _ := json.Marshal(tooMany)
	req = httptest.NewRequest(http.MethodPost, "/rest/v1/items", bytes.NewReader(bodyBytes))
	req.Header.Set("apikey", "test-service-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for 501-row batch insert, got %d", rec.Code)
	}
}

func TestRestAtomicTxEndpoint(t *testing.T) {
	srv, eng, _ := newTestAPI(t)

	_, _ = eng.CreateTable(context.Background(), types.TableSchema{
		Name:   "accounts",
		Strict: true,
		ACL:    types.TableACL{PublicRead: false, PublicWrite: false},
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColSerial, PrimaryKey: true},
			{Name: "name", Type: types.ColString, NotNull: true},
			{Name: "balance_cents", Type: types.ColInt, NotNull: true},
		},
	})
	_, _ = eng.CreateTable(context.Background(), types.TableSchema{
		Name:   "ledger",
		Strict: true,
		ACL:    types.TableACL{PublicRead: false, PublicWrite: false},
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColSerial, PrimaryKey: true},
			{Name: "account_id", Type: types.ColInt, NotNull: true},
			{Name: "delta", Type: types.ColInt, NotNull: true},
		},
	})
	_, _ = eng.Insert(context.Background(), "accounts", []map[string]any{
		{"name": "Alice", "balance_cents": 5000},
		{"name": "Bob", "balance_cents": 1000},
	}, types.WriteOpts{})

	// Anon rejected by CanWriteTable ACL
	txPayload := `{
		"ops": [
			{"op":"update","table":"accounts","filters":[{"column":"id","op":"eq","value":1},{"column":"balance_cents","op":"gte","value":2400}],"inc":{"balance_cents":-2400},"min_affected":1},
			{"op":"update","table":"accounts","filters":{"id":"eq.2"},"inc":{"balance_cents":2400},"min_affected":1},
			{"op":"insert","table":"ledger","rows":[{"account_id":1,"delta":-2400},{"account_id":2,"delta":2400}]}
		]
	}`
	req := httptest.NewRequest(http.MethodPost, "/rest/v1/tx", strings.NewReader(txPayload))
	req.Header.Set("apikey", "test-anon-key")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for anon tx on private table, got %d", rec.Code)
	}

	// Service executes atomic transfer with both array filter and PostgREST map filter
	req = httptest.NewRequest(http.MethodPost, "/rest/v1/tx", strings.NewReader(txPayload))
	req.Header.Set("apikey", "test-service-key")
	req.Header.Set("X-TGDB-Durability", "sync")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 tx, got %d: %s", rec.Code, rec.Body.String())
	}

	var txOut txResultJSON
	if err := json.Unmarshal(rec.Body.Bytes(), &txOut); err != nil {
		t.Fatalf("unmarshal tx result: %v", err)
	}
	if txOut.TxID == "" || len(txOut.Results) != 3 {
		t.Fatalf("unexpected tx result: %+v", txOut)
	}
	if txOut.Results[0].Rows[0]["balance_cents"] != float64(2600) {
		t.Fatalf("expected Alice balance 2600, got %v", txOut.Results[0].Rows[0]["balance_cents"])
	}
	if txOut.Results[1].Rows[0]["balance_cents"] != float64(3400) {
		t.Fatalf("expected Bob balance 3400, got %v", txOut.Results[1].Rows[0]["balance_cents"])
	}

	// Conflict rollback when min_affected fails (insufficient balance)
	badTx := `{
		"ops": [
			{"op":"update","table":"accounts","filters":[{"column":"id","op":"eq","value":1},{"column":"balance_cents","op":"gte","value":99999}],"inc":{"balance_cents":-99999},"min_affected":1}
		]
	}`
	req = httptest.NewRequest(http.MethodPost, "/rest/v1/tx", strings.NewReader(badTx))
	req.Header.Set("apikey", "test-service-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusConflict {
		t.Fatalf("expected 409 conflict on min_affected miss, got %d: %s", rec.Code, rec.Body.String())
	}

	// > 50 ops rejected with 400
	ops51 := make([]map[string]any, 51)
	for i := range ops51 {
		ops51[i] = map[string]any{"op": "insert", "table": "ledger", "rows": []map[string]any{{"account_id": 1, "delta": 1}}}
	}
	b51, _ := json.Marshal(map[string]any{"ops": ops51})
	req = httptest.NewRequest(http.MethodPost, "/rest/v1/tx", bytes.NewReader(b51))
	req.Header.Set("apikey", "test-service-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for >50 tx ops, got %d", rec.Code)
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

	// P0 ACL: anon CANNOT list buckets, upload, delete, or read private buckets
	req := httptest.NewRequest(http.MethodGet, "/storage/v1/bucket", nil)
	req.Header.Set("apikey", "test-anon-key")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for anon listing buckets, got %d", rec.Code)
	}

	req = httptest.NewRequest(http.MethodPost, "/storage/v1/object/public-assets/hack.txt", strings.NewReader("nope"))
	req.Header.Set("apikey", "test-anon-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for anon uploading object, got %d", rec.Code)
	}

	// Raw upload to public bucket with service key
	req = httptest.NewRequest(http.MethodPost, "/storage/v1/object/public-assets/hello/readme.txt", strings.NewReader("public hello"))
	req.Header.Set("apikey", "test-service-key")
	req.Header.Set("Content-Type", "text/plain")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("raw upload failed: %d %s", rec.Code, rec.Body.String())
	}

	// Unauthenticated download of public object succeeds with XSS defense headers & ETag
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/storage/v1/object/public-assets/hello/readme.txt", nil))
	if rec.Code != http.StatusOK || rec.Body.String() != "public hello" || rec.Header().Get("Content-Type") != "text/plain" {
		t.Fatalf("public download failed: %d ct=%q body=%q", rec.Code, rec.Header().Get("Content-Type"), rec.Body.String())
	}
	if rec.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("missing nosniff header: %q", rec.Header().Get("X-Content-Type-Options"))
	}
	if rec.Header().Get("Content-Security-Policy") != "default-src 'none'; sandbox" {
		t.Fatalf("missing CSP sandbox header: %q", rec.Header().Get("Content-Security-Policy"))
	}
	etag := rec.Header().Get("ETag")
	if etag == "" {
		t.Fatal("missing ETag header")
	}

	// Early 304 Not Modified when If-None-Match matches ETag
	condReq := httptest.NewRequest(http.MethodGet, "/storage/v1/object/public-assets/hello/readme.txt", nil)
	condReq.Header.Set("If-None-Match", etag)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, condReq)
	if rec.Code != http.StatusNotModified || rec.Body.Len() != 0 {
		t.Fatalf("expected 304 empty body on matching ETag, got %d len=%d", rec.Code, rec.Body.Len())
	}

	// P0 Stored XSS: SVG / HTML / JS / XML MUST force Content-Disposition: attachment
	req = httptest.NewRequest(http.MethodPost, "/storage/v1/object/public-assets/xss.html", strings.NewReader("<script>alert(1)</script>"))
	req.Header.Set("apikey", "test-service-key")
	req.Header.Set("Content-Type", "text/html; charset=utf-8")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("html upload failed: %d", rec.Code)
	}
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/storage/v1/object/public-assets/xss.html", nil))
	if rec.Code != http.StatusOK || rec.Header().Get("Content-Disposition") != "attachment" {
		t.Fatalf("expected Content-Disposition: attachment for text/html, got code=%d disp=%q", rec.Code, rec.Header().Get("Content-Disposition"))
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

	// Anon download & list of private bucket -> 403 Forbidden!
	req = httptest.NewRequest(http.MethodGet, "/storage/v1/object/private-docs/dir/secret.txt", nil)
	req.Header.Set("apikey", "test-anon-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for anon private download, got %d", rec.Code)
	}

	req = httptest.NewRequest(http.MethodGet, "/storage/v1/object/list/private-docs", nil)
	req.Header.Set("apikey", "test-anon-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for anon private list, got %d", rec.Code)
	}

	// Service download of private object -> 200
	req = httptest.NewRequest(http.MethodGet, "/storage/v1/object/private-docs/dir/secret.txt", nil)
	req.Header.Set("apikey", "test-service-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Body.String() != "top secret" {
		t.Fatalf("service private download failed: %d %q", rec.Code, rec.Body.String())
	}

	// List objects in public bucket with prefix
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

	// Anon DELETE object -> 403
	req = httptest.NewRequest(http.MethodDelete, "/storage/v1/object/public-assets/hello/readme.txt", nil)
	req.Header.Set("apikey", "test-anon-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for anon delete object, got %d", rec.Code)
	}

	// Service DELETE object -> 200
	req = httptest.NewRequest(http.MethodDelete, "/storage/v1/object/public-assets/hello/readme.txt", nil)
	req.Header.Set("apikey", "test-service-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("delete object failed: %d %s", rec.Code, rec.Body.String())
	}

	// Service list & delete bucket -> 200
	req = httptest.NewRequest(http.MethodGet, "/storage/v1/bucket", nil)
	req.Header.Set("apikey", "test-service-key")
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

func TestErrorSanitizationAndFenced(t *testing.T) {
	srv, eng, _ := newTestAPI(t)
	_, _ = eng.CreateTable(context.Background(), types.TableSchema{
		Name:   "secret_tbl",
		Strict: true,
		ACL:    types.TableACL{PublicRead: true},
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColSerial, PrimaryKey: true},
		},
	})

	// Internal error containing sensitive bot token URL MUST NEVER leak to HTTP client
	eng.mu.Lock()
	eng.injectQueryErr = errors.New(`Post "https://api.telegram.org/bot123456:SUPER_SECRET_TOKEN/sendMessage": dial tcp timeout`)
	eng.mu.Unlock()

	req := httptest.NewRequest(http.MethodGet, "/rest/v1/secret_tbl", nil)
	req.Header.Set("apikey", "test-anon-key")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d", rec.Code)
	}
	body := rec.Body.String()
	if strings.Contains(body, "SUPER_SECRET_TOKEN") || strings.Contains(body, "api.telegram.org") {
		t.Fatalf("raw internal error leaked to client: %s", body)
	}
	var eb errorBody
	_ = json.Unmarshal(rec.Body.Bytes(), &eb)
	if eb.Code != "internal_error" || eb.Error != "internal server error" || eb.RequestID == "" {
		t.Fatalf("unexpected sanitized error body: %+v", eb)
	}

	// ErrFenced -> 503 with code "fenced"
	eng.mu.Lock()
	eng.injectQueryErr = types.ErrFenced
	eng.mu.Unlock()

	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 for ErrFenced, got %d", rec.Code)
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &eb)
	if eb.Code != "fenced" {
		t.Fatalf("expected code=fenced, got %+v", eb)
	}
}

func TestRateLimiterAndTrustedProxies(t *testing.T) {
	srv, _, _ := newTestAPIWithConfig(t, auth.Config{AllowAnonymousStudio: true}, ServerConfig{
		RateLimitRPS:   1,
		RateLimitBurst: 2,
		TrustedProxies: []string{"10.0.0.0/8"},
	})

	// Untrusted RemoteAddr cannot bypass rate limit via spoofed X-Forwarded-For
	for i := 0; i < 3; i++ {
		req := httptest.NewRequest(http.MethodGet, "/health/live", nil)
		req.RemoteAddr = "198.51.100.10:12345"
		req.Header.Set("X-Forwarded-For", fmt.Sprintf("203.0.113.%d", i+1))
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if i < 2 && rec.Code != http.StatusOK {
			t.Fatalf("req %d expected 200, got %d", i, rec.Code)
		}
		if i == 2 && rec.Code != http.StatusTooManyRequests {
			t.Fatalf("req %d expected 429 despite spoofed XFF, got %d", i, rec.Code)
		}
	}

	// Trusted proxy RemoteAddr honors X-Forwarded-For per distinct client IP
	for i := 0; i < 3; i++ {
		req := httptest.NewRequest(http.MethodGet, "/health/live", nil)
		req.RemoteAddr = "10.0.1.5:443"
		req.Header.Set("X-Forwarded-For", fmt.Sprintf("203.0.113.%d", i+50))
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("trusted proxy distinct client %d expected 200, got %d", i, rec.Code)
		}
	}

	// Verify bounded LRU cap <= 4096 tracked IPs
	lim := newIPRateLimiter(10, 10, nil)
	for i := 0; i < 4500; i++ {
		req := httptest.NewRequest(http.MethodGet, "/health/live", nil)
		req.RemoteAddr = fmt.Sprintf("192.0.%d.%d:1234", (i/250)%255, i%250)
		lim.allow(req)
	}
	if lim.trackedCount() > maxRateLimitTrackedIPs {
		t.Fatalf("LRU exceeded max cap: got %d > %d", lim.trackedCount(), maxRateLimitTrackedIPs)
	}
}

func TestMetricsEndpointAndTelemetry(t *testing.T) {
	srv, _, _ := newTestAPIWithConfig(t, auth.Config{AllowAnonymousStudio: true}, ServerConfig{
		ExposeMetrics: true,
	})

	// Hit an endpoint so metrics collector records it
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/health", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("health failed: %d", rec.Code)
	}

	// Anon forbidden on /metrics
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	req.Header.Set("apikey", "test-anon-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for anon on /metrics, got %d", rec.Code)
	}

	// Service allowed on /metrics
	req = httptest.NewRequest(http.MethodGet, "/metrics", nil)
	req.Header.Set("apikey", "test-service-key")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /metrics, got %d", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), `tgdb_epoch`) || !strings.Contains(rec.Body.String(), `/health`) {
		t.Fatalf("expected prometheus metrics output with tgdb_epoch and /health, got:\n%s", rec.Body.String())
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
		{types.ErrFenced, http.StatusServiceUnavailable},
		{io.ErrUnexpectedEOF, http.StatusInternalServerError},
	}
	for _, tc := range cases {
		got, _ := mapError(tc.err)
		if got != tc.wantStatus {
			t.Fatalf("mapError(%v) = %d, want %d", tc.err, got, tc.wantStatus)
		}
	}
}

func TestRealtimeEndpointsAndWSACL(t *testing.T) {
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
	_, _ = eng.CreateTable(context.Background(), types.TableSchema{
		Name:   "secrets",
		Strict: true,
		ACL:    types.TableACL{PublicRead: false},
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColSerial, PrimaryKey: true},
			{Name: "secret", Type: types.ColString},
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

	// P0 WS ACL bypass test: anon connects to public table "events", then tries
	// dynamic subscribe to private table "secrets" and "*" -> MUST NOT receive secret events!
	anonWSURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/realtime/v1/ws?table=events"
	anonHdr := http.Header{"Authorization": []string{"Bearer test-anon-key"}}
	anonConn, _, err := websocket.DefaultDialer.Dial(anonWSURL, anonHdr)
	if err != nil {
		t.Fatalf("anon WS dial failed: %v", err)
	}
	defer anonConn.Close()

	// Attempt to subscribe to private table & wildcard
	_ = anonConn.WriteJSON(map[string]string{"action": "subscribe", "table": "secrets"})
	_ = anonConn.WriteJSON(map[string]string{"action": "subscribe", "table": "*"})
	time.Sleep(30 * time.Millisecond)

	// Insert into private table, then insert into public table
	_, _ = eng.Insert(context.Background(), "secrets", []map[string]any{{"secret": "top-secret-password"}}, types.WriteOpts{})
	_, _ = eng.Insert(context.Background(), "events", []map[string]any{{"msg": "public-marker"}}, types.WriteOpts{})

	// Read frames until we see the public-marker; we expect forbidden error frames
	// for "secrets"/"*" and MUST NEVER see a ChangeEvent (op/record) for "secrets"!
	_ = anonConn.SetReadDeadline(time.Now().Add(2 * time.Second))
	gotForbidden := false
	for {
		var raw map[string]any
		if err := anonConn.ReadJSON(&raw); err != nil {
			t.Fatalf("anon WS read failed: %v", err)
		}
		if raw["type"] == "error" && raw["error"] == "forbidden" {
			gotForbidden = true
			continue
		}
		if raw["table"] == "secrets" {
			t.Fatalf("SECURITY FAILURE: anon WS received private table change event: %+v", raw)
		}
		if raw["table"] == "events" && raw["op"] == string(types.OpInsert) {
			break
		}
	}
	if !gotForbidden {
		t.Fatal("expected forbidden error frame when anon attempted to subscribe to private table")
	}

	// Authenticated WebSocket with service_role receives events normally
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
