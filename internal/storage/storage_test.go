package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"tgdb/internal/schema"
	"tgdb/internal/transport"
	"tgdb/internal/types"
)

// memEngine is a lightweight types.Engine implementation for storage unit tests.
type memEngine struct {
	mu             sync.RWMutex
	schemas        map[string]*types.TableSchema
	rows           map[string]map[string]types.RowRecord
	storageTopicID int64
}

func newMemEngine(storageTopicID int64) *memEngine {
	return &memEngine{
		schemas:        make(map[string]*types.TableSchema),
		rows:           make(map[string]map[string]types.RowRecord),
		storageTopicID: storageTopicID,
	}
}

func (m *memEngine) Open(ctx context.Context) error  { return nil }
func (m *memEngine) Close(ctx context.Context) error { return nil }
func (m *memEngine) StorageTopicID() int64           { return m.storageTopicID }
func (m *memEngine) CheckpointNow(ctx context.Context) error {
	return nil
}
func (m *memEngine) Stats() types.EngineStats { return types.EngineStats{TransportName: "mock"} }
func (m *memEngine) Subscribe(table string) (<-chan types.ChangeEvent, func()) {
	ch := make(chan types.ChangeEvent)
	return ch, func() {}
}

func (m *memEngine) CreateTable(ctx context.Context, s types.TableSchema) (*types.TableSchema, error) {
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
	m.schemas[s.Name] = cp
	m.rows[s.Name] = make(map[string]types.RowRecord)
	return cp.Clone(), nil
}

func (m *memEngine) AlterTable(ctx context.Context, table string, patch types.SchemaPatch) (*types.TableSchema, error) {
	return nil, types.ErrValidation
}

func (m *memEngine) DropTable(ctx context.Context, table string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.schemas, table)
	delete(m.rows, table)
	return nil
}

func (m *memEngine) GetTable(name string) (*types.TableSchema, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	s, ok := m.schemas[name]
	if !ok {
		return nil, types.ErrTableNotFound
	}
	return s.Clone(), nil
}

func (m *memEngine) ListTables() []*types.TableSchema {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*types.TableSchema, 0, len(m.schemas))
	for _, s := range m.schemas {
		out = append(out, s.Clone())
	}
	return out
}

func (m *memEngine) Query(ctx context.Context, q types.QueryPlan) (types.QueryResult, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	tblRows, ok := m.rows[q.Table]
	if !ok {
		return types.QueryResult{}, types.ErrTableNotFound
	}
	matched := make([]types.RowRecord, 0, len(tblRows))
	for _, rec := range tblRows {
		if matchesAll(rec, q.Filters) {
			matched = append(matched, rec)
		}
	}
	if len(q.OrderBy) > 0 {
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
	}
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

func (m *memEngine) Insert(ctx context.Context, table string, rows []map[string]any, opts types.WriteOpts) ([]types.RowRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.schemas[table]
	if !ok {
		return nil, types.ErrTableNotFound
	}
	out := make([]types.RowRecord, 0, len(rows))
	now := time.Now()
	for _, r := range rows {
		pk, cols, err := schema.PrepareInsertRow(s, r, now, nil)
		if err != nil {
			return nil, err
		}
		if _, exists := m.rows[table][pk]; exists {
			return nil, types.ErrConflict
		}
		rec := types.RowRecord{
			ID:        pk,
			Ver:       1,
			SchemaVer: s.Version,
			CreatedAt: now.UnixMilli(),
			UpdatedAt: now.UnixMilli(),
			Cols:      cols,
		}
		m.rows[table][pk] = rec
		out = append(out, rec)
	}
	return out, nil
}

func (m *memEngine) Update(ctx context.Context, table string, filters []types.FilterCondition, patch map[string]any, opts types.WriteOpts) ([]types.RowRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.schemas[table]
	if !ok {
		return nil, types.ErrTableNotFound
	}
	out := make([]types.RowRecord, 0)
	for pk, rec := range m.rows[table] {
		if !matchesAll(rec, filters) {
			continue
		}
		nextCols, err := schema.PrepareUpdateRow(s, rec.Cols, patch)
		if err != nil {
			return nil, err
		}
		rec.Cols = nextCols
		rec.Ver++
		rec.UpdatedAt = time.Now().UnixMilli()
		m.rows[table][pk] = rec
		out = append(out, rec)
	}
	return out, nil
}

func (m *memEngine) Delete(ctx context.Context, table string, filters []types.FilterCondition, opts types.WriteOpts) ([]types.RowRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.schemas[table]; !ok {
		return nil, types.ErrTableNotFound
	}
	out := make([]types.RowRecord, 0)
	for pk, rec := range m.rows[table] {
		if !matchesAll(rec, filters) {
			continue
		}
		delete(m.rows[table], pk)
		out = append(out, rec)
	}
	return out, nil
}

func matchesAll(rec types.RowRecord, filters []types.FilterCondition) bool {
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
		default:
			return false
		}
	}
	return true
}

func TestStorageBucketAndObjectLifecycle(t *testing.T) {
	ctx := context.Background()
	tr := transport.NewMockTransport(2)
	topicID, err := tr.CreateTopic(ctx, "#_storage")
	if err != nil {
		t.Fatalf("CreateTopic failed: %v", err)
	}
	eng := newMemEngine(topicID)
	svc := NewService(eng, tr)

	// Create buckets
	b, err := svc.CreateBucket(ctx, "avatars", true)
	if err != nil {
		t.Fatalf("CreateBucket failed: %v", err)
	}
	if b.Name != "avatars" || !b.Public {
		t.Fatalf("unexpected bucket: %+v", b)
	}

	// Duplicate bucket -> ErrConflict
	if _, err := svc.CreateBucket(ctx, "avatars", false); !errors.Is(err, types.ErrConflict) {
		t.Fatalf("expected ErrConflict, got %v", err)
	}

	if _, err := svc.CreateBucket(ctx, "docs", false); err != nil {
		t.Fatalf("CreateBucket docs failed: %v", err)
	}

	buckets, err := svc.ListBuckets(ctx)
	if err != nil {
		t.Fatalf("ListBuckets failed: %v", err)
	}
	if len(buckets) != 2 || buckets[0].Name != "avatars" || buckets[1].Name != "docs" {
		t.Fatalf("unexpected buckets: %+v", buckets)
	}

	// Invalid bucket & path traversal
	if _, err := svc.CreateBucket(ctx, "bad/name", false); !errors.Is(err, types.ErrValidation) {
		t.Fatalf("expected ErrValidation for invalid bucket name, got %v", err)
	}
	if _, err := svc.Upload(ctx, "avatars", "../secret.txt", "text/plain", strings.NewReader("nope")); !errors.Is(err, types.ErrValidation) {
		t.Fatalf("expected ErrValidation for path traversal, got %v", err)
	}
	if _, err := svc.Upload(ctx, "missing", "a.txt", "text/plain", strings.NewReader("nope")); !errors.Is(err, types.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for missing bucket, got %v", err)
	}

	// Upload object
	payload1 := []byte("hello telegram storage world")
	wantSum1 := sha256.Sum256(payload1)
	obj1, err := svc.Upload(ctx, "avatars", "/users/u1/bio.txt", "text/plain; charset=utf-8", bytes.NewReader(payload1))
	if err != nil {
		t.Fatalf("Upload failed: %v", err)
	}
	if obj1.ID != "avatars/users/u1/bio.txt" || obj1.Path != "users/u1/bio.txt" {
		t.Fatalf("unexpected object id/path: %+v", obj1)
	}
	if obj1.Size != int64(len(payload1)) || obj1.SHA256 != hex.EncodeToString(wantSum1[:]) {
		t.Fatalf("unexpected size/sha256: %+v", obj1)
	}
	if tr.MessageCount() != 1 {
		t.Fatalf("expected 1 blob message in mock transport, got %d", tr.MessageCount())
	}

	// Download object
	gotObj, rc, err := svc.Download(ctx, "avatars", "users/u1/bio.txt")
	if err != nil {
		t.Fatalf("Download failed: %v", err)
	}
	gotBytes, _ := io.ReadAll(rc)
	_ = rc.Close()
	if !bytes.Equal(gotBytes, payload1) || gotObj.SHA256 != obj1.SHA256 {
		t.Fatalf("downloaded content mismatch: %q", string(gotBytes))
	}

	// Overwrite object -> deletes old Telegram blob message
	payload2 := []byte("updated bio content v2")
	wantSum2 := sha256.Sum256(payload2)
	obj2, err := svc.Upload(ctx, "avatars", "users/u1/bio.txt", "", bytes.NewReader(payload2))
	if err != nil {
		t.Fatalf("Overwrite upload failed: %v", err)
	}
	if obj2.SHA256 != hex.EncodeToString(wantSum2[:]) || obj2.Size != int64(len(payload2)) {
		t.Fatalf("unexpected overwritten metadata: %+v", obj2)
	}
	if obj2.Ref.MsgID == obj1.Ref.MsgID {
		t.Fatal("expected new MsgID on overwrite")
	}
	if tr.MessageCount() != 1 {
		t.Fatalf("expected old blob message to be deleted on overwrite, got MessageCount=%d", tr.MessageCount())
	}

	// Upload a second file to test prefix listing
	if _, err := svc.Upload(ctx, "avatars", "admins/a1.txt", "text/plain", strings.NewReader("admin")); err != nil {
		t.Fatalf("second upload failed: %v", err)
	}

	allObjs, err := svc.ListObjects(ctx, "avatars", "")
	if err != nil || len(allObjs) != 2 {
		t.Fatalf("expected 2 objects, got %d (err=%v)", len(allObjs), err)
	}
	userObjs, err := svc.ListObjects(ctx, "avatars", "users/")
	if err != nil || len(userObjs) != 1 || userObjs[0].Path != "users/u1/bio.txt" {
		t.Fatalf("unexpected prefix list result: %+v (err=%v)", userObjs, err)
	}

	// Delete object
	if err := svc.DeleteObject(ctx, "avatars", "admins/a1.txt"); err != nil {
		t.Fatalf("DeleteObject failed: %v", err)
	}
	if _, _, err := svc.Download(ctx, "avatars", "admins/a1.txt"); !errors.Is(err, types.ErrNotFound) {
		t.Fatalf("expected ErrNotFound after delete, got %v", err)
	}
	if tr.MessageCount() != 1 {
		t.Fatalf("expected 1 remaining blob message, got %d", tr.MessageCount())
	}

	// Delete bucket also removes remaining object and its blob
	if err := svc.DeleteBucket(ctx, "avatars"); err != nil {
		t.Fatalf("DeleteBucket failed: %v", err)
	}
	if tr.MessageCount() != 0 {
		t.Fatalf("expected 0 blob messages after bucket deletion, got %d", tr.MessageCount())
	}
	if _, err := svc.GetBucket(ctx, "avatars"); !errors.Is(err, types.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for deleted bucket, got %v", err)
	}
}

func TestStoragePayloadTooLarge(t *testing.T) {
	ctx := context.Background()
	tr := transport.NewMockTransport(1)
	eng := newMemEngine(101)
	svc := NewService(eng, tr)

	if _, err := svc.CreateBucket(ctx, "big", false); err != nil {
		t.Fatalf("CreateBucket failed: %v", err)
	}
	oversized := bytes.NewReader(make([]byte, tr.MaxBlobBytes()+10))
	if _, err := svc.Upload(ctx, "big", "huge.bin", "application/octet-stream", oversized); !errors.Is(err, types.ErrPayloadTooLarge) {
		t.Fatalf("expected ErrPayloadTooLarge, got %v", err)
	}
}
