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
	"sync/atomic"
	"testing"
	"time"

	"tgdb/internal/crypto"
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
func (m *memEngine) Rekey(ctx context.Context) error { return nil }
func (m *memEngine) Tx(ctx context.Context, req types.TxRequest) (types.TxResult, error) {
	return types.TxResult{}, types.ErrValidation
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
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.schemas[table]
	if !ok {
		return nil, types.ErrTableNotFound
	}
	next, err := schema.ApplySchemaPatch(s, patch)
	if err != nil {
		return nil, err
	}
	m.schemas[table] = next
	return next.Clone(), nil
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

// countingTransport wraps a Transport to count DownloadBlob calls and optionally inject delay.
type countingTransport struct {
	transport.Transport
	downloadCalls atomic.Int64
	downloadDelay time.Duration
	uploadDelay   time.Duration
}

func (c *countingTransport) DownloadBlob(ctx context.Context, ref types.RowRef) (io.ReadCloser, error) {
	c.downloadCalls.Add(1)
	if c.downloadDelay > 0 {
		select {
		case <-time.After(c.downloadDelay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return c.Transport.DownloadBlob(ctx, ref)
}

func (c *countingTransport) UploadBlob(ctx context.Context, topicID int64, name string, r io.Reader, caption string) (types.RowRef, error) {
	if c.uploadDelay > 0 {
		select {
		case <-time.After(c.uploadDelay):
		case <-ctx.Done():
			return types.RowRef{}, ctx.Err()
		}
	}
	return c.Transport.UploadBlob(ctx, topicID, name, r, caption)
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

	// Download overwritten object -> cache key changed (new sha256), must return v2!
	gotObj2, rc2, err := svc.Download(ctx, "avatars", "users/u1/bio.txt")
	if err != nil {
		t.Fatalf("Download v2 failed: %v", err)
	}
	gotBytes2, _ := io.ReadAll(rc2)
	_ = rc2.Close()
	if !bytes.Equal(gotBytes2, payload2) || gotObj2.SHA256 != obj2.SHA256 {
		t.Fatalf("expected overwritten payload2, got %q", string(gotBytes2))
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

func TestHeadObjectAndRAMLRUCacheHits(t *testing.T) {
	ctx := context.Background()
	mockTr := transport.NewMockTransport(2)
	topicID, _ := mockTr.CreateTopic(ctx, "#_storage")
	tr := &countingTransport{Transport: mockTr}
	eng := newMemEngine(topicID)
	svc := NewServiceWithConfig(eng, tr, ServiceConfig{
		BlobCacheMB:       4,
		MaxCacheItemBytes: 1024 * 1024,
	})

	if _, err := svc.CreateBucket(ctx, "images", true); err != nil {
		t.Fatalf("CreateBucket failed: %v", err)
	}
	payload := []byte("fake-png-bytes-0123456789")
	uploaded, err := svc.Upload(ctx, "images", "logo.png", "image/png", bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("Upload failed: %v", err)
	}

	// HeadObject must return metadata with 0 Telegram DownloadBlob calls.
	head, err := svc.HeadObject(ctx, "images", "logo.png")
	if err != nil {
		t.Fatalf("HeadObject failed: %v", err)
	}
	if head.SHA256 != uploaded.SHA256 || head.Size != int64(len(payload)) || head.ContentType != "image/png" {
		t.Fatalf("unexpected HeadObject result: %+v", head)
	}
	if tr.downloadCalls.Load() != 0 {
		t.Fatalf("expected 0 Telegram DownloadBlob calls for HeadObject, got %d", tr.downloadCalls.Load())
	}

	// 5 sequential downloads must only hit Telegram ONCE (1 miss + 4 hits).
	for i := 0; i < 5; i++ {
		obj, rc, err := svc.Download(ctx, "images", "logo.png")
		if err != nil {
			t.Fatalf("Download %d failed: %v", i, err)
		}
		got, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil {
			t.Fatalf("ReadAll %d failed: %v", i, err)
		}
		if !bytes.Equal(got, payload) || obj.SHA256 != uploaded.SHA256 {
			t.Fatalf("Download %d mismatch", i)
		}
	}
	if calls := tr.downloadCalls.Load(); calls != 1 {
		t.Fatalf("expected exactly 1 Telegram DownloadBlob call for 5 downloads, got %d", calls)
	}

	hits, misses, bytesUsed, entries := svc.CacheStats()
	if hits != 4 || misses != 1 || entries != 1 || bytesUsed != int64(len(payload)) {
		t.Fatalf("unexpected CacheStats: hits=%d misses=%d bytes=%d entries=%d", hits, misses, bytesUsed, entries)
	}

	// Item exceeding MaxCacheItemBytes must bypass cache admission.
	oversizedForCache := bytes.Repeat([]byte("A"), 2*1024*1024)
	if _, err := svc.Upload(ctx, "images", "large.bin", "application/octet-stream", bytes.NewReader(oversizedForCache)); err != nil {
		t.Fatalf("Upload large.bin failed: %v", err)
	}
	for i := 0; i < 2; i++ {
		_, rc, err := svc.Download(ctx, "images", "large.bin")
		if err != nil {
			t.Fatalf("Download large.bin failed: %v", err)
		}
		_, _ = io.ReadAll(rc)
		_ = rc.Close()
	}
	// 1 (logo.png) + 2 (large.bin uncached) = 3
	if calls := tr.downloadCalls.Load(); calls != 3 {
		t.Fatalf("expected oversized item to skip cache (3 total download calls), got %d", calls)
	}
}

func TestSingleflightColdDownloadDeduplication(t *testing.T) {
	ctx := context.Background()
	mockTr := transport.NewMockTransport(2)
	topicID, _ := mockTr.CreateTopic(ctx, "#_storage")
	tr := &countingTransport{
		Transport:     mockTr,
		downloadDelay: 60 * time.Millisecond,
	}
	eng := newMemEngine(topicID)
	svc := NewServiceWithConfig(eng, tr, ServiceConfig{
		BlobCacheMB:       8,
		MaxCacheItemBytes: 1024 * 1024,
	})

	if _, err := svc.CreateBucket(ctx, "public", true); err != nil {
		t.Fatalf("CreateBucket failed: %v", err)
	}
	payload := []byte("popular-hero-image-content")
	if _, err := svc.Upload(ctx, "public", "hero.webp", "image/webp", bytes.NewReader(payload)); err != nil {
		t.Fatalf("Upload failed: %v", err)
	}

	const concurrency = 25
	var wg sync.WaitGroup
	errs := make(chan error, concurrency)
	start := make(chan struct{})

	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, rc, err := svc.Download(ctx, "public", "hero.webp")
			if err != nil {
				errs <- err
				return
			}
			got, err := io.ReadAll(rc)
			_ = rc.Close()
			if err != nil {
				errs <- err
				return
			}
			if !bytes.Equal(got, payload) {
				errs <- errors.New("payload mismatch")
			}
		}()
	}

	close(start)
	wg.Wait()
	close(errs)

	for err := range errs {
		t.Fatalf("concurrent download error: %v", err)
	}
	if calls := tr.downloadCalls.Load(); calls != 1 {
		t.Fatalf("expected singleflight to deduplicate %d cold downloads into 1 Telegram call, got %d", concurrency, calls)
	}
}

func TestEncryptedBlobUploadAndDownloadRoundTrip(t *testing.T) {
	ctx := context.Background()
	mockTr := transport.NewMockTransport(2)
	topicID, _ := mockTr.CreateTopic(ctx, "#_storage")
	tr := &countingTransport{Transport: mockTr}
	eng := newMemEngine(topicID)

	key1 := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	key2 := "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210"
	kr1, err := crypto.ParseKeyRing("k1:" + key1)
	if err != nil {
		t.Fatalf("ParseKeyRing failed: %v", err)
	}

	svc := NewServiceWithConfig(eng, tr, ServiceConfig{
		BlobCacheMB: 4,
		KeyRing:     kr1,
	})

	if _, err := svc.CreateBucket(ctx, "vault", false); err != nil {
		t.Fatalf("CreateBucket failed: %v", err)
	}

	plaintext := []byte("top-secret-document-contents-12345")
	wantSHA := sha256.Sum256(plaintext)
	obj, err := svc.Upload(ctx, "vault", "secrets/report.txt", "text/plain", bytes.NewReader(plaintext))
	if err != nil {
		t.Fatalf("encrypted Upload failed: %v", err)
	}
	if !obj.Encrypted || obj.KeyID != "k1" {
		t.Fatalf("expected Encrypted=true KeyID=k1, got %+v", obj)
	}
	if obj.SHA256 != hex.EncodeToString(wantSHA[:]) {
		t.Fatalf("expected SHA256 of plaintext, got %q", obj.SHA256)
	}
	if obj.Size != int64(len(plaintext)) {
		t.Fatalf("expected Size=%d (plaintext), got %d", len(plaintext), obj.Size)
	}

	// Verify raw blob stored in Telegram transport is ciphertext, NOT plaintext!
	rawRC, err := mockTr.DownloadBlob(ctx, obj.Ref)
	if err != nil {
		t.Fatalf("raw DownloadBlob failed: %v", err)
	}
	rawStored, _ := io.ReadAll(rawRC)
	_ = rawRC.Close()
	if bytes.Contains(rawStored, plaintext) || bytes.Equal(rawStored, plaintext) {
		t.Fatal("raw blob in transport must be encrypted ciphertext, not plaintext")
	}

	// Download via Service decrypts and caches plaintext.
	for i := 0; i < 3; i++ {
		gotObj, rc, err := svc.Download(ctx, "vault", "secrets/report.txt")
		if err != nil {
			t.Fatalf("encrypted Download %d failed: %v", i, err)
		}
		got, _ := io.ReadAll(rc)
		_ = rc.Close()
		if !bytes.Equal(got, plaintext) || !gotObj.Encrypted || gotObj.KeyID != "k1" {
			t.Fatalf("encrypted download %d mismatch: %q (%+v)", i, string(got), gotObj)
		}
	}
	if calls := tr.downloadCalls.Load(); calls != 1 {
		t.Fatalf("expected 1 Telegram DownloadBlob call for 3 encrypted downloads, got %d", calls)
	}

	// Key rotation: new primary key k2 with fallback k1 still decrypts k1 blobs (with cold cache).
	krRotated, err := crypto.ParseKeyRing("k2:" + key2 + ",k1:" + key1)
	if err != nil {
		t.Fatalf("ParseKeyRing rotated failed: %v", err)
	}
	svcRotated := NewServiceWithConfig(eng, tr, ServiceConfig{
		BlobCacheMB: 0, // disabled cache to force fresh decrypt
		KeyRing:     krRotated,
	})
	_, rcRot, err := svcRotated.Download(ctx, "vault", "secrets/report.txt")
	if err != nil {
		t.Fatalf("rotated keyring Download failed: %v", err)
	}
	gotRot, _ := io.ReadAll(rcRot)
	_ = rcRot.Close()
	if !bytes.Equal(gotRot, plaintext) {
		t.Fatalf("rotated keyring plaintext mismatch: %q", string(gotRot))
	}
}

func TestUploadConcurrencyCapRespectsContext(t *testing.T) {
	ctx := context.Background()
	mockTr := transport.NewMockTransport(1)
	topicID, _ := mockTr.CreateTopic(ctx, "#_storage")
	tr := &countingTransport{
		Transport:   mockTr,
		uploadDelay: 80 * time.Millisecond,
	}
	eng := newMemEngine(topicID)
	svc := NewServiceWithConfig(eng, tr, ServiceConfig{
		BlobCacheMB:          0,
		MaxUploadConcurrency: 1,
	})
	if _, err := svc.CreateBucket(ctx, "cap", false); err != nil {
		t.Fatalf("CreateBucket failed: %v", err)
	}

	// Start 1 slow upload to occupy the single concurrency slot.
	done1 := make(chan error, 1)
	go func() {
		_, err := svc.Upload(ctx, "cap", "one.txt", "text/plain", strings.NewReader("first"))
		done1 <- err
	}()
	time.Sleep(15 * time.Millisecond)

	// Second upload with short timeout should abort waiting on semaphore.
	shortCtx, cancel := context.WithTimeout(ctx, 15*time.Millisecond)
	defer cancel()
	if _, err := svc.Upload(shortCtx, "cap", "two.txt", "text/plain", strings.NewReader("second")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded while upload semaphore full, got %v", err)
	}
	if err := <-done1; err != nil {
		t.Fatalf("first upload failed: %v", err)
	}
}

func TestBlobCacheLRUEviction(t *testing.T) {
	c := newBlobCache(10, 6)
	ctx := context.Background()

	load := func(val string) func(context.Context) ([]byte, error) {
		return func(context.Context) ([]byte, error) {
			return []byte(val), nil
		}
	}

	// Insert k1 (5 bytes) and k2 (5 bytes) -> total 10 bytes, 2 entries.
	if _, err := c.getOrLoad(ctx, blobCacheKey{sha256: "k1"}, load("11111")); err != nil {
		t.Fatal(err)
	}
	if _, err := c.getOrLoad(ctx, blobCacheKey{sha256: "k2"}, load("22222")); err != nil {
		t.Fatal(err)
	}
	// Touch k1 so k2 becomes least-recently-used.
	if _, err := c.getOrLoad(ctx, blobCacheKey{sha256: "k1"}, load("SHOULD_NOT_RUN")); err != nil {
		t.Fatal(err)
	}
	// Insert k3 (5 bytes) -> must evict k2 (keeping k1 and k3, 10 bytes total).
	if _, err := c.getOrLoad(ctx, blobCacheKey{sha256: "k3"}, load("33333")); err != nil {
		t.Fatal(err)
	}

	hits, misses, bytesUsed, entries := c.stats()
	if hits != 1 || misses != 3 || bytesUsed != 10 || entries != 2 {
		t.Fatalf("unexpected stats after eviction: hits=%d misses=%d bytes=%d entries=%d", hits, misses, bytesUsed, entries)
	}
	if _, ok := c.entries[blobCacheKey{sha256: "k2"}]; ok {
		t.Fatal("expected k2 to be evicted as LRU")
	}
	if _, ok := c.entries[blobCacheKey{sha256: "k1"}]; !ok {
		t.Fatal("expected k1 to remain in cache")
	}
}
