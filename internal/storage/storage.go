package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"tgdb/internal/crypto"
	"tgdb/internal/transport"
	"tgdb/internal/types"
)

const (
	// BucketsTable is the system table storing bucket metadata.
	BucketsTable = "_storage_buckets"
	// ObjectsTable is the system table storing object metadata.
	ObjectsTable = "_storage_objects"

	defaultBlobCacheMB          = 64
	defaultMaxCacheItemBytes    = 2 * 1024 * 1024 // 2 MiB
	defaultMaxUploadConcurrency = 8
)

var validBucketNameRe = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$`)

// ServiceConfig configures caching, upload concurrency, and optional AES-256-GCM
// encryption at rest for the object storage Service.
type ServiceConfig struct {
	BlobCacheMB          int             // RAM-only LRU blob cache cap in MB (default 64; 0 disables)
	MaxCacheItemBytes    int             // single-item admission cap (default 2 MiB)
	MaxUploadConcurrency int             // concurrent upload semaphore (default 8)
	KeyRing              *crypto.KeyRing // optional AES-256-GCM blob encryption
}

// Service provides bucket and object storage backed by Telegram blobs and TGDB metadata tables.
type Service struct {
	eng       types.Engine
	tr        transport.Transport
	cfg       ServiceConfig
	cache     *blobCache
	uploadSem chan struct{}

	initMu sync.Mutex
	ready  bool
}

// NewService creates a new object storage Service with default settings
// (64 MB RAM LRU blob cache, 2 MiB admission cap, 8 concurrent uploads).
func NewService(eng types.Engine, tr transport.Transport) *Service {
	return NewServiceWithConfig(eng, tr, ServiceConfig{
		BlobCacheMB:          defaultBlobCacheMB,
		MaxCacheItemBytes:    defaultMaxCacheItemBytes,
		MaxUploadConcurrency: defaultMaxUploadConcurrency,
	})
}

// NewServiceWithConfig creates a new object storage Service with custom settings.
// Set BlobCacheMB to 0 to disable the RAM LRU blob cache.
func NewServiceWithConfig(eng types.Engine, tr transport.Transport, cfg ServiceConfig) *Service {
	if cfg.MaxCacheItemBytes <= 0 {
		cfg.MaxCacheItemBytes = defaultMaxCacheItemBytes
	}
	if cfg.MaxUploadConcurrency <= 0 {
		cfg.MaxUploadConcurrency = defaultMaxUploadConcurrency
	}
	var cache *blobCache
	if cfg.BlobCacheMB > 0 {
		cache = newBlobCache(int64(cfg.BlobCacheMB)*1024*1024, cfg.MaxCacheItemBytes)
	}
	return &Service{
		eng:       eng,
		tr:        tr,
		cfg:       cfg,
		cache:     cache,
		uploadSem: make(chan struct{}, cfg.MaxUploadConcurrency),
	}
}

// CacheStats returns RAM blob cache hit/miss counters, bytes used, and entry count.
func (s *Service) CacheStats() (hits, misses uint64, bytesUsed int64, entries int) {
	if s == nil || s.cache == nil {
		return 0, 0, 0, 0
	}
	return s.cache.stats()
}

func bucketsSchema() types.TableSchema {
	return types.TableSchema{
		Name:   BucketsTable,
		Strict: true,
		ACL:    types.TableACL{PublicRead: false, PublicWrite: false},
		Columns: []types.ColumnDef{
			{Name: "name", Type: types.ColString, PrimaryKey: true, NotNull: true, Unique: true},
			{Name: "public", Type: types.ColBool, NotNull: true, Default: false},
			{Name: "created_at", Type: types.ColInt, NotNull: true},
		},
	}
}

func objectsSchema() types.TableSchema {
	return types.TableSchema{
		Name:   ObjectsTable,
		Strict: true,
		ACL:    types.TableACL{PublicRead: false, PublicWrite: false},
		Columns: []types.ColumnDef{
			{Name: "id", Type: types.ColString, PrimaryKey: true, NotNull: true, Unique: true},
			{Name: "bucket", Type: types.ColString, NotNull: true, Index: true},
			{Name: "path", Type: types.ColString, NotNull: true},
			{Name: "content_type", Type: types.ColString, NotNull: true},
			{Name: "size", Type: types.ColInt, NotNull: true},
			{Name: "sha256", Type: types.ColString, NotNull: true},
			{Name: "encrypted", Type: types.ColBool, Default: false},
			{Name: "key_id", Type: types.ColString, Default: ""},
			{Name: "ref_json", Type: types.ColString, NotNull: true},
			{Name: "created_at", Type: types.ColInt, NotNull: true},
			{Name: "updated_at", Type: types.ColInt, NotNull: true},
		},
	}
}

func (s *Service) ensureTables(ctx context.Context) error {
	s.initMu.Lock()
	defer s.initMu.Unlock()
	if s.ready {
		return nil
	}

	if _, err := s.eng.GetTable(BucketsTable); err != nil {
		if !errors.Is(err, types.ErrTableNotFound) {
			return err
		}
		if _, err := s.eng.CreateTable(ctx, bucketsSchema()); err != nil && !errors.Is(err, types.ErrTableExists) {
			return fmt.Errorf("create %s: %w", BucketsTable, err)
		}
	}

	if tbl, err := s.eng.GetTable(ObjectsTable); err != nil {
		if !errors.Is(err, types.ErrTableNotFound) {
			return err
		}
		if _, err := s.eng.CreateTable(ctx, objectsSchema()); err != nil && !errors.Is(err, types.ErrTableExists) {
			return fmt.Errorf("create %s: %w", ObjectsTable, err)
		}
	} else {
		var addCols []types.ColumnDef
		if tbl.ColumnByName("encrypted") == nil {
			addCols = append(addCols, types.ColumnDef{Name: "encrypted", Type: types.ColBool, Default: false})
		}
		if tbl.ColumnByName("key_id") == nil {
			addCols = append(addCols, types.ColumnDef{Name: "key_id", Type: types.ColString, Default: ""})
		}
		if len(addCols) > 0 {
			if _, err := s.eng.AlterTable(ctx, ObjectsTable, types.SchemaPatch{AddColumns: addCols}); err != nil {
				return fmt.Errorf("migrate %s: %w", ObjectsTable, err)
			}
		}
	}

	s.ready = true
	return nil
}

func validateBucketName(name string) error {
	if !validBucketNameRe.MatchString(name) {
		return fmt.Errorf("%w: invalid bucket name %q", types.ErrValidation, name)
	}
	return nil
}

const maxObjectPathBytes = 1024

func cleanObjectPath(objPath string) (string, error) {
	if len(objPath) > maxObjectPathBytes {
		return "", fmt.Errorf("%w: object path exceeds maximum length of %d bytes", types.ErrValidation, maxObjectPathBytes)
	}
	for _, r := range objPath {
		if r == '\\' || r < 0x20 || r == 0x7f {
			return "", fmt.Errorf("%w: invalid object path %q", types.ErrValidation, objPath)
		}
	}
	trimmed := strings.TrimPrefix(strings.TrimSpace(objPath), "/")
	if trimmed == "" {
		return "", fmt.Errorf("%w: object path cannot be empty", types.ErrValidation)
	}
	for _, seg := range strings.Split(trimmed, "/") {
		if seg == ".." {
			return "", fmt.Errorf("%w: invalid path traversal in %q", types.ErrValidation, objPath)
		}
	}
	cleaned := strings.TrimPrefix(path.Clean("/"+trimmed), "/")
	if cleaned == "" || cleaned == "." {
		return "", fmt.Errorf("%w: invalid object path %q", types.ErrValidation, objPath)
	}
	return cleaned, nil
}

func blobAAD(bucket, cleanPath string) []byte {
	return []byte("blob_v1|" + bucket + "|" + cleanPath)
}

// CreateBucket creates a new storage bucket.
func (s *Service) CreateBucket(ctx context.Context, name string, public bool) (*types.StorageBucket, error) {
	if err := validateBucketName(name); err != nil {
		return nil, err
	}
	if err := s.ensureTables(ctx); err != nil {
		return nil, err
	}
	if _, err := s.GetBucket(ctx, name); err == nil {
		return nil, fmt.Errorf("%w: bucket %q already exists", types.ErrConflict, name)
	} else if !errors.Is(err, types.ErrNotFound) {
		return nil, err
	}

	now := time.Now().UnixMilli()
	row := map[string]any{
		"name":       name,
		"public":     public,
		"created_at": now,
	}
	if _, err := s.eng.Insert(ctx, BucketsTable, []map[string]any{row}, types.WriteOpts{
		Durability: types.DurabilitySync,
	}); err != nil {
		return nil, err
	}
	return &types.StorageBucket{
		Name:      name,
		Public:    public,
		CreatedAt: now,
	}, nil
}

// GetBucket fetches a bucket by name.
func (s *Service) GetBucket(ctx context.Context, name string) (*types.StorageBucket, error) {
	if err := validateBucketName(name); err != nil {
		return nil, err
	}
	if err := s.ensureTables(ctx); err != nil {
		return nil, err
	}
	res, err := s.eng.Query(ctx, types.QueryPlan{
		Table: BucketsTable,
		Filters: []types.FilterCondition{
			{Column: "name", Op: types.OpEq, Value: types.StringValue(name)},
		},
		Limit: 1,
	})
	if err != nil {
		return nil, err
	}
	if len(res.Rows) == 0 {
		return nil, fmt.Errorf("%w: bucket %q", types.ErrNotFound, name)
	}
	b := rowToBucket(res.Rows[0])
	return &b, nil
}

// ListBuckets returns all storage buckets sorted by name.
func (s *Service) ListBuckets(ctx context.Context) ([]types.StorageBucket, error) {
	if err := s.ensureTables(ctx); err != nil {
		return nil, err
	}
	res, err := s.eng.Query(ctx, types.QueryPlan{
		Table:   BucketsTable,
		OrderBy: []types.OrderSpec{{Column: "name"}},
	})
	if err != nil {
		return nil, err
	}
	out := make([]types.StorageBucket, 0, len(res.Rows))
	for _, r := range res.Rows {
		out = append(out, rowToBucket(r))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// DeleteBucket deletes a bucket and any objects contained within it.
func (s *Service) DeleteBucket(ctx context.Context, name string) error {
	if _, err := s.GetBucket(ctx, name); err != nil {
		return err
	}

	objs, err := s.ListObjects(ctx, name, "")
	if err != nil {
		return err
	}
	for _, obj := range objs {
		if err := s.DeleteObject(ctx, name, obj.Path); err != nil && !errors.Is(err, types.ErrNotFound) {
			return err
		}
	}

	_, err = s.eng.Delete(ctx, BucketsTable, []types.FilterCondition{
		{Column: "name", Op: types.OpEq, Value: types.StringValue(name)},
	}, types.WriteOpts{Durability: types.DurabilitySync})
	return err
}

// HeadObject performs a fast metadata-only lookup from _storage_objects without
// hitting Telegram (enabling early ETag / 304 Not Modified responses).
func (s *Service) HeadObject(ctx context.Context, bucket, objPath string) (*types.StorageObject, error) {
	if err := validateBucketName(bucket); err != nil {
		return nil, err
	}
	cleanPath, err := cleanObjectPath(objPath)
	if err != nil {
		return nil, err
	}
	if err := s.ensureTables(ctx); err != nil {
		return nil, err
	}
	return s.getObject(ctx, bucket+"/"+cleanPath)
}

// Upload stores or overwrites an object in bucket at objPath.
func (s *Service) Upload(ctx context.Context, bucket, objPath, contentType string, r io.Reader) (*types.StorageObject, error) {
	select {
	case s.uploadSem <- struct{}{}:
		defer func() { <-s.uploadSem }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	if _, err := s.GetBucket(ctx, bucket); err != nil {
		return nil, err
	}
	cleanPath, err := cleanObjectPath(objPath)
	if err != nil {
		return nil, err
	}
	if r == nil {
		r = bytes.NewReader(nil)
	}

	maxBytes := s.tr.MaxBlobBytes()
	if maxBytes <= 0 {
		maxBytes = transport.SafeBotAPIMaxBlobBytes
	}

	hasher := sha256.New()
	limited := io.LimitReader(r, int64(maxBytes)+1)
	data, err := io.ReadAll(io.TeeReader(limited, hasher))
	if err != nil {
		return nil, fmt.Errorf("read upload stream: %w", err)
	}
	if len(data) > maxBytes {
		return nil, fmt.Errorf("%w: object size exceeds %d bytes", types.ErrPayloadTooLarge, maxBytes)
	}

	ct := strings.TrimSpace(contentType)
	if ct == "" {
		if len(data) > 0 {
			ct = http.DetectContentType(data)
		} else {
			ct = "application/octet-stream"
		}
	}

	id := bucket + "/" + cleanPath
	sum := hex.EncodeToString(hasher.Sum(nil))
	now := time.Now().UnixMilli()
	plaintextSize := int64(len(data))

	// Check for existing object to support overwrite + cleanup of old blob.
	existing, lookupErr := s.getObject(ctx, id)
	if lookupErr != nil && !errors.Is(lookupErr, types.ErrNotFound) {
		return nil, lookupErr
	}

	uploadBytes := data
	encrypted := false
	keyID := ""
	if s.cfg.KeyRing.Enabled() {
		kid, encBytes, err := s.cfg.KeyRing.Encrypt("blob", blobAAD(bucket, cleanPath), data)
		if err != nil {
			return nil, fmt.Errorf("encrypt blob: %w", err)
		}
		if len(encBytes) > maxBytes {
			return nil, fmt.Errorf("%w: encrypted object size exceeds %d bytes", types.ErrPayloadTooLarge, maxBytes)
		}
		uploadBytes = encBytes
		encrypted = true
		keyID = kid
	}

	caption := fmt.Sprintf("tgdb_blob:%s:%s", id, sum[:12])
	newRef, err := s.tr.UploadBlob(ctx, s.eng.StorageTopicID(), path.Base(cleanPath), bytes.NewReader(uploadBytes), caption)
	if err != nil {
		return nil, err
	}

	refBytes, err := json.Marshal(newRef)
	if err != nil {
		_ = s.tr.DeleteRow(ctx, newRef)
		return nil, err
	}

	var createdAt int64
	if existing != nil {
		createdAt = existing.CreatedAt
		patch := map[string]any{
			"content_type": ct,
			"size":         plaintextSize,
			"sha256":       sum,
			"encrypted":    encrypted,
			"key_id":       keyID,
			"ref_json":     string(refBytes),
			"updated_at":   now,
		}
		if _, err := s.eng.Update(ctx, ObjectsTable, []types.FilterCondition{
			{Column: "id", Op: types.OpEq, Value: types.StringValue(id)},
		}, patch, types.WriteOpts{Durability: types.DurabilitySync}); err != nil {
			_ = s.tr.DeleteRow(ctx, newRef)
			return nil, err
		}
		// Best-effort cleanup of replaced Telegram blob message.
		if existing.Ref.MsgID != 0 && existing.Ref.MsgID != newRef.MsgID {
			_ = s.tr.DeleteRow(ctx, existing.Ref)
		}
	} else {
		createdAt = now
		row := map[string]any{
			"id":           id,
			"bucket":       bucket,
			"path":         cleanPath,
			"content_type": ct,
			"size":         plaintextSize,
			"sha256":       sum,
			"encrypted":    encrypted,
			"key_id":       keyID,
			"ref_json":     string(refBytes),
			"created_at":   createdAt,
			"updated_at":   now,
		}
		if _, err := s.eng.Insert(ctx, ObjectsTable, []map[string]any{row}, types.WriteOpts{
			Durability: types.DurabilitySync,
		}); err != nil {
			_ = s.tr.DeleteRow(ctx, newRef)
			return nil, err
		}
	}

	return &types.StorageObject{
		ID:          id,
		Bucket:      bucket,
		Path:        cleanPath,
		ContentType: ct,
		Size:        plaintextSize,
		SHA256:      sum,
		Encrypted:   encrypted,
		KeyID:       keyID,
		Ref:         newRef,
		CreatedAt:   createdAt,
		UpdatedAt:   now,
	}, nil
}

// Download looks up object metadata and returns a ReadCloser streaming its content.
// When the RAM LRU cache is enabled, immutable (sha256, key_id) entries up to
// MaxCacheItemBytes are cached in memory and cold misses are singleflight-deduplicated.
func (s *Service) Download(ctx context.Context, bucket, objPath string) (*types.StorageObject, io.ReadCloser, error) {
	obj, err := s.HeadObject(ctx, bucket, objPath)
	if err != nil {
		return nil, nil, err
	}

	fetchAndDecrypt := func(loadCtx context.Context) ([]byte, error) {
		rc, err := s.tr.DownloadBlob(loadCtx, obj.Ref)
		if err != nil {
			return nil, err
		}
		raw, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil {
			return nil, err
		}
		if obj.Encrypted {
			pt, err := s.cfg.KeyRing.Decrypt("blob", obj.KeyID, blobAAD(obj.Bucket, obj.Path), raw)
			if err != nil {
				return nil, fmt.Errorf("decrypt blob: %w", err)
			}
			raw = pt
		}
		return raw, nil
	}

	// Cache disabled: stream directly when unencrypted, or decrypt in memory when encrypted.
	if s.cache == nil {
		if !obj.Encrypted {
			rc, err := s.tr.DownloadBlob(ctx, obj.Ref)
			if err != nil {
				return nil, nil, err
			}
			return obj, rc, nil
		}
		pt, err := fetchAndDecrypt(ctx)
		if err != nil {
			return nil, nil, err
		}
		return obj, io.NopCloser(bytes.NewReader(pt)), nil
	}

	// Admission bypass for oversized unencrypted blobs: stream directly to avoid RAM spikes.
	if !obj.Encrypted && obj.Size > int64(s.cfg.MaxCacheItemBytes) {
		s.cache.recordMiss()
		rc, err := s.tr.DownloadBlob(ctx, obj.Ref)
		if err != nil {
			return nil, nil, err
		}
		return obj, rc, nil
	}

	key := blobCacheKey{sha256: obj.SHA256, keyID: obj.KeyID}
	data, err := s.cache.getOrLoad(ctx, key, fetchAndDecrypt)
	if err != nil {
		return nil, nil, err
	}
	return obj, io.NopCloser(bytes.NewReader(data)), nil
}

// ListObjects lists all objects in bucket matching an optional path prefix.
func (s *Service) ListObjects(ctx context.Context, bucket, prefix string) ([]types.StorageObject, error) {
	if _, err := s.GetBucket(ctx, bucket); err != nil {
		return nil, err
	}
	res, err := s.eng.Query(ctx, types.QueryPlan{
		Table: ObjectsTable,
		Filters: []types.FilterCondition{
			{Column: "bucket", Op: types.OpEq, Value: types.StringValue(bucket)},
		},
		OrderBy: []types.OrderSpec{{Column: "path"}},
	})
	if err != nil {
		return nil, err
	}
	cleanPrefix := strings.TrimPrefix(prefix, "/")
	out := make([]types.StorageObject, 0, len(res.Rows))
	for _, r := range res.Rows {
		obj := rowToObject(r)
		if cleanPrefix != "" && !strings.HasPrefix(obj.Path, cleanPrefix) {
			continue
		}
		out = append(out, obj)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Path < out[j].Path })
	return out, nil
}

// DeleteObject removes the underlying blob and its metadata record.
func (s *Service) DeleteObject(ctx context.Context, bucket, objPath string) error {
	if err := validateBucketName(bucket); err != nil {
		return err
	}
	cleanPath, err := cleanObjectPath(objPath)
	if err != nil {
		return err
	}
	if err := s.ensureTables(ctx); err != nil {
		return err
	}
	id := bucket + "/" + cleanPath
	obj, err := s.getObject(ctx, id)
	if err != nil {
		return err
	}
	if obj.Ref.MsgID != 0 {
		if err := s.tr.DeleteRow(ctx, obj.Ref); err != nil && !errors.Is(err, types.ErrNotFound) {
			return err
		}
	}
	_, err = s.eng.Delete(ctx, ObjectsTable, []types.FilterCondition{
		{Column: "id", Op: types.OpEq, Value: types.StringValue(id)},
	}, types.WriteOpts{Durability: types.DurabilitySync})
	return err
}

func (s *Service) getObject(ctx context.Context, id string) (*types.StorageObject, error) {
	res, err := s.eng.Query(ctx, types.QueryPlan{
		Table: ObjectsTable,
		Filters: []types.FilterCondition{
			{Column: "id", Op: types.OpEq, Value: types.StringValue(id)},
		},
		Limit: 1,
	})
	if err != nil {
		return nil, err
	}
	if len(res.Rows) == 0 {
		return nil, fmt.Errorf("%w: object %q", types.ErrNotFound, id)
	}
	obj := rowToObject(res.Rows[0])
	return &obj, nil
}

func rowToBucket(r types.RowRecord) types.StorageBucket {
	return types.StorageBucket{
		Name:      r.Cols["name"].Str,
		Public:    r.Cols["public"].Bool,
		CreatedAt: r.Cols["created_at"].Int,
	}
}

func rowToObject(r types.RowRecord) types.StorageObject {
	var ref types.RowRef
	if raw := r.Cols["ref_json"].Str; raw != "" {
		_ = json.Unmarshal([]byte(raw), &ref)
	}
	var encrypted bool
	if v, ok := r.Cols["encrypted"]; ok && v.Kind == types.ValBool {
		encrypted = v.Bool
	}
	var keyID string
	if v, ok := r.Cols["key_id"]; ok && v.Kind == types.ValString {
		keyID = v.Str
	}
	return types.StorageObject{
		ID:          r.Cols["id"].Str,
		Bucket:      r.Cols["bucket"].Str,
		Path:        r.Cols["path"].Str,
		ContentType: r.Cols["content_type"].Str,
		Size:        r.Cols["size"].Int,
		SHA256:      r.Cols["sha256"].Str,
		Encrypted:   encrypted,
		KeyID:       keyID,
		Ref:         ref,
		CreatedAt:   r.Cols["created_at"].Int,
		UpdatedAt:   r.Cols["updated_at"].Int,
	}
}
