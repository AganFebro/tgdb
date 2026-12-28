package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"

	"tgdb/internal/auth"
	"tgdb/internal/types"
)

const maxJSONBodyBytes = 16 * 1024 * 1024

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	trName := ""
	if s.tr != nil {
		trName = s.tr.Name()
	}
	tables := 0
	if s.eng != nil {
		tables = len(s.eng.ListTables())
		if trName == "" {
			trName = s.eng.Stats().TransportName
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":    "ok",
		"transport": trName,
		"tables":    tables,
	})
}

// --- Admin v1 ---

func (s *Server) handleAdminListTables(w http.ResponseWriter, r *http.Request) {
	if _, err := s.requireService(r); err != nil {
		writeError(w, err)
		return
	}
	tables := s.eng.ListTables()
	if tables == nil {
		tables = []*types.TableSchema{}
	}
	writeJSON(w, http.StatusOK, tables)
}

func (s *Server) handleAdminCreateTable(w http.ResponseWriter, r *http.Request) {
	if _, err := s.requireService(r); err != nil {
		writeError(w, err)
		return
	}
	var sc types.TableSchema
	if err := decodeJSONBody(r, &sc); err != nil {
		writeError(w, err)
		return
	}
	created, err := s.eng.CreateTable(r.Context(), sc)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, created)
}

func (s *Server) handleAdminGetTable(w http.ResponseWriter, r *http.Request) {
	if _, err := s.requireService(r); err != nil {
		writeError(w, err)
		return
	}
	name := r.PathValue("name")
	sc, err := s.eng.GetTable(name)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, sc)
}

func (s *Server) handleAdminAlterTable(w http.ResponseWriter, r *http.Request) {
	if _, err := s.requireService(r); err != nil {
		writeError(w, err)
		return
	}
	name := r.PathValue("name")
	var patch types.SchemaPatch
	if err := decodeJSONBody(r, &patch); err != nil {
		writeError(w, err)
		return
	}
	updated, err := s.eng.AlterTable(r.Context(), name, patch)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, updated)
}

func (s *Server) handleAdminDropTable(w http.ResponseWriter, r *http.Request) {
	if _, err := s.requireService(r); err != nil {
		writeError(w, err)
		return
	}
	name := r.PathValue("name")
	if err := s.eng.DropTable(r.Context(), name); err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": name})
}

func (s *Server) handleAdminCheckpoint(w http.ResponseWriter, r *http.Request) {
	if _, err := s.requireService(r); err != nil {
		writeError(w, err)
		return
	}
	if err := s.eng.CheckpointNow(r.Context()); err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status": "ok",
		"stats":  s.eng.Stats(),
	})
}

func (s *Server) handleAdminStats(w http.ResponseWriter, r *http.Request) {
	if _, err := s.requireService(r); err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, s.eng.Stats())
}

// --- PostgREST-style REST v1 ---

func (s *Server) handleRestSelect(w http.ResponseWriter, r *http.Request) {
	role, err := s.authenticate(r)
	if err != nil {
		writeError(w, err)
		return
	}
	table := r.PathValue("table")
	sc, err := s.eng.GetTable(table)
	if err != nil {
		writeError(w, err)
		return
	}
	if s.authn != nil && !s.authn.CanReadTable(role, sc) {
		writeError(w, types.ErrForbidden)
		return
	}

	plan, err := parseQueryPlan(table, sc, r)
	if err != nil {
		writeError(w, err)
		return
	}
	ctx := auth.WithRole(r.Context(), role)
	res, err := s.eng.Query(ctx, plan)
	if err != nil {
		writeError(w, err)
		return
	}

	out := make([]map[string]any, 0, len(res.Rows))
	for i := range res.Rows {
		out = append(out, res.Rows[i].ToPublicMap(plan.Select))
	}

	w.Header().Set("X-Total-Count", strconv.Itoa(res.TotalCount))
	if len(out) == 0 {
		w.Header().Set("Content-Range", fmt.Sprintf("*/%d", res.TotalCount))
	} else {
		start := plan.Offset
		end := start + len(out) - 1
		w.Header().Set("Content-Range", fmt.Sprintf("%d-%d/%d", start, end, res.TotalCount))
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleRestInsert(w http.ResponseWriter, r *http.Request) {
	role, err := s.authenticate(r)
	if err != nil {
		writeError(w, err)
		return
	}
	table := r.PathValue("table")
	sc, err := s.eng.GetTable(table)
	if err != nil {
		writeError(w, err)
		return
	}
	if s.authn != nil && !s.authn.CanWriteTable(role, sc) {
		writeError(w, types.ErrForbidden)
		return
	}

	opts, err := parseWriteOpts(r, false)
	if err != nil {
		writeError(w, err)
		return
	}

	rowsInput, err := decodeInsertBody(r)
	if err != nil {
		writeError(w, err)
		return
	}

	ctx := auth.WithRole(r.Context(), role)
	inserted, err := s.eng.Insert(ctx, table, rowsInput, opts)
	if err != nil {
		writeError(w, err)
		return
	}

	if hasPrefer(r, "return=minimal") {
		w.WriteHeader(http.StatusCreated)
		return
	}
	out := make([]map[string]any, 0, len(inserted))
	for i := range inserted {
		out = append(out, inserted[i].ToPublicMap(nil))
	}
	writeJSON(w, http.StatusCreated, out)
}

func (s *Server) handleRestUpdate(w http.ResponseWriter, r *http.Request) {
	role, err := s.authenticate(r)
	if err != nil {
		writeError(w, err)
		return
	}
	table := r.PathValue("table")
	sc, err := s.eng.GetTable(table)
	if err != nil {
		writeError(w, err)
		return
	}
	if s.authn != nil && !s.authn.CanWriteTable(role, sc) {
		writeError(w, types.ErrForbidden)
		return
	}

	filters, err := parseFilters(sc, r.URL.Query())
	if err != nil {
		writeError(w, err)
		return
	}
	if len(filters) == 0 && !strings.EqualFold(r.URL.Query().Get("all"), "true") {
		writeError(w, fmt.Errorf("%w: PATCH requires at least one filter parameter (or pass ?all=true)", types.ErrValidation))
		return
	}

	opts, err := parseWriteOpts(r, true)
	if err != nil {
		writeError(w, err)
		return
	}

	bodyBytes, err := readLimitedBody(r)
	if err != nil {
		writeError(w, err)
		return
	}
	patch, err := types.DecodeJSONMap(bodyBytes)
	if err != nil {
		writeError(w, fmt.Errorf("%w: invalid json patch object: %v", types.ErrValidation, err))
		return
	}

	ctx := auth.WithRole(r.Context(), role)
	updated, err := s.eng.Update(ctx, table, filters, patch, opts)
	if err != nil {
		writeError(w, err)
		return
	}

	if hasPrefer(r, "return=minimal") {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	out := make([]map[string]any, 0, len(updated))
	for i := range updated {
		out = append(out, updated[i].ToPublicMap(nil))
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleRestDelete(w http.ResponseWriter, r *http.Request) {
	role, err := s.authenticate(r)
	if err != nil {
		writeError(w, err)
		return
	}
	table := r.PathValue("table")
	sc, err := s.eng.GetTable(table)
	if err != nil {
		writeError(w, err)
		return
	}
	if s.authn != nil && !s.authn.CanWriteTable(role, sc) {
		writeError(w, types.ErrForbidden)
		return
	}

	filters, err := parseFilters(sc, r.URL.Query())
	if err != nil {
		writeError(w, err)
		return
	}
	if len(filters) == 0 && !strings.EqualFold(r.URL.Query().Get("all"), "true") {
		writeError(w, fmt.Errorf("%w: DELETE requires at least one filter parameter (or pass ?all=true)", types.ErrValidation))
		return
	}

	opts, err := parseWriteOpts(r, false)
	if err != nil {
		writeError(w, err)
		return
	}

	ctx := auth.WithRole(r.Context(), role)
	deleted, err := s.eng.Delete(ctx, table, filters, opts)
	if err != nil {
		writeError(w, err)
		return
	}

	if hasPrefer(r, "return=minimal") {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	out := make([]map[string]any, 0, len(deleted))
	for i := range deleted {
		out = append(out, deleted[i].ToPublicMap(nil))
	}
	writeJSON(w, http.StatusOK, out)
}

// --- Storage v1 ---

func (s *Server) ensureStorage(w http.ResponseWriter) bool {
	if s.store == nil {
		writeError(w, fmt.Errorf("%w: storage service not configured", types.ErrNotFound))
		return false
	}
	return true
}

func (s *Server) handleStorageListBuckets(w http.ResponseWriter, r *http.Request) {
	if !s.ensureStorage(w) {
		return
	}
	if _, err := s.authenticate(r); err != nil {
		writeError(w, err)
		return
	}
	buckets, err := s.store.ListBuckets(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, buckets)
}

func (s *Server) handleStorageCreateBucket(w http.ResponseWriter, r *http.Request) {
	if !s.ensureStorage(w) {
		return
	}
	if _, err := s.requireService(r); err != nil {
		writeError(w, err)
		return
	}
	var req struct {
		Name   string `json:"name"`
		Public bool   `json:"public"`
	}
	if err := decodeJSONBody(r, &req); err != nil {
		writeError(w, err)
		return
	}
	b, err := s.store.CreateBucket(r.Context(), req.Name, req.Public)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, b)
}

func (s *Server) handleStorageDeleteBucket(w http.ResponseWriter, r *http.Request) {
	if !s.ensureStorage(w) {
		return
	}
	if _, err := s.requireService(r); err != nil {
		writeError(w, err)
		return
	}
	bucket := r.PathValue("bucket")
	if err := s.store.DeleteBucket(r.Context(), bucket); err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": bucket})
}

func (s *Server) handleStorageListObjects(w http.ResponseWriter, r *http.Request) {
	if !s.ensureStorage(w) {
		return
	}
	bucket := r.PathValue("bucket")
	b, err := s.store.GetBucket(r.Context(), bucket)
	if err != nil {
		writeError(w, err)
		return
	}
	if !b.Public {
		if _, err := s.authenticate(r); err != nil {
			writeError(w, err)
			return
		}
	}
	prefix := r.URL.Query().Get("prefix")
	objs, err := s.store.ListObjects(r.Context(), bucket, prefix)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, objs)
}

func (s *Server) handleStorageUploadObject(w http.ResponseWriter, r *http.Request) {
	if !s.ensureStorage(w) {
		return
	}
	if _, err := s.authenticate(r); err != nil {
		writeError(w, err)
		return
	}
	bucket := r.PathValue("bucket")
	objPath := r.PathValue("path")

	ct := r.Header.Get("Content-Type")
	var reader io.Reader = r.Body
	var uploadCT = ct

	if strings.HasPrefix(strings.ToLower(ct), "multipart/form-data") {
		mr, err := r.MultipartReader()
		if err != nil {
			writeError(w, fmt.Errorf("%w: invalid multipart body: %v", types.ErrValidation, err))
			return
		}
		var found bool
		for {
			part, err := mr.NextPart()
			if err == io.EOF {
				break
			}
			if err != nil {
				writeError(w, fmt.Errorf("%w: reading multipart body: %v", types.ErrValidation, err))
				return
			}
			if part.FormName() == "file" {
				defer part.Close()
				found = true
				reader = part
				uploadCT = part.Header.Get("Content-Type")
				if uploadCT == "application/octet-stream" {
					// Allow storage.Upload to sniff when multipart default is generic.
					uploadCT = ""
				}
				break
			}
			_ = part.Close()
		}
		if !found {
			writeError(w, fmt.Errorf("%w: multipart upload missing 'file' field", types.ErrValidation))
			return
		}
	}

	obj, err := s.store.Upload(r.Context(), bucket, objPath, uploadCT, reader)
	if err != nil {
		writeError(w, err)
		return
	}
	status := http.StatusCreated
	if r.Method == http.MethodPut {
		status = http.StatusOK
	}
	writeJSON(w, status, obj)
}

func (s *Server) handleStorageDownloadObject(w http.ResponseWriter, r *http.Request) {
	if !s.ensureStorage(w) {
		return
	}
	bucket := r.PathValue("bucket")
	objPath := r.PathValue("path")

	b, err := s.store.GetBucket(r.Context(), bucket)
	if err != nil {
		writeError(w, err)
		return
	}
	if !b.Public {
		if _, err := s.authenticate(r); err != nil {
			writeError(w, err)
			return
		}
	}

	obj, rc, err := s.store.Download(r.Context(), bucket, objPath)
	if err != nil {
		writeError(w, err)
		return
	}
	defer rc.Close()

	if obj.ContentType != "" {
		w.Header().Set("Content-Type", obj.ContentType)
	}
	w.Header().Set("Content-Length", strconv.FormatInt(obj.Size, 10))
	if obj.SHA256 != "" {
		w.Header().Set("ETag", `"`+obj.SHA256+`"`)
	}
	w.WriteHeader(http.StatusOK)
	_, _ = io.Copy(w, rc)
}

func (s *Server) handleStorageDeleteObject(w http.ResponseWriter, r *http.Request) {
	if !s.ensureStorage(w) {
		return
	}
	if _, err := s.authenticate(r); err != nil {
		writeError(w, err)
		return
	}
	bucket := r.PathValue("bucket")
	objPath := r.PathValue("path")
	if err := s.store.DeleteObject(r.Context(), bucket, objPath); err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": bucket + "/" + strings.TrimPrefix(objPath, "/")})
}

// --- Realtime v1 ---

func (s *Server) authorizeRealtime(r *http.Request) (string, error) {
	role, err := s.authenticate(r)
	if err != nil {
		return "", err
	}
	table := strings.TrimSpace(r.URL.Query().Get("table"))
	if table == "" {
		table = "*"
	}
	if role != auth.RoleService {
		if table == "*" {
			return "", types.ErrForbidden
		}
		sc, err := s.eng.GetTable(table)
		if err != nil {
			return "", types.ErrForbidden
		}
		if s.authn != nil && !s.authn.CanReadTable(role, sc) {
			return "", types.ErrForbidden
		}
	}
	return table, nil
}

func (s *Server) handleRealtimeSSE(w http.ResponseWriter, r *http.Request) {
	if s.rt == nil {
		writeError(w, fmt.Errorf("%w: realtime hub not configured", types.ErrNotFound))
		return
	}
	table, err := s.authorizeRealtime(r)
	if err != nil {
		writeError(w, err)
		return
	}
	s.rt.ServeSSE(w, r, table)
}

func (s *Server) handleRealtimeWS(w http.ResponseWriter, r *http.Request) {
	if s.rt == nil {
		writeError(w, fmt.Errorf("%w: realtime hub not configured", types.ErrNotFound))
		return
	}
	table, err := s.authorizeRealtime(r)
	if err != nil {
		writeError(w, err)
		return
	}
	s.rt.ServeWS(w, r, table)
}

// --- JSON decoding helpers ---

func readLimitedBody(r *http.Request) ([]byte, error) {
	if r.Body == nil {
		return nil, fmt.Errorf("%w: empty request body", types.ErrValidation)
	}
	data, err := io.ReadAll(io.LimitReader(r.Body, maxJSONBodyBytes+1))
	if err != nil {
		return nil, fmt.Errorf("%w: failed to read body: %v", types.ErrValidation, err)
	}
	if len(data) > maxJSONBodyBytes {
		return nil, types.ErrPayloadTooLarge
	}
	return data, nil
}

func decodeJSONBody(r *http.Request, dst any) error {
	data, err := readLimitedBody(r)
	if err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("%w: invalid json: %v", types.ErrValidation, err)
	}
	return nil
}

func decodeInsertBody(r *http.Request) ([]map[string]any, error) {
	data, err := readLimitedBody(r)
	if err != nil {
		return nil, err
	}
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return nil, fmt.Errorf("%w: empty json body", types.ErrValidation)
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()

	switch trimmed[0] {
	case '[':
		var arr []map[string]any
		if err := dec.Decode(&arr); err != nil {
			return nil, fmt.Errorf("%w: invalid json array: %v", types.ErrValidation, err)
		}
		if len(arr) == 0 {
			return nil, fmt.Errorf("%w: insert array cannot be empty", types.ErrValidation)
		}
		return arr, nil
	case '{':
		var obj map[string]any
		if err := dec.Decode(&obj); err != nil {
			return nil, fmt.Errorf("%w: invalid json object: %v", types.ErrValidation, err)
		}
		return []map[string]any{obj}, nil
	default:
		return nil, fmt.Errorf("%w: body must be a JSON object or array of objects", types.ErrValidation)
	}
}
