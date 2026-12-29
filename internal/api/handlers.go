package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"

	"tgdb/internal/auth"
	"tgdb/internal/types"
)

const (
	maxJSONBodyBytes    = 16 * 1024 * 1024
	maxJSONNestingDepth = 64
	maxBatchInsertRows  = 500
	maxTxOps            = 50
)

var jsonBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 4096)
		return &b
	},
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	trName := ""
	if s.tr != nil {
		trName = s.tr.Name()
	}
	tables := 0
	fenced := false
	if s.eng != nil {
		tables = len(s.eng.ListTables())
		st := s.eng.Stats()
		fenced = st.Fenced
		if trName == "" {
			trName = st.TransportName
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":    "ok",
		"transport": trName,
		"tables":    tables,
		"fenced":    fenced,
	})
}

func (s *Server) handleHealthLive(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"status": "live",
	})
}

func (s *Server) handleHealthReady(w http.ResponseWriter, r *http.Request) {
	trName := ""
	if s.tr != nil {
		trName = s.tr.Name()
	}
	tables := 0
	if s.eng != nil {
		st := s.eng.Stats()
		if st.Fenced {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{
				"status": "fenced",
				"fenced": true,
			})
			return
		}
		tables = len(s.eng.ListTables())
		if trName == "" {
			trName = st.TransportName
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":    "ready",
		"fenced":    false,
		"transport": trName,
		"tables":    tables,
	})
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if _, err := s.requireService(r); err != nil {
		writeError(w, err)
		return
	}
	s.cfg.Metrics.Handler().ServeHTTP(w, r)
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

func (s *Server) handleAdminRekey(w http.ResponseWriter, r *http.Request) {
	if _, err := s.requireService(r); err != nil {
		writeError(w, err)
		return
	}
	if err := s.eng.Rekey(r.Context()); err != nil {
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

	if res.TotalCount >= 0 {
		w.Header().Set("X-Total-Count", strconv.Itoa(res.TotalCount))
		if len(res.Rows) == 0 {
			w.Header().Set("Content-Range", fmt.Sprintf("*/%d", res.TotalCount))
		} else {
			start := plan.Offset
			end := start + len(res.Rows) - 1
			w.Header().Set("Content-Range", fmt.Sprintf("%d-%d/%d", start, end, res.TotalCount))
		}
	} else {
		if len(res.Rows) == 0 {
			w.Header().Set("Content-Range", "*/*")
		} else {
			start := plan.Offset
			end := start + len(res.Rows) - 1
			w.Header().Set("Content-Range", fmt.Sprintf("%d-%d/*", start, end))
		}
	}

	// Stream JSON array directly via AppendRowJSON + pooled buffer (zero intermediate maps).
	bufPtr := jsonBufPool.Get().(*[]byte)
	buf := (*bufPtr)[:0]
	buf = append(buf, '[')
	for i := range res.Rows {
		if i > 0 {
			buf = append(buf, ',')
		}
		buf = types.AppendRowJSON(buf, res.Rows[i].Cols, plan.Select)
	}
	buf = append(buf, ']')

	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(buf)

	if cap(buf) <= 1<<20 {
		*bufPtr = buf[:0]
		jsonBufPool.Put(bufPtr)
	}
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

// --- Atomic Multi-Table Transactions (/rest/v1/tx) ---

type txFilterDTO struct {
	Column string `json:"column"`
	Op     string `json:"op"`
	Value  any    `json:"value,omitempty"`
	Values []any  `json:"values,omitempty"`
}

type txOpDTO struct {
	Op              types.TxOpKind   `json:"op"`
	Table           string           `json:"table"`
	Rows            []map[string]any `json:"rows,omitempty"`
	Filters         json.RawMessage  `json:"filters,omitempty"`
	Patch           map[string]any   `json:"patch,omitempty"`
	Inc             map[string]int64 `json:"inc,omitempty"`
	ExpectedVersion *uint64          `json:"expected_version,omitempty"`
	MinAffected     int              `json:"min_affected,omitempty"`
	MaxAffected     int              `json:"max_affected,omitempty"`
}

type txRequestDTO struct {
	Ops []txOpDTO `json:"ops"`
}

type txOpResultJSON struct {
	Op    types.TxOpKind   `json:"op"`
	Table string           `json:"table"`
	Rows  []map[string]any `json:"rows"`
}

type txResultJSON struct {
	TxID    string           `json:"tx_id"`
	Results []txOpResultJSON `json:"results"`
}

func (s *Server) handleRestTx(w http.ResponseWriter, r *http.Request) {
	role, err := s.authenticate(r)
	if err != nil {
		writeError(w, err)
		return
	}

	opts, err := parseWriteOpts(r, false)
	if err != nil {
		writeError(w, err)
		return
	}

	var dto txRequestDTO
	if err := decodeJSONBody(r, &dto); err != nil {
		writeError(w, err)
		return
	}
	if len(dto.Ops) == 0 {
		writeError(w, fmt.Errorf("%w: transaction requires at least one operation", types.ErrValidation))
		return
	}
	if len(dto.Ops) > maxTxOps {
		writeError(w, fmt.Errorf("%w: transaction exceeds maximum of %d operations", types.ErrValidation, maxTxOps))
		return
	}

	txReq := types.TxRequest{
		Ops:        make([]types.TxOp, 0, len(dto.Ops)),
		Durability: opts.Durability,
	}

	totalInsertRows := 0
	for i, opDTO := range dto.Ops {
		table := strings.TrimSpace(opDTO.Table)
		if table == "" {
			writeError(w, fmt.Errorf("%w: op[%d] missing table", types.ErrValidation, i))
			return
		}
		sc, err := s.eng.GetTable(table)
		if err != nil {
			writeError(w, err)
			return
		}
		if s.authn != nil && !s.authn.CanWriteTable(role, sc) {
			writeError(w, types.ErrForbidden)
			return
		}

		kind := types.TxOpKind(strings.ToLower(strings.TrimSpace(string(opDTO.Op))))
		switch kind {
		case types.TxOpInsert:
			if len(opDTO.Rows) == 0 {
				writeError(w, fmt.Errorf("%w: op[%d] insert requires at least one row", types.ErrValidation, i))
				return
			}
			totalInsertRows += len(opDTO.Rows)
			if len(opDTO.Rows) > maxBatchInsertRows || totalInsertRows > maxBatchInsertRows {
				writeError(w, fmt.Errorf("%w: transaction insert rows exceed maximum of %d", types.ErrValidation, maxBatchInsertRows))
				return
			}
		case types.TxOpUpdate, types.TxOpDelete:
			// filters parsed below
		default:
			writeError(w, fmt.Errorf("%w: op[%d] unsupported op %q", types.ErrValidation, i, opDTO.Op))
			return
		}

		filters, err := parseTxFilters(sc, opDTO.Filters)
		if err != nil {
			writeError(w, fmt.Errorf("%w: op[%d]: %v", types.ErrValidation, i, err))
			return
		}
		if (kind == types.TxOpUpdate || kind == types.TxOpDelete) && len(filters) == 0 {
			writeError(w, fmt.Errorf("%w: op[%d] %s requires at least one filter", types.ErrValidation, i, kind))
			return
		}

		txReq.Ops = append(txReq.Ops, types.TxOp{
			Op:              kind,
			Table:           table,
			Rows:            opDTO.Rows,
			Filters:         filters,
			Patch:           opDTO.Patch,
			Inc:             opDTO.Inc,
			ExpectedVersion: opDTO.ExpectedVersion,
			MinAffected:     opDTO.MinAffected,
			MaxAffected:     opDTO.MaxAffected,
		})
	}

	ctx := auth.WithRole(r.Context(), role)
	res, err := s.eng.Tx(ctx, txReq)
	if err != nil {
		writeError(w, err)
		return
	}

	out := txResultJSON{
		TxID:    res.TxID,
		Results: make([]txOpResultJSON, 0, len(res.Results)),
	}
	for _, step := range res.Results {
		rows := make([]map[string]any, 0, len(step.Rows))
		for i := range step.Rows {
			rows = append(rows, step.Rows[i].ToPublicMap(nil))
		}
		out.Results = append(out.Results, txOpResultJSON{
			Op:    step.Op,
			Table: step.Table,
			Rows:  rows,
		})
	}
	writeJSON(w, http.StatusOK, out)
}

func parseTxFilters(sc *types.TableSchema, raw json.RawMessage) ([]types.FilterCondition, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}

	switch trimmed[0] {
	case '{':
		// PostgREST-style filter map: {"id": "eq.2", "stock": "gte.1"}
		var fm map[string]string
		if err := json.Unmarshal(trimmed, &fm); err != nil {
			return nil, fmt.Errorf("invalid filter map: %v", err)
		}
		vals := make(url.Values, len(fm))
		for k, v := range fm {
			vals.Add(k, v)
		}
		return parseFilters(sc, vals)

	case '[':
		dec := json.NewDecoder(bytes.NewReader(trimmed))
		dec.UseNumber()
		var list []txFilterDTO
		if err := dec.Decode(&list); err != nil {
			return nil, fmt.Errorf("invalid filter list: %v", err)
		}
		out := make([]types.FilterCondition, 0, len(list))
		for _, f := range list {
			col := strings.TrimSpace(f.Column)
			if col == "" {
				return nil, fmt.Errorf("filter missing column")
			}
			op := types.FilterOp(strings.ToLower(strings.TrimSpace(f.Op)))
			var colDef *types.ColumnDef
			if sc != nil {
				colDef = sc.ColumnByName(col)
			}
			cond := types.FilterCondition{Column: col, Op: op}

			switch op {
			case types.OpEq, types.OpNeq, types.OpGt, types.OpGte, types.OpLt, types.OpLte:
				v, err := coerceFilterAny(colDef, f.Value)
				if err != nil {
					return nil, fmt.Errorf("column %q: %v", col, err)
				}
				cond.Value = v
			case types.OpLike, types.OpILike:
				cond.Value = types.StringValue(fmt.Sprint(f.Value))
			case types.OpIs:
				switch x := f.Value.(type) {
				case nil:
					cond.Value = types.NullValue()
				case bool:
					cond.Value = types.BoolValue(x)
				case string:
					switch strings.ToLower(strings.TrimSpace(x)) {
					case "null":
						cond.Value = types.NullValue()
					case "true":
						cond.Value = types.BoolValue(true)
					case "false":
						cond.Value = types.BoolValue(false)
					default:
						return nil, fmt.Errorf("invalid 'is' filter value %q", x)
					}
				default:
					return nil, fmt.Errorf("invalid 'is' filter value %v", f.Value)
				}
			case types.OpIn:
				if len(f.Values) > maxInFilterItems {
					return nil, fmt.Errorf("'in' filter exceeds maximum of %d items", maxInFilterItems)
				}
				vals := make([]types.Value, 0, len(f.Values))
				for _, item := range f.Values {
					v, err := coerceFilterAny(colDef, item)
					if err != nil {
						return nil, fmt.Errorf("column %q in list: %v", col, err)
					}
					vals = append(vals, v)
				}
				cond.Values = vals
			default:
				return nil, fmt.Errorf("unsupported filter operator %q", f.Op)
			}
			out = append(out, cond)
		}
		return out, nil

	default:
		return nil, fmt.Errorf("filters must be a JSON array or object")
	}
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
	if _, err := s.requireService(r); err != nil {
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
		if _, err := s.requireService(r); err != nil {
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
	if _, err := s.requireService(r); err != nil {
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
		if _, err := s.requireService(r); err != nil {
			writeError(w, err)
			return
		}
	}

	// Early metadata lookup for ETag / 304 Not Modified without downloading blob from Telegram.
	meta, err := s.store.HeadObject(r.Context(), bucket, objPath)
	if err != nil {
		writeError(w, err)
		return
	}

	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Security-Policy", "default-src 'none'; sandbox")
	w.Header().Set("Referrer-Policy", "no-referrer")

	if meta.SHA256 != "" {
		etag := `"` + meta.SHA256 + `"`
		w.Header().Set("ETag", etag)
		if ifNoneMatchMatches(r.Header.Get("If-None-Match"), etag) {
			w.WriteHeader(http.StatusNotModified)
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
		if isActiveContentType(obj.ContentType) {
			w.Header().Set("Content-Disposition", "attachment")
		}
	}
	w.Header().Set("Content-Length", strconv.FormatInt(obj.Size, 10))
	if obj.SHA256 != "" {
		w.Header().Set("ETag", `"`+obj.SHA256+`"`)
	}
	w.WriteHeader(http.StatusOK)
	_, _ = io.Copy(w, rc)
}

func isActiveContentType(ct string) bool {
	low := strings.ToLower(ct)
	return strings.Contains(low, "html") ||
		strings.Contains(low, "javascript") ||
		strings.Contains(low, "svg") ||
		strings.Contains(low, "xml")
}

func ifNoneMatchMatches(headerVal, etag string) bool {
	headerVal = strings.TrimSpace(headerVal)
	if headerVal == "" || etag == "" {
		return false
	}
	if headerVal == "*" {
		return true
	}
	norm := strings.TrimPrefix(etag, "W/")
	for _, part := range strings.Split(headerVal, ",") {
		cand := strings.TrimSpace(part)
		cand = strings.TrimPrefix(cand, "W/")
		if cand == norm {
			return true
		}
	}
	return false
}

func (s *Server) handleStorageDeleteObject(w http.ResponseWriter, r *http.Request) {
	if !s.ensureStorage(w) {
		return
	}
	if _, err := s.requireService(r); err != nil {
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

func (s *Server) authorizeRealtime(r *http.Request) (auth.Role, string, error) {
	role, err := s.authenticate(r)
	if err != nil {
		return "", "", err
	}
	table := strings.TrimSpace(r.URL.Query().Get("table"))
	if table == "" {
		table = "*"
	}
	if !s.canReadRealtimeTable(role, table) {
		return "", "", types.ErrForbidden
	}
	return role, table, nil
}

func (s *Server) canReadRealtimeTable(role auth.Role, table string) bool {
	if role == auth.RoleService {
		return true
	}
	table = strings.TrimSpace(table)
	if table == "" || table == "*" {
		return false
	}
	sc, err := s.eng.GetTable(table)
	if err != nil {
		return false
	}
	if s.authn == nil {
		return true
	}
	return s.authn.CanReadTable(role, sc)
}

func (s *Server) handleRealtimeSSE(w http.ResponseWriter, r *http.Request) {
	if s.rt == nil {
		writeError(w, fmt.Errorf("%w: realtime hub not configured", types.ErrNotFound))
		return
	}
	_, table, err := s.authorizeRealtime(r)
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
	role, table, err := s.authorizeRealtime(r)
	if err != nil {
		writeError(w, err)
		return
	}
	authzFn := func(tbl string) bool {
		return s.canReadRealtimeTable(role, tbl)
	}
	s.rt.ServeWS(w, r, table, authzFn)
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
	if err := validateJSONDepth(data, maxJSONNestingDepth); err != nil {
		return nil, err
	}
	return data, nil
}

// validateJSONDepth rejects excessively nested JSON payloads before decoding
// to prevent CPU/memory exhaustion DoS.
func validateJSONDepth(data []byte, maxDepth int) error {
	depth := 0
	inString := false
	escaped := false
	for _, b := range data {
		if inString {
			if escaped {
				escaped = false
				continue
			}
			if b == '\\' {
				escaped = true
				continue
			}
			if b == '"' {
				inString = false
			}
			continue
		}
		switch b {
		case '"':
			inString = true
		case '{', '[':
			depth++
			if depth > maxDepth {
				return fmt.Errorf("%w: json nesting depth exceeds maximum of %d", types.ErrValidation, maxDepth)
			}
		case '}', ']':
			if depth > 0 {
				depth--
			}
		}
	}
	return nil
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
		if len(arr) > maxBatchInsertRows {
			return nil, fmt.Errorf("%w: batch insert exceeds maximum of %d rows", types.ErrValidation, maxBatchInsertRows)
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
