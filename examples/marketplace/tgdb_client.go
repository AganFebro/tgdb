package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// TGDBClient is a lightweight HTTP client for TGDB's Admin, PostgREST, and Storage APIs.
type TGDBClient struct {
	BaseURL    string
	ServiceKey string
	HTTP       *http.Client
}

func NewTGDBClient(baseURL, serviceKey string) *TGDBClient {
	return &TGDBClient{
		BaseURL:    strings.TrimRight(baseURL, "/"),
		ServiceKey: serviceKey,
		HTTP:       &http.Client{Timeout: 60 * time.Second},
	}
}

type TGDBError struct {
	Status int
	Code   string
	Msg    string
}

func (e *TGDBError) Error() string {
	return fmt.Sprintf("tgdb %d (%s): %s", e.Status, e.Code, e.Msg)
}

func (c *TGDBClient) doJSON(ctx context.Context, method, path string, body any, out any) error {
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.BaseURL+path, r)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.ServiceKey)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode >= 400 {
		var er struct {
			Error string `json:"error"`
			Code  string `json:"code"`
		}
		_ = json.Unmarshal(raw, &er)
		if er.Error == "" {
			er.Error = strings.TrimSpace(string(raw))
		}
		return &TGDBError{Status: resp.StatusCode, Code: er.Code, Msg: er.Error}
	}
	if out != nil && len(raw) > 0 {
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		return dec.Decode(out)
	}
	return nil
}

func (c *TGDBClient) WaitReady(ctx context.Context) error {
	for {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL+"/health", nil)
		resp, err := c.HTTP.Do(req)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(400 * time.Millisecond):
		}
	}
}

func (c *TGDBClient) EnsureTable(ctx context.Context, schema map[string]any) error {
	err := c.doJSON(ctx, http.MethodPost, "/admin/v1/tables", schema, nil)
	if err != nil {
		if te, ok := err.(*TGDBError); ok && te.Status == http.StatusConflict {
			return nil
		}
		return err
	}
	return nil
}

func (c *TGDBClient) EnsureBucket(ctx context.Context, name string, public bool) error {
	err := c.doJSON(ctx, http.MethodPost, "/storage/v1/bucket", map[string]any{
		"name":   name,
		"public": public,
	}, nil)
	if err != nil {
		if te, ok := err.(*TGDBError); ok && te.Status == http.StatusConflict {
			return nil
		}
		return err
	}
	return nil
}

func (c *TGDBClient) Select(ctx context.Context, table string, params url.Values) ([]map[string]any, error) {
	path := "/rest/v1/" + url.PathEscape(table)
	if len(params) > 0 {
		path += "?" + params.Encode()
	}
	var rows []map[string]any
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &rows); err != nil {
		return nil, err
	}
	return rows, nil
}

func (c *TGDBClient) Insert(ctx context.Context, table string, row map[string]any) (map[string]any, error) {
	path := "/rest/v1/" + url.PathEscape(table)
	var rows []map[string]any
	if err := c.doJSON(ctx, http.MethodPost, path, row, &rows); err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, fmt.Errorf("tgdb insert returned 0 rows")
	}
	return rows[0], nil
}

func (c *TGDBClient) Update(ctx context.Context, table string, filters url.Values, patch map[string]any) ([]map[string]any, error) {
	path := "/rest/v1/" + url.PathEscape(table) + "?" + filters.Encode()
	var rows []map[string]any
	if err := c.doJSON(ctx, http.MethodPatch, path, patch, &rows); err != nil {
		return nil, err
	}
	return rows, nil
}

func (c *TGDBClient) Delete(ctx context.Context, table string, filters url.Values) ([]map[string]any, error) {
	path := "/rest/v1/" + url.PathEscape(table) + "?" + filters.Encode()
	var rows []map[string]any
	if err := c.doJSON(ctx, http.MethodDelete, path, nil, &rows); err != nil {
		return nil, err
	}
	return rows, nil
}

type TxOpResult struct {
	Op    string           `json:"op"`
	Table string           `json:"table"`
	Rows  []map[string]any `json:"rows"`
}

type TxResult struct {
	TxID    string       `json:"tx_id"`
	Results []TxOpResult `json:"results"`
}

// Tx executes an atomic multi-table transaction via POST /rest/v1/tx.
func (c *TGDBClient) Tx(ctx context.Context, ops []map[string]any) (*TxResult, error) {
	var res TxResult
	if err := c.doJSON(ctx, http.MethodPost, "/rest/v1/tx", map[string]any{"ops": ops}, &res); err != nil {
		return nil, err
	}
	return &res, nil
}

func (c *TGDBClient) UploadObject(ctx context.Context, bucket, objPath, contentType string, data []byte) error {
	cleanPath := strings.TrimLeft(objPath, "/")
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+"/storage/v1/object/"+url.PathEscape(bucket)+"/"+cleanPath, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.ServiceKey)
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		raw, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("tgdb storage upload %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	return nil
}

func (c *TGDBClient) DownloadObject(ctx context.Context, bucket, objPath string) (string, io.ReadCloser, error) {
	cleanPath := strings.TrimLeft(objPath, "/")
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL+"/storage/v1/object/"+url.PathEscape(bucket)+"/"+cleanPath, nil)
	if err != nil {
		return "", nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.ServiceKey)
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return "", nil, err
	}
	if resp.StatusCode >= 400 {
		resp.Body.Close()
		return "", nil, &TGDBError{Status: resp.StatusCode, Msg: "object not found"}
	}
	return resp.Header.Get("Content-Type"), resp.Body, nil
}

func (c *TGDBClient) Stats(ctx context.Context) (map[string]any, error) {
	var out map[string]any
	if err := c.doJSON(ctx, http.MethodGet, "/admin/v1/stats", nil, &out); err != nil {
		return nil, err
	}
	return out, nil
}
