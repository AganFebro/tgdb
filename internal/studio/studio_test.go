package studio

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestStudioHandlerServesEmbeddedAssets(t *testing.T) {
	h := Handler()

	tests := []struct {
		path            string
		wantCode        int
		wantContentType string
		wantContains    string
	}{
		{
			path:            "/",
			wantCode:        http.StatusOK,
			wantContentType: "text/html",
			wantContains:    "TGDB Studio",
		},
		{
			path:            "/style.css",
			wantCode:        http.StatusOK,
			wantContentType: "text/css",
			wantContains:    "--accent",
		},
		{
			path:            "/app.js",
			wantCode:        http.StatusOK,
			wantContentType: "javascript",
			wantContains:    "/admin/v1/stats",
		},
		{
			path:     "/does-not-exist.xyz",
			wantCode: http.StatusNotFound,
		},
	}

	for _, tc := range tests {
		t.Run(tc.path, func(t *testing.T) {
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, tc.path, nil)
			h.ServeHTTP(rec, req)

			if rec.Code != tc.wantCode {
				t.Fatalf("path %q: expected status %d, got %d", tc.path, tc.wantCode, rec.Code)
			}
			if tc.wantContentType != "" {
				ct := strings.ToLower(rec.Header().Get("Content-Type"))
				if !strings.Contains(ct, tc.wantContentType) {
					t.Fatalf("path %q: expected Content-Type containing %q, got %q", tc.path, tc.wantContentType, ct)
				}
			}
			if tc.wantContains != "" && !strings.Contains(rec.Body.String(), tc.wantContains) {
				t.Fatalf("path %q: expected body containing %q", tc.path, tc.wantContains)
			}
		})
	}

	// Verify production upgrade features in Studio app.js
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/app.js", nil))
	jsBody := rec.Body.String()
	for _, needle := range []string{`Prefer: "count=exact"`, "AES-256-GCM", "pending_outbox_bytes", "fenced-badge"} {
		if !strings.Contains(jsBody, needle) {
			t.Fatalf("expected studio app.js to contain %q", needle)
		}
	}
}
