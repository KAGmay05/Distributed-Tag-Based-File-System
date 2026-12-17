package gateway

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"tagfs/internal/api"
)

// logOf envía req directamente al handler y devuelve la línea que escribió.
func logOf(t *testing.T, handler http.Handler, path string, req any) (line map[string]any, raw string) {
	t.Helper()
	var out bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&out, nil)))
	defer slog.SetDefault(previous)

	body, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
	r.SetBasicAuth(testUser, "test")
	handler.ServeHTTP(httptest.NewRecorder(), r)

	if err := json.Unmarshal(out.Bytes(), &line); err != nil {
		t.Fatalf("se esperaba una sola línea JSON, hay %q", out.String())
	}
	return line, out.String()
}

func wantFields(t *testing.T, line map[string]any, want map[string]any) {
	t.Helper()
	for key, value := range want {
		if line[key] != value {
			t.Errorf("%s = %v, quería %v (línea: %v)", key, line[key], value, line)
		}
	}
}

func TestEachRequestWritesOneLine(t *testing.T) {
	s := start(t)
	line, raw := logOf(t, s.gateway.Handler(), api.PathFilePut, photo("r1"))
	wantFields(t, line, map[string]any{"level": "INFO", "path": api.PathFilePut, "status": 200.0, "request_id": "r1"})
	id, _ := line["file_id"].(string)
	if id == "" || line["duration_ms"] == nil {
		t.Fatalf("falta file_id o duration_ms: %v", line)
	}
	if strings.Contains(raw, "aG9sYQ") || strings.Contains(raw, "hola") {
		t.Fatalf("el registro contiene los bytes del archivo: %s", raw)
	}

	line, _ = logOf(t, s.gateway.Handler(), api.PathFileGet, api.GetRequest{FileID: id})
	wantFields(t, line, map[string]any{"path": api.PathFileGet, "status": 200.0, "file_id": id})
}

func TestTheLineOfAFailedRequestSaysWhy(t *testing.T) {
	s := start(t)
	line, _ := logOf(t, s.gateway.Handler(), api.PathFileGet, api.GetRequest{FileID: "nada"})
	wantFields(t, line, map[string]any{"level": "INFO", "status": 404.0, "error": api.FileNotFound, "file_id": "nada"})

	s.storeServer.Close()
	line, _ = logOf(t, s.gateway.Handler(), api.PathFilePut, photo("r1"))
	wantFields(t, line, map[string]any{"level": "WARN", "status": 503.0, "error": api.StorageUnavailable, "request_id": "r1"})
}

func TestARejectedRequestIsLoggedToo(t *testing.T) {
	s := start(t, func(g *Gateway) { g.maxRequests = 0 })
	line, _ := logOf(t, s.gateway.Handler(), api.PathFilePut, photo("r1"))
	wantFields(t, line, map[string]any{"level": "WARN", "status": 503.0, "error": api.ServiceUnavailable})
}
