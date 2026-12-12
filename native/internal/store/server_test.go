package store

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"tagfs/internal/api"
)

// startServer arranca el handler en un puerto libre y devuelve su dirección.
func startServer(t *testing.T, dir string) string {
	t.Helper()
	srv := httptest.NewServer(Handler(openStore(t, dir)))
	t.Cleanup(srv.Close)
	return srv.URL
}

// post envía req como JSON y decodifica la respuesta en resp.
// Devuelve el código HTTP.
func post(t *testing.T, url, path string, req, resp any) int {
	t.Helper()
	body, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	r, err := http.Post(url+path, "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("POST %s: %v", path, err)
	}
	defer r.Body.Close()
	if err := json.NewDecoder(r.Body).Decode(resp); err != nil {
		t.Fatalf("respuesta de %s no es JSON: %v", path, err)
	}
	return r.StatusCode
}

// wantError comprueba el código HTTP y el nombre del error del contrato.
func wantError(t *testing.T, status int, resp api.ErrorResponse, name string) {
	t.Helper()
	if resp.Error != name || status != api.HTTPStatus(name) {
		t.Fatalf("respuesta %d %q, quería %d %q", status, resp.Error, api.HTTPStatus(name), name)
	}
}

func TestServerPutGetHas(t *testing.T) {
	url := startServer(t, t.TempDir())

	var empty struct{}
	if st := post(t, url, api.PathStorePut, api.ContentPutRequest{Hash: key, Content: data}, &empty); st != http.StatusOK {
		t.Fatalf("put: código %d", st)
	}

	var got api.ContentResponse
	if st := post(t, url, api.PathStoreGet, api.ContentRequest{Hash: key}, &got); st != http.StatusOK {
		t.Fatalf("get: código %d", st)
	}
	if !bytes.Equal(got.Content, data) {
		t.Fatalf("get = %q, quería %q", got.Content, data)
	}

	var has api.ContentHasResponse
	post(t, url, api.PathStoreHas, api.ContentRequest{Hash: key}, &has)
	if !has.Healthy {
		t.Fatal("has = false tras guardar")
	}
}

func TestServerGetUnknownIsContentNotFound(t *testing.T) {
	url := startServer(t, t.TempDir())

	var resp api.ErrorResponse
	st := post(t, url, api.PathStoreGet, api.ContentRequest{Hash: key}, &resp)
	wantError(t, st, resp, api.ContentNotFound)

	var has api.ContentHasResponse
	if st := post(t, url, api.PathStoreHas, api.ContentRequest{Hash: key}, &has); st != http.StatusOK || has.Healthy {
		t.Fatalf("has = %d %v, quería 200 false", st, has.Healthy)
	}
}

func TestServerPutWithWrongBytesIsContentCorrupted(t *testing.T) {
	url := startServer(t, t.TempDir())

	var resp api.ErrorResponse
	st := post(t, url, api.PathStorePut, api.ContentPutRequest{Hash: key, Content: []byte("otra cosa")}, &resp)
	wantError(t, st, resp, api.ContentCorrupted)
}

func TestServerGetOfDamagedCopyIsContentCorrupted(t *testing.T) {
	dir := t.TempDir()
	url := startServer(t, dir)
	var empty struct{}
	post(t, url, api.PathStorePut, api.ContentPutRequest{Hash: key, Content: data}, &empty)
	if err := os.WriteFile(filepath.Join(dir, key), []byte("hoxa"), 0o644); err != nil {
		t.Fatal(err)
	}

	var resp api.ErrorResponse
	st := post(t, url, api.PathStoreGet, api.ContentRequest{Hash: key}, &resp)
	wantError(t, st, resp, api.ContentCorrupted)
}

func TestServerBadHashIsInvalidRequest(t *testing.T) {
	url := startServer(t, t.TempDir())

	var resp api.ErrorResponse
	st := post(t, url, api.PathStoreGet, api.ContentRequest{Hash: "../../config"}, &resp)
	wantError(t, st, resp, api.InvalidRequest)
}

func TestServerBadJSONIsInvalidRequest(t *testing.T) {
	url := startServer(t, t.TempDir())

	r, err := http.Post(url+api.PathStorePut, "application/json", bytes.NewReader([]byte("esto no es json")))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	var resp api.ErrorResponse
	if err := json.NewDecoder(r.Body).Decode(&resp); err != nil {
		t.Fatal(err)
	}
	wantError(t, r.StatusCode, resp, api.InvalidRequest)
}
