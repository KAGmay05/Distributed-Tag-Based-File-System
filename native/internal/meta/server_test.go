package meta

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"tagfs/internal/api"
)

func startServer(t *testing.T) (*Server, string) {
	t.Helper()
	srv := NewServer()
	httpServer := httptest.NewServer(srv.Handler())
	t.Cleanup(httpServer.Close)
	return srv, httpServer.URL
}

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
		t.Fatalf("la respuesta de %s no es JSON: %v", path, err)
	}
	return r.StatusCode
}

func mustPost(t *testing.T, url, path string, req, resp any) {
	t.Helper()
	if status := post(t, url, path, req, resp); status != http.StatusOK {
		t.Fatalf("POST %s: código %d, se esperaba 200 (%+v)", path, status, resp)
	}
}

func wantHTTPError(t *testing.T, url, path string, req any, name string) {
	t.Helper()
	var resp api.ErrorResponse
	status := post(t, url, path, req, &resp)
	if resp.Error != name || status != api.HTTPStatus(name) {
		t.Fatalf("POST %s: %d %q, se esperaba %d %q", path, status, resp.Error, api.HTTPStatus(name), name)
	}
}

func createRequest(user, fileID string, tags ...string) api.CreateRequest {
	return api.CreateRequest{User: user, FileID: fileID, Name: "foto.jpg", Tags: tags, ContentHash: "h1"}
}

func putOverHTTP(t *testing.T, url string, req api.CreateRequest) api.CreateResponse {
	t.Helper()
	var empty struct{}
	mustPost(t, url, api.PathIntent, api.IntentRequest{FileID: req.FileID, ContentHash: req.ContentHash}, &empty)
	var resp api.CreateResponse
	mustPost(t, url, api.PathCreate, req, &resp)
	return resp
}

func TestServerCreatesAndGetsAFile(t *testing.T) {
	_, url := startServer(t)

	created := putOverHTTP(t, url, createRequest("ana", "f1", "Foto"))
	if created != (api.CreateResponse{FileID: "f1", Version: 1}) {
		t.Errorf("create = %+v, se esperaba f1 en la versión 1", created)
	}

	var got api.File
	mustPost(t, url, api.PathGet, api.GetRequest{User: "ana", FileID: "f1"}, &got)
	if got.FileID != "f1" || got.Name != "foto.jpg" || !slices.Equal(got.Tags, []string{"foto"}) ||
		got.ContentHash != "h1" || got.Version != 1 {
		t.Errorf("get = %+v", got)
	}
}

func TestServerAnswersEachErrorWithItsHTTPCode(t *testing.T) {
	_, url := startServer(t)
	putOverHTTP(t, url, createRequest("ana", "f1"))

	wantHTTPError(t, url, api.PathGet, api.GetRequest{User: "bea", FileID: "f1"}, api.FileNotFound)
	wantHTTPError(t, url, api.PathCreate, createRequest("ana", "f2"), api.IntentExpired)
	wantHTTPError(t, url, api.PathCreate, createRequest("", "f2"), api.InvalidRequest)
	wantHTTPError(t, url, api.PathCreate, createRequest("ana", "f2", "a b"), api.InvalidTag)
	wantHTTPError(t, url, api.PathCreate, createRequest("bea", "f1"), api.FileIDConflict)
	wantHTTPError(t, url, api.PathIntent, api.IntentRequest{FileID: "f2"}, api.InvalidRequest)
}

func TestServerRejectsABodyThatIsNotJSON(t *testing.T) {
	_, url := startServer(t)

	r, err := http.Post(url+api.PathCreate, "application/json", bytes.NewReader([]byte("{no es json")))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	var resp api.ErrorResponse
	if err := json.NewDecoder(r.Body).Decode(&resp); err != nil {
		t.Fatal(err)
	}
	if r.StatusCode != http.StatusBadRequest || resp.Error != api.InvalidRequest {
		t.Errorf("%d %q, se esperaba 400 InvalidRequest", r.StatusCode, resp.Error)
	}
}

func TestServerOnlyAcceptsPOST(t *testing.T) {
	_, url := startServer(t)

	r, err := http.Get(url + api.PathGet)
	if err != nil {
		t.Fatal(err)
	}
	r.Body.Close()
	if r.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("GET: código %d, se esperaba 405", r.StatusCode)
	}
}

func TestServerPutsItsOwnTimeOnEachCommand(t *testing.T) {
	srv, url := startServer(t)
	clock := t0
	srv.now = func() time.Time { return clock }

	var empty struct{}
	mustPost(t, url, api.PathIntent, api.IntentRequest{FileID: "f1", ContentHash: "h1"}, &empty)
	clock = t0.Add(intentTTL)

	wantHTTPError(t, url, api.PathCreate, createRequest("ana", "f1"), api.IntentExpired)
}

func TestServerGivesTheContentInUse(t *testing.T) {
	_, url := startServer(t)

	var resp api.ContentInUseResponse
	mustPost(t, url, api.PathContentInUse, struct{}{}, &resp)
	if resp.Hashes == nil || len(resp.Hashes) != 0 {
		t.Errorf("hashes = %#v, se esperaba []", resp.Hashes)
	}

	putOverHTTP(t, url, createRequest("ana", "f1"))
	var empty struct{}
	mustPost(t, url, api.PathIntent, api.IntentRequest{FileID: "f2", ContentHash: "h2"}, &empty)

	mustPost(t, url, api.PathContentInUse, struct{}{}, &resp)
	if !slices.Equal(resp.Hashes, []string{"h1", "h2"}) {
		t.Errorf("hashes = %q, se esperaba [h1 h2]", resp.Hashes)
	}
}

func TestServerHandlesManyRequestsAtOnce(t *testing.T) {
	_, url := startServer(t)

	const users = 20
	var wg sync.WaitGroup
	errs := make(chan error, users)
	for i := range users {
		wg.Add(1)
		go func() {
			defer wg.Done()
			user, fileID := fmt.Sprintf("u%d", i), fmt.Sprintf("f%d", i)
			for _, step := range []struct {
				path string
				req  any
			}{
				{api.PathIntent, api.IntentRequest{FileID: fileID, ContentHash: "h1"}},
				{api.PathCreate, createRequest(user, fileID)},
				{api.PathGet, api.GetRequest{User: user, FileID: fileID}},
			} {
				body, _ := json.Marshal(step.req)
				r, err := http.Post(url+step.path, "application/json", bytes.NewReader(body))
				if err != nil {
					errs <- err
					return
				}
				r.Body.Close()
				if r.StatusCode != http.StatusOK {
					errs <- fmt.Errorf("%s de %s: código %d", step.path, user, r.StatusCode)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}
