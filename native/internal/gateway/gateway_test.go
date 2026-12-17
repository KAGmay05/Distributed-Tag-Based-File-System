package gateway

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"tagfs/internal/api"
	"tagfs/internal/auth"
	"tagfs/internal/httpjson"
	"tagfs/internal/meta"
	"tagfs/internal/model"
	"tagfs/internal/store"
)

const (
	testUser  = "test01"
	otherUser = "test02"
)

// Los usuarios se cargan una sola vez, para comprobar cada contraseña una sola vez.
var testUsers = sync.OnceValues(func() (*auth.Users, error) {
	return auth.Load("../../../tests/native/users.json")
})

// loginAs añade a cada petición el usuario y su contraseña.
type loginAs string

func (name loginAs) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.SetBasicAuth(string(name), "test")
	return http.DefaultTransport.RoundTrip(r)
}

func clientOf(user string) *http.Client {
	return &http.Client{Transport: loginAs(user)}
}

// system es un gateway con un meta y un store de verdad, que se hablan por HTTP.
type system struct {
	url         string
	dir         string // carpeta del store
	gateway     *Gateway
	meta        *meta.Client
	store       *store.Client
	metaServer  *httptest.Server
	storeServer *httptest.Server

	// Si no es nil, atiende las llamadas a meta y store en lugar de next.
	// Sirve para simular que uno de los dos se congela.
	intercept func(next http.Handler, w http.ResponseWriter, r *http.Request)

	mu    sync.Mutex
	calls []string // direcciones de meta y store, en el orden en que se llamaron
}

func start(t *testing.T, options ...func(*Gateway)) *system {
	t.Helper()
	s := &system{dir: t.TempDir()}
	disk, err := store.Open(s.dir)
	if err != nil {
		t.Fatal(err)
	}
	s.metaServer = httptest.NewServer(s.record(meta.NewServer().Handler()))
	t.Cleanup(s.metaServer.Close)
	s.storeServer = httptest.NewServer(s.record(store.Handler(disk)))
	t.Cleanup(s.storeServer.Close)

	s.meta = meta.NewClient(s.metaServer.URL)
	s.store = store.NewClient(s.storeServer.URL)
	users, err := testUsers()
	if err != nil {
		t.Fatal(err)
	}
	g := New(s.meta, s.store, users)
	for _, option := range options {
		option(g)
	}
	s.gateway = g
	gatewayServer := httptest.NewServer(g.Handler())
	t.Cleanup(gatewayServer.Close)
	s.url = gatewayServer.URL
	return s
}

func (s *system) record(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		s.calls = append(s.calls, r.URL.Path)
		s.mu.Unlock()
		if s.intercept != nil {
			s.intercept(next, w, r)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *system) wantCalls(t *testing.T, want ...string) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if !slices.Equal(s.calls, want) {
		t.Fatalf("llamadas = %v, quería %v", s.calls, want)
	}
}

func (s *system) callAs(user, path string, req, resp any) error {
	return httpjson.Call(context.Background(), clientOf(user), s.url+path, "gateway caído", req, resp)
}

func (s *system) put(req api.PutRequest) (string, error) {
	var resp api.PutResponse
	err := s.callAs(testUser, api.PathFilePut, req, &resp)
	return resp.FileID, err
}

func (s *system) get(req api.GetRequest) (api.GetResponse, error) {
	var resp api.GetResponse
	err := s.callAs(testUser, api.PathFileGet, req, &resp)
	return resp, err
}

func (s *system) mustPut(t *testing.T, req api.PutRequest) string {
	t.Helper()
	id, err := s.put(req)
	if err != nil || id == "" {
		t.Fatalf("put = %q, %v", id, err)
	}
	return id
}

func wantName(t *testing.T, err error, name string) {
	t.Helper()
	if got := model.NameOf(err); got != name {
		t.Fatalf("error = %v, quería %s", err, name)
	}
}

func photo(requestID string) api.PutRequest {
	return api.PutRequest{RequestID: requestID, Name: "foto.jpg", Tags: []string{"Playa"}, Content: []byte("hola")}
}

func TestPutSavesTheBytesAndTheRecord(t *testing.T) {
	s := start(t)
	id := s.mustPut(t, photo("r1"))
	s.wantCalls(t, api.PathIntent, api.PathStorePut, api.PathCreate)

	file, err := s.meta.Get(context.Background(), api.GetRequest{User: testUser, FileID: id})
	if err != nil {
		t.Fatal(err)
	}
	if file.Name != "foto.jpg" || !slices.Equal(file.Tags, []string{"playa"}) || file.Version != 1 {
		t.Fatalf("ficha = %+v", file)
	}
	content, err := s.store.Get(context.Background(), file.ContentHash)
	if err != nil || string(content) != "hola" {
		t.Fatalf("contenido = %q, %v", content, err)
	}
}

func TestIdenticalFilesGetDifferentIDs(t *testing.T) {
	s := start(t)
	if a, b := s.mustPut(t, photo("r1")), s.mustPut(t, photo("r2")); a == b {
		t.Fatalf("los dos archivos tienen el ID %s", a)
	}
}

func TestRepeatedPutGivesTheFirstID(t *testing.T) {
	s := start(t)
	if a, b := s.mustPut(t, photo("r1")), s.mustPut(t, photo("r1")); a != b {
		t.Fatalf("la repetición creó otro archivo: %s y %s", a, b)
	}
}

func TestPutWithAnInvalidTagSendsNothing(t *testing.T) {
	s := start(t)
	req := photo("r1")
	req.Tags = []string{"valida", "dos palabras"}

	_, err := s.put(req)
	wantName(t, err, api.InvalidTag)
	s.wantCalls(t)
}

func TestPutWithoutMetaDoesNotUploadTheBytes(t *testing.T) {
	s := start(t)
	s.metaServer.Close()

	_, err := s.put(photo("r1"))
	wantName(t, err, api.ServiceUnavailable)
	s.wantCalls(t)
}

func TestPutWithoutStoreDoesNotCreateTheRecord(t *testing.T) {
	s := start(t)
	s.storeServer.Close()

	_, err := s.put(photo("r1"))
	wantName(t, err, api.StorageUnavailable)
	s.wantCalls(t, api.PathIntent)
}

func TestPutRejectsABodyThatIsNotJSON(t *testing.T) {
	s := start(t)
	resp, err := clientOf(testUser).Post(s.url+api.PathFilePut, "application/json", strings.NewReader("esto no es json"))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusBadRequest || !strings.Contains(string(body), api.InvalidRequest) {
		t.Fatalf("respuesta = %d %s", resp.StatusCode, body)
	}
}

func TestGetReturnsWhatPutSaved(t *testing.T) {
	s := start(t)
	for _, content := range []string{"hola", ""} {
		req := photo("r-" + content)
		req.Content = []byte(content)
		id := s.mustPut(t, req)

		got, err := s.get(api.GetRequest{FileID: id})
		if err != nil {
			t.Fatal(err)
		}
		if got.Name != "foto.jpg" || string(got.Content) != content || !slices.Equal(got.Tags, []string{"playa"}) || got.Version != 1 {
			t.Fatalf("get = %+v", got)
		}
	}
}

func TestGetOfAnUnknownFileDoesNotAskTheStore(t *testing.T) {
	s := start(t)
	_, err := s.get(api.GetRequest{FileID: "desconocido"})
	wantName(t, err, api.FileNotFound)
	s.wantCalls(t, api.PathGet)
}

func TestGetHidesTheFilesOfAnotherUser(t *testing.T) {
	ctx := context.Background()
	s := start(t)
	if err := s.meta.Intent(ctx, api.IntentRequest{FileID: "f1", ContentHash: "h1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.meta.Create(ctx, api.CreateRequest{User: "bea", FileID: "f1", Name: "diario.txt", ContentHash: "h1"}); err != nil {
		t.Fatal(err)
	}

	// Escribir "bea" en el cuerpo no sirve para hacerse pasar por ella.
	_, err := s.get(api.GetRequest{User: "bea", FileID: "f1"})
	wantName(t, err, api.FileNotFound)
}

func TestGetWhenTheContentFails(t *testing.T) {
	damage := map[string]func(s *system, path string) error{
		api.ContentCorrupted:   func(s *system, path string) error { return os.WriteFile(path, []byte("hoxa"), 0o644) },
		api.ContentNotFound:    func(s *system, path string) error { return os.Remove(path) },
		api.StorageUnavailable: func(s *system, path string) error { s.storeServer.Close(); return nil },
	}
	for want, breakIt := range damage {
		s := start(t)
		id := s.mustPut(t, photo("r1"))
		if err := breakIt(s, filepath.Join(s.dir, store.Hash([]byte("hola")))); err != nil {
			t.Fatal(err)
		}
		_, err := s.get(api.GetRequest{FileID: id})
		wantName(t, err, want)
	}
}

func TestGetWithoutMeta(t *testing.T) {
	s := start(t)
	s.metaServer.Close()
	_, err := s.get(api.GetRequest{FileID: "f1"})
	wantName(t, err, api.ServiceUnavailable)
}
