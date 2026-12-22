package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"tagfs/internal/api"
	"tagfs/internal/httpjson"
	"tagfs/internal/model"
)

// fakeSystem imita lo que el sistema guarda: los archivos y qué archivo creó
// cada request_id. Varios gateways falsos comparten el mismo fakeSystem, como
// los gateways reales comparten el mismo meta.
type fakeSystem struct {
	mu        sync.Mutex
	files     map[string]api.GetResponse
	byRequest map[string]string
	requests  []string // el request_id de cada put que llegó
}

func newFakeSystem() *fakeSystem {
	return &fakeSystem{files: map[string]api.GetResponse{}, byRequest: map[string]string{}}
}

// gateway levanta un gateway falso sobre este sistema. Si crashAfterPut es
// true, hace el put pero corta la conexión antes de contestar, como un nodo
// que se cae justo después de guardar.
func (s *fakeSystem) gateway(t *testing.T, crashAfterPut bool) string {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+api.PathFilePut, func(w http.ResponseWriter, r *http.Request) {
		var req api.PutRequest
		if !httpjson.Read(w, r, &req, 1<<20) {
			return
		}
		fileID := s.put(req)
		if crashAfterPut {
			conn, _, _ := w.(http.Hijacker).Hijack()
			conn.Close()
			return
		}
		httpjson.Write(w, http.StatusOK, api.PutResponse{FileID: fileID})
	})
	mux.HandleFunc("POST "+api.PathFileGet, func(w http.ResponseWriter, r *http.Request) {
		var req api.GetRequest
		if !httpjson.Read(w, r, &req, 1<<20) {
			return
		}
		s.mu.Lock()
		file, ok := s.files[req.FileID]
		s.mu.Unlock()
		if !ok {
			httpjson.WriteError(w, api.FileNotFound, "no existe "+req.FileID)
			return
		}
		httpjson.Write(w, http.StatusOK, file)
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	return server.URL
}

// put hace lo que hace el meta real con el request_id: si ya lo vio,
// devuelve el archivo de entonces en vez de crear otro.
func (s *fakeSystem) put(req api.PutRequest) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests = append(s.requests, req.RequestID)
	if fileID, seen := s.byRequest[req.RequestID]; seen {
		return fileID
	}
	fileID := fmt.Sprintf("f-%d", len(s.files)+1)
	s.files[fileID] = api.GetResponse{Name: req.Name, Content: req.Content, Tags: req.Tags, Version: 1}
	s.byRequest[req.RequestID] = fileID
	return fileID
}

func (s *fakeSystem) fileCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.files)
}

func TestPutThenGetReturnsTheSameFile(t *testing.T) {
	system := newFakeSystem()
	c := newClient(t, []string{system.gateway(t, false)}, "ana", "secreta")
	ctx := context.Background()

	fileID, err := c.Put(ctx, "foto.jpg", []string{"playa", "2026"}, []byte("bytes de la foto"))
	if err != nil {
		t.Fatal(err)
	}
	file, err := c.Get(ctx, fileID)
	if err != nil {
		t.Fatal(err)
	}

	if file.Name != "foto.jpg" || !bytes.Equal(file.Content, []byte("bytes de la foto")) ||
		strings.Join(file.Tags, ",") != "playa,2026" || file.Version != 1 {
		t.Fatalf("Get devolvió %+v", file)
	}
}

func TestAPutThatWasDoneButNotAnsweredIsNotRepeated(t *testing.T) {
	system := newFakeSystem()
	crashes := system.gateway(t, true) // guarda y se cae antes de contestar
	works := system.gateway(t, false)
	c := newClient(t, []string{crashes, works}, "ana", "secreta")

	fileID, err := c.Put(context.Background(), "foto.jpg", nil, []byte("hola"))

	if err != nil {
		t.Fatal(err)
	}
	if fileID != "f-1" || system.fileCount() != 1 {
		t.Fatalf("Put devolvió %q y el sistema tiene %d archivos; se esperaba f-1 y 1", fileID, system.fileCount())
	}
	if len(system.requests) != 2 || system.requests[0] != system.requests[1] {
		t.Errorf("los dos intentos llevaron los request_id %q; debían ser iguales", system.requests)
	}
}

func TestEachPutGetsANewRequestID(t *testing.T) {
	system := newFakeSystem()
	c := newClient(t, []string{system.gateway(t, false)}, "ana", "secreta")
	ctx := context.Background()

	first, _ := c.Put(ctx, "a.txt", nil, []byte("igual"))
	second, _ := c.Put(ctx, "a.txt", nil, []byte("igual"))

	if first == second || system.fileCount() != 2 {
		t.Fatalf("dos Put distintos dieron %q y %q (%d archivos); se esperaban dos archivos", first, second, system.fileCount())
	}
	if system.requests[0] == "" || system.requests[0] == system.requests[1] {
		t.Errorf("request_id enviados: %q; debían ser distintos y no vacíos", system.requests)
	}
}

func TestPutWithTheSameRequestIDGivesTheSameFile(t *testing.T) {
	system := newFakeSystem()
	c := newClient(t, []string{system.gateway(t, false)}, "ana", "secreta")
	ctx := context.Background()

	first, _ := c.Put(WithRequestID(ctx, "r-1"), "a.txt", nil, []byte("hola"))
	again, _ := c.Put(WithRequestID(ctx, "r-1"), "a.txt", nil, []byte("hola"))

	if first != again || system.fileCount() != 1 {
		t.Fatalf("el reintento dio %q y el primero %q (%d archivos); se esperaba el mismo y 1", again, first, system.fileCount())
	}
}

func TestPutWithoutRequestIDIsRejectedBeforeSendingAnything(t *testing.T) {
	system := newFakeSystem()
	c := newClient(t, []string{system.gateway(t, false)}, "ana", "secreta")

	_, err := c.Put(WithRequestID(context.Background(), ""), "a.txt", nil, []byte("hola"))

	if model.NameOf(err) != api.InvalidRequest || len(system.requests) != 0 {
		t.Fatalf("error %v y %d peticiones; se esperaba %s y ninguna", err, len(system.requests), api.InvalidRequest)
	}
}

func TestAPutThatMaybeWasDoneSaysWhichRequestIDToRepeat(t *testing.T) {
	c := newClient(t, []string{startDown(t)}, "ana", "secreta")

	_, err := c.Put(WithRequestID(context.Background(), "r-42"), "a.txt", nil, []byte("hola"))

	if model.NameOf(err) != api.ServiceUnavailable || !strings.Contains(err.Error(), "r-42") {
		t.Fatalf("error %v; se esperaba %s con el request_id r-42", err, api.ServiceUnavailable)
	}
}

func TestPutSendsAnEmptyListWhenThereAreNoTags(t *testing.T) {
	var body []byte
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var raw map[string]json.RawMessage
		json.NewDecoder(r.Body).Decode(&raw)
		body = raw["tags"]
		httpjson.Write(w, http.StatusOK, api.PutResponse{FileID: "f-1"})
	}))
	defer server.Close()
	c := newClient(t, []string{server.URL}, "ana", "secreta")

	if _, err := c.Put(context.Background(), "a.txt", nil, []byte("hola")); err != nil {
		t.Fatal(err)
	}

	if string(body) != "[]" {
		t.Fatalf("tags enviado como %s; se esperaba []", body)
	}
}

func TestGetOfAnUnknownFileIsFileNotFound(t *testing.T) {
	system := newFakeSystem()
	c := newClient(t, []string{system.gateway(t, false)}, "ana", "secreta")

	_, err := c.Get(context.Background(), "f-99")

	if model.NameOf(err) != api.FileNotFound {
		t.Fatalf("error %v, se esperaba %s", err, api.FileNotFound)
	}
}

func TestRequestIDsAreDifferentEachTime(t *testing.T) {
	seen := map[string]bool{}
	for range 1000 {
		id := NewRequestID()
		if len(id) != 26 || seen[id] {
			t.Fatalf("request_id %q repetido o de largo %d", id, len(id))
		}
		seen[id] = true
	}
}
