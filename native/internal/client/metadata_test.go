package client

import (
	"context"
	"encoding/json"
	"errors"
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

// sent es una petición que recibió el gateway falso: la dirección y el JSON
// tal como llegó, campo por campo.
type sent struct {
	path   string
	fields map[string]json.RawMessage
}

// recorder es un gateway falso que apunta cada petición y contesta lo que
// contestaría el real a esa dirección. Si failFirst no está vacío, la primera
// petición recibe ese error.
type recorder struct {
	url string

	mu        sync.Mutex
	requests  []sent
	failFirst string
}

func startRecorder(t *testing.T, failFirst string) *recorder {
	t.Helper()
	rec := &recorder{failFirst: failFirst}
	server := httptest.NewServer(http.HandlerFunc(rec.serve))
	t.Cleanup(server.Close)
	rec.url = server.URL
	return rec
}

func (rec *recorder) serve(w http.ResponseWriter, r *http.Request) {
	var fields map[string]json.RawMessage
	json.NewDecoder(r.Body).Decode(&fields)
	rec.mu.Lock()
	rec.requests = append(rec.requests, sent{path: r.URL.Path, fields: fields})
	first := len(rec.requests) == 1
	rec.mu.Unlock()

	if first && rec.failFirst != "" {
		httpjson.WriteError(w, rec.failFirst, "falla a propósito")
		return
	}
	switch r.URL.Path {
	case api.PathFileQuery, api.PathFileList:
		httpjson.Write(w, http.StatusOK, api.FileInfosResponse{Files: []api.FileInfo{
			{FileID: "f-1", Name: "foto.jpg", Tags: []string{"playa"}, Version: 3},
		}})
	case api.PathFileDeleteByQuery, api.PathFileAddTagsByQuery, api.PathFileRemoveTagsByQuery:
		httpjson.Write(w, http.StatusOK, api.BulkResponse{Done: map[string]int{"f-1": 4, "f-2": 2}})
	default:
		httpjson.Write(w, http.StatusOK, api.VersionResponse{Version: 5})
	}
}

func (rec *recorder) all() []sent {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	return append([]sent(nil), rec.requests...)
}

// field devuelve un campo del JSON enviado como texto: `"f-1"`, `["a"]`...
// Si el campo no se envió, devuelve "".
func (s sent) field(name string) string {
	return string(s.fields[name])
}

// changeOp es una operación que cambia algo, con lo que debe enviar.
type changeOp struct {
	name   string
	path   string
	run    func(c *Client, ctx context.Context) (any, error)
	fields map[string]string // además de request_id
	result string            // el resultado esperado, con %v
}

var changeOps = []changeOp{
	{"AddTags", api.PathFileAddTags,
		func(c *Client, ctx context.Context) (any, error) { return c.AddTags(ctx, "f-1", []string{"playa"}) },
		map[string]string{"file_id": `"f-1"`, "tags": `["playa"]`}, "5"},
	{"RemoveTags", api.PathFileRemoveTags,
		func(c *Client, ctx context.Context) (any, error) { return c.RemoveTags(ctx, "f-1", []string{"playa"}) },
		map[string]string{"file_id": `"f-1"`, "tags": `["playa"]`}, "5"},
	{"Rename", api.PathFileRename,
		func(c *Client, ctx context.Context) (any, error) { return c.Rename(ctx, "f-1", "nueva.jpg") },
		map[string]string{"file_id": `"f-1"`, "name": `"nueva.jpg"`}, "5"},
	{"Delete", api.PathFileDelete,
		func(c *Client, ctx context.Context) (any, error) { return c.Delete(ctx, "f-1") },
		map[string]string{"file_id": `"f-1"`}, "5"},
	{"DeleteByQuery", api.PathFileDeleteByQuery,
		func(c *Client, ctx context.Context) (any, error) { return c.DeleteByQuery(ctx, "playa") },
		map[string]string{"query": `"playa"`}, "map[f-1:4 f-2:2]"},
	{"AddTagsByQuery", api.PathFileAddTagsByQuery,
		func(c *Client, ctx context.Context) (any, error) {
			return c.AddTagsByQuery(ctx, "playa", []string{"2026"})
		},
		map[string]string{"query": `"playa"`, "tags": `["2026"]`}, "map[f-1:4 f-2:2]"},
	{"RemoveTagsByQuery", api.PathFileRemoveTagsByQuery,
		func(c *Client, ctx context.Context) (any, error) {
			return c.RemoveTagsByQuery(ctx, "playa", []string{"2026"})
		},
		map[string]string{"query": `"playa"`, "tags": `["2026"]`}, "map[f-1:4 f-2:2]"},
}

func TestEachChangeGoesToItsPathWithItsFieldsAndARequestID(t *testing.T) {
	for _, op := range changeOps {
		t.Run(op.name, func(t *testing.T) {
			rec := startRecorder(t, "")
			c := newClient(t, []string{rec.url}, "ana", "secreta")

			result, err := op.run(c, context.Background())

			if err != nil {
				t.Fatal(err)
			}
			if got := sprint(result); got != op.result {
				t.Errorf("resultado %s; se esperaba %s", got, op.result)
			}
			req := rec.all()[0]
			if req.path != op.path {
				t.Errorf("enviado a %s; se esperaba %s", req.path, op.path)
			}
			for name, want := range op.fields {
				if got := req.field(name); got != want {
					t.Errorf("%s = %s; se esperaba %s", name, got, want)
				}
			}
			if id := req.field("request_id"); len(id) < 3 { // `""` o ausente
				t.Errorf("request_id = %q; debía venir uno", id)
			}
		})
	}
}

func TestEachChangeUsesTheRequestIDItIsGiven(t *testing.T) {
	for _, op := range changeOps {
		t.Run(op.name, func(t *testing.T) {
			rec := startRecorder(t, "")
			c := newClient(t, []string{rec.url}, "ana", "secreta")

			if _, err := op.run(c, WithRequestID(context.Background(), "r-7")); err != nil {
				t.Fatal(err)
			}

			if id := rec.all()[0].field("request_id"); id != `"r-7"` {
				t.Errorf("request_id = %s; se esperaba \"r-7\"", id)
			}
		})
	}
}

func TestAnEmptyRequestIDIsRejectedBeforeSendingAnything(t *testing.T) {
	for _, op := range changeOps {
		t.Run(op.name, func(t *testing.T) {
			rec := startRecorder(t, "")
			c := newClient(t, []string{rec.url}, "ana", "secreta")

			_, err := op.run(c, WithRequestID(context.Background(), ""))

			if model.NameOf(err) != api.InvalidRequest || len(rec.all()) != 0 {
				t.Fatalf("error %v y %d peticiones; se esperaba %s y ninguna", err, len(rec.all()), api.InvalidRequest)
			}
		})
	}
}

func TestTwoChangesGetDifferentRequestIDs(t *testing.T) {
	rec := startRecorder(t, "")
	c := newClient(t, []string{rec.url}, "ana", "secreta")
	ctx := context.Background()

	c.AddTags(ctx, "f-1", []string{"playa"})
	c.AddTags(ctx, "f-1", []string{"playa"})

	reqs := rec.all()
	if reqs[0].field("request_id") == reqs[1].field("request_id") {
		t.Fatalf("los dos AddTags llevaron el request_id %s; son dos operaciones distintas", reqs[0].field("request_id"))
	}
}

func TestAChangeRetriedInAnotherGatewayKeepsItsRequestID(t *testing.T) {
	failing, up := startRecorder(t, api.ServiceUnavailable), startRecorder(t, "")
	c := newClient(t, []string{failing.url, up.url}, "ana", "secreta")

	if _, err := c.Rename(context.Background(), "f-1", "nueva.jpg"); err != nil {
		t.Fatal(err)
	}

	first, second := failing.all()[0].field("request_id"), up.all()[0].field("request_id")
	if first != second {
		t.Fatalf("el primer intento llevó %s y el segundo %s; debían ser iguales", first, second)
	}
}

func TestAChangeThatMaybeWasDoneSaysWhichRequestIDToRepeat(t *testing.T) {
	c := newClient(t, []string{startDown(t)}, "ana", "secreta")

	_, err := c.Delete(WithRequestID(context.Background(), "r-42"), "f-1")

	if model.NameOf(err) != api.ServiceUnavailable || !strings.Contains(err.Error(), "r-42") {
		t.Fatalf("error %v; se esperaba %s con el request_id r-42", err, api.ServiceUnavailable)
	}
	var maybe *MaybeDoneError
	if !errors.As(err, &maybe) || maybe.RequestID != "r-42" {
		t.Fatalf("error %#v; se esperaba un MaybeDoneError con el request_id r-42", err)
	}
}

func TestADefinitiveErrorDoesNotTalkAboutRepeating(t *testing.T) {
	rec := startRecorder(t, api.FileNotFound)
	c := newClient(t, []string{rec.url}, "ana", "secreta")

	_, err := c.Delete(context.Background(), "f-1")

	if model.NameOf(err) != api.FileNotFound || strings.Contains(err.Error(), "request_id") {
		t.Fatalf("error %v; se esperaba %s sin hablar del request_id", err, api.FileNotFound)
	}
}

func TestChangesWithoutTagsSendAnEmptyList(t *testing.T) {
	rec := startRecorder(t, "")
	c := newClient(t, []string{rec.url}, "ana", "secreta")

	c.AddTags(context.Background(), "f-1", nil)

	if tags := rec.all()[0].field("tags"); tags != "[]" {
		t.Fatalf("tags = %s; se esperaba []", tags)
	}
}

func TestQueryAndListReturnTheFilesAndSendNoRequestID(t *testing.T) {
	rec := startRecorder(t, "")
	c := newClient(t, []string{rec.url}, "ana", "secreta")
	ctx := context.Background()

	queried, err := c.Query(ctx, "playa AND NOT 2025")
	if err != nil {
		t.Fatal(err)
	}
	listed, err := c.List(ctx)
	if err != nil {
		t.Fatal(err)
	}

	want := "[{f-1 foto.jpg [playa] 3}]"
	if sprint(queried) != want || sprint(listed) != want {
		t.Errorf("Query dio %v y List %v; se esperaba %s", queried, listed, want)
	}
	reqs := rec.all()
	if reqs[0].path != api.PathFileQuery || reqs[0].field("query") != `"playa AND NOT 2025"` {
		t.Errorf("Query envió %s %v", reqs[0].path, reqs[0].fields)
	}
	if reqs[1].path != api.PathFileList {
		t.Errorf("List envió a %s", reqs[1].path)
	}
	for _, req := range reqs {
		if req.field("request_id") != "" {
			t.Errorf("%s envió un request_id; leer no lo necesita", req.path)
		}
	}
}

func TestListSendsNoQueryAtAll(t *testing.T) {
	rec := startRecorder(t, "")
	c := newClient(t, []string{rec.url}, "ana", "secreta")

	c.List(context.Background())

	// Sin el campo es "todos los archivos"; con "query": "" sería una
	// consulta vacía, que el sistema rechaza con InvalidQuery.
	if _, present := rec.all()[0].fields["query"]; present {
		t.Fatalf("List envió query = %s; no debía enviar el campo", rec.all()[0].field("query"))
	}
}

func TestNoOperationSendsTheUserInTheBody(t *testing.T) {
	rec := startRecorder(t, "")
	c := newClient(t, []string{rec.url}, "ana", "secreta")
	ctx := context.Background()

	for _, op := range changeOps {
		op.run(c, ctx)
	}
	c.Query(ctx, "playa")
	c.List(ctx)
	c.Get(ctx, "f-1")

	for _, req := range rec.all() {
		if user := req.field("user"); user != "" && user != `""` {
			t.Errorf("%s envió user = %s; el usuario va solo en la autenticación", req.path, user)
		}
	}
}

// sprint escribe un resultado con %v. Los mapas salen con las claves en orden,
// así que el texto es siempre el mismo.
func sprint(v any) string {
	return fmt.Sprintf("%v", v)
}
