package meta

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"tagfs/internal/api"
)

type starter func(*testing.T) (*Server, string)

var servers = []struct {
	name  string
	start starter
}{
	{"sin Raft", startAlone},
	{"con un Raft de un nodo", startLoneReplica},
}

func forEachServer(t *testing.T, test func(t *testing.T, startServer starter)) {
	for _, s := range servers {
		t.Run(s.name, func(t *testing.T) { test(t, s.start) })
	}
}

func startAlone(t *testing.T) (*Server, string) {
	t.Helper()
	srv := NewServer()
	httpServer := httptest.NewServer(srv.Handler())
	t.Cleanup(httpServer.Close)
	return srv, httpServer.URL
}

func postRaw(t *testing.T, url, path, body string) (int, string) {
	t.Helper()
	r, err := http.Post(url+path, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("POST %s: %v", path, err)
	}
	defer r.Body.Close()
	answer, err := io.ReadAll(r.Body)
	if err != nil {
		t.Fatal(err)
	}
	return r.StatusCode, strings.TrimSpace(string(answer))
}

func post(t *testing.T, url, path string, req, resp any) int {
	t.Helper()
	body, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	status, answer := postRaw(t, url, path, string(body))
	if err := json.Unmarshal([]byte(answer), resp); err != nil {
		t.Fatalf("la respuesta de %s no es un solo JSON: %s", path, answer)
	}
	return status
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

func wantVersion(t *testing.T, url, path string, req any, version int) {
	t.Helper()
	var resp api.VersionResponse
	mustPost(t, url, path, req, &resp)
	if resp.Version != version {
		t.Fatalf("POST %s: versión %d, se esperaba %d", path, resp.Version, version)
	}
}

func wantFiles(t *testing.T, url, path string, req any, want ...string) {
	t.Helper()
	var resp api.FilesResponse
	mustPost(t, url, path, req, &resp)
	if got := fileIDs(resp.Files); !slices.Equal(got, want) {
		t.Fatalf("POST %s: archivos %q, se esperaba %q", path, got, want)
	}
}

func wantBulk(t *testing.T, url, path string, req any, want map[string]int) {
	t.Helper()
	var resp api.BulkResponse
	mustPost(t, url, path, req, &resp)
	if !reflect.DeepEqual(resp.Done, want) {
		t.Fatalf("POST %s: done %v, se esperaba %v", path, resp.Done, want)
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
	forEachServer(t, func(t *testing.T, startServer starter) {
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
	})
}

func TestServerChangesAFile(t *testing.T) {
	forEachServer(t, func(t *testing.T, startServer starter) {
		_, url := startServer(t)
		putOverHTTP(t, url, createRequest("ana", "f1", "foto"))

		wantVersion(t, url, api.PathAddTags, api.TagsRequest{User: "ana", FileID: "f1", Tags: []string{"Playa", "mar"}}, 2)
		wantVersion(t, url, api.PathRemoveTags, api.TagsRequest{User: "ana", FileID: "f1", Tags: []string{"foto"}}, 3)
		wantVersion(t, url, api.PathRename, api.RenameRequest{User: "ana", FileID: "f1", Name: "verano.jpg"}, 4)

		var got api.File
		mustPost(t, url, api.PathGet, api.GetRequest{User: "ana", FileID: "f1"}, &got)
		want := api.File{FileID: "f1", Name: "verano.jpg", Tags: []string{"mar", "playa"}, ContentHash: "h1", Version: 4}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("get = %+v, se esperaba %+v", got, want)
		}

		wantVersion(t, url, api.PathDelete, api.DeleteRequest{User: "ana", FileID: "f1"}, 5)
		wantHTTPError(t, url, api.PathGet, api.GetRequest{User: "ana", FileID: "f1"}, api.FileNotFound)
	})
}

func TestServerFindsTheFilesOfEachUser(t *testing.T) {
	forEachServer(t, func(t *testing.T, startServer starter) {
		_, url := startServer(t)
		putOverHTTP(t, url, createRequest("ana", "f2", "foto", "mar"))
		putOverHTTP(t, url, createRequest("ana", "f1", "foto"))
		putOverHTTP(t, url, createRequest("bea", "f3", "foto"))

		wantFiles(t, url, api.PathQuery, api.QueryRequest{User: "ana", Query: "foto"}, "f1", "f2")
		wantFiles(t, url, api.PathQuery, api.QueryRequest{User: "ana", Query: "foto AND NOT mar"}, "f1")
		wantFiles(t, url, api.PathList, api.ListRequest{User: "ana"}, "f1", "f2")
		wantFiles(t, url, api.PathList, api.ListRequest{User: "bea"}, "f3")

		query := "mar"
		wantFiles(t, url, api.PathList, api.ListRequest{User: "ana", Query: &query}, "f2")
	})
}

func TestServerTellsAListWithoutAQueryFromAnEmptyQuery(t *testing.T) {
	forEachServer(t, func(t *testing.T, startServer starter) {
		_, url := startServer(t)
		putOverHTTP(t, url, createRequest("ana", "f1"))

		for _, body := range []string{`{"user":"ana"}`, `{"user":"ana","query":null}`} {
			if status, answer := postRaw(t, url, api.PathList, body); status != http.StatusOK || !strings.Contains(answer, `"f1"`) {
				t.Errorf("list con %s: %d %s, se esperaba la lista completa", body, status, answer)
			}
		}

		empty := ""
		wantHTTPError(t, url, api.PathList, api.ListRequest{User: "ana", Query: &empty}, api.InvalidQuery)
	})
}

func TestServerChangesFilesByQuery(t *testing.T) {
	forEachServer(t, func(t *testing.T, startServer starter) {
		_, url := startServer(t)
		putOverHTTP(t, url, createRequest("ana", "f1", "foto"))
		putOverHTTP(t, url, createRequest("ana", "f2", "foto", "mar"))
		putOverHTTP(t, url, createRequest("bea", "f3", "foto"))

		wantBulk(t, url, api.PathAddTagsByQuery,
			api.TagsByQueryRequest{User: "ana", Query: "foto", Tags: []string{"mar"}}, map[string]int{"f1": 2, "f2": 1})
		wantBulk(t, url, api.PathRemoveTagsByQuery,
			api.TagsByQueryRequest{User: "ana", Query: "mar", Tags: []string{"foto"}}, map[string]int{"f1": 3, "f2": 2})
		wantFiles(t, url, api.PathQuery, api.QueryRequest{User: "ana", Query: "foto"})
		wantBulk(t, url, api.PathDeleteByQuery,
			api.DeleteByQueryRequest{User: "ana", Query: "mar"}, map[string]int{"f1": 4, "f2": 3})

		wantFiles(t, url, api.PathList, api.ListRequest{User: "ana"})
		wantFiles(t, url, api.PathList, api.ListRequest{User: "bea"}, "f3")
	})
}

func TestServerAnswersAnEmptyCollectionAndNotNull(t *testing.T) {
	forEachServer(t, func(t *testing.T, startServer starter) {
		_, url := startServer(t)

		for _, c := range []struct{ path, body, want string }{
			{api.PathList, `{"user":"ana"}`, `{"files":[]}`},
			{api.PathQuery, `{"user":"ana","query":"foto"}`, `{"files":[]}`},
			{api.PathDeleteByQuery, `{"user":"ana","query":"foto","request_id":"r1"}`, `{"done":{}}`},
			{api.PathDeleteByQuery, `{"user":"ana","query":"foto","request_id":"r1"}`, `{"done":{}}`},
			{api.PathAddTagsByQuery, `{"user":"ana","query":"foto","tags":["mar"]}`, `{"done":{}}`},
			{api.PathRemoveTagsByQuery, `{"user":"ana","query":"foto","tags":["mar"]}`, `{"done":{}}`},
		} {
			if status, answer := postRaw(t, url, c.path, c.body); status != http.StatusOK || answer != c.want {
				t.Errorf("%s: %d %s, se esperaba 200 %s", c.path, status, answer, c.want)
			}
		}
	})
}

// Cada cambio se hace, se deshace con otra petición y se repite con el mismo
// request_id: la repetición contesta lo mismo y no vuelve a cambiar nada.
func TestServerDoesNotApplyARepeatedChangeAgain(t *testing.T) {
	forEachServer(t, func(t *testing.T, startServer starter) {
		foto, mar := []string{"foto"}, []string{"mar"}
		addMar := api.TagsRequest{User: "ana", FileID: "f1", Tags: mar}
		addFoto := api.TagsRequest{User: "ana", FileID: "f1", Tags: foto}

		for _, c := range []struct {
			path     string
			req      any
			undoPath string
			undo     any
		}{
			{api.PathAddTags, api.TagsRequest{RequestID: "r1", User: "ana", FileID: "f1", Tags: mar},
				api.PathRemoveTags, addMar},
			{api.PathRemoveTags, api.TagsRequest{RequestID: "r1", User: "ana", FileID: "f1", Tags: foto},
				api.PathAddTags, addFoto},
			{api.PathRename, api.RenameRequest{RequestID: "r1", User: "ana", FileID: "f1", Name: "otro.jpg"},
				api.PathRename, api.RenameRequest{User: "ana", FileID: "f1", Name: "foto.jpg"}},
			{api.PathAddTagsByQuery, api.TagsByQueryRequest{RequestID: "r1", User: "ana", Query: "foto", Tags: mar},
				api.PathRemoveTags, addMar},
			{api.PathRemoveTagsByQuery, api.TagsByQueryRequest{RequestID: "r1", User: "ana", Query: "foto", Tags: foto},
				api.PathAddTags, addFoto},
		} {
			_, url := startServer(t)
			putOverHTTP(t, url, createRequest("ana", "f1", "foto"))

			var first, again map[string]any
			var undone api.VersionResponse
			mustPost(t, url, c.path, c.req, &first)
			mustPost(t, url, c.undoPath, c.undo, &undone)
			mustPost(t, url, c.path, c.req, &again)

			if !reflect.DeepEqual(first, again) {
				t.Errorf("%s: la repetición contestó %v y la primera %v", c.path, again, first)
			}
			var got api.File
			mustPost(t, url, api.PathGet, api.GetRequest{User: "ana", FileID: "f1"}, &got)
			want := api.File{FileID: "f1", Name: "foto.jpg", Tags: foto, ContentHash: "h1", Version: 3}
			if undone.Version != 3 || !reflect.DeepEqual(got, want) {
				t.Errorf("%s: tras la repetición quedó %+v, se esperaba %+v", c.path, got, want)
			}
		}
	})
}

// Un borrado no se puede deshacer: se comprueba con un archivo que aparece
// entre la petición y su repetición.
func TestServerDoesNotDeleteNewFilesWhenADeleteIsRepeated(t *testing.T) {
	forEachServer(t, func(t *testing.T, startServer starter) {
		for _, c := range []struct {
			path string
			req  any
			want string
		}{
			{api.PathDelete, api.DeleteRequest{RequestID: "r1", User: "ana", FileID: "f1"}, api.FileNotFound},
			{api.PathDeleteByQuery, api.DeleteByQueryRequest{RequestID: "r1", User: "ana", Query: "foto"}, ""},
		} {
			_, url := startServer(t)

			var first, again api.ErrorResponse
			firstStatus := post(t, url, c.path, c.req, &first)
			if first.Error != c.want {
				t.Fatalf("%s: error %q, se esperaba %q", c.path, first.Error, c.want)
			}
			putOverHTTP(t, url, createRequest("ana", "f1", "foto"))
			if status := post(t, url, c.path, c.req, &again); status != firstStatus || again != first {
				t.Errorf("%s: la repetición contestó %d %+v y la primera %d %+v", c.path, status, again, firstStatus, first)
			}
			wantFiles(t, url, api.PathList, api.ListRequest{User: "ana"}, "f1")
		}
	})
}

func TestServerAnswersEachErrorWithItsHTTPCode(t *testing.T) {
	forEachServer(t, func(t *testing.T, startServer starter) {
		_, url := startServer(t)
		putOverHTTP(t, url, createRequest("ana", "f1"))

		wantHTTPError(t, url, api.PathGet, api.GetRequest{User: "bea", FileID: "f1"}, api.FileNotFound)
		wantHTTPError(t, url, api.PathCreate, createRequest("ana", "f2"), api.IntentExpired)
		wantHTTPError(t, url, api.PathCreate, createRequest("", "f2"), api.InvalidRequest)
		wantHTTPError(t, url, api.PathCreate, createRequest("ana", "f2", "a b"), api.InvalidTag)
		wantHTTPError(t, url, api.PathCreate, createRequest("bea", "f1"), api.FileIDConflict)
		wantHTTPError(t, url, api.PathIntent, api.IntentRequest{FileID: "f2"}, api.InvalidRequest)

		wantHTTPError(t, url, api.PathAddTags, api.TagsRequest{User: "bea", FileID: "f1", Tags: []string{"mar"}}, api.FileNotFound)
		wantHTTPError(t, url, api.PathRemoveTags, api.TagsRequest{User: "ana", FileID: "f1", Tags: []string{"a b"}}, api.InvalidTag)
		wantHTTPError(t, url, api.PathRename, api.RenameRequest{User: "bea", FileID: "f1", Name: "x"}, api.FileNotFound)
		wantHTTPError(t, url, api.PathDelete, api.DeleteRequest{User: "bea", FileID: "f1"}, api.FileNotFound)
		wantHTTPError(t, url, api.PathQuery, api.QueryRequest{User: "ana", Query: "foto AND"}, api.InvalidQuery)
		wantHTTPError(t, url, api.PathList, api.ListRequest{}, api.InvalidRequest)
		wantHTTPError(t, url, api.PathDeleteByQuery, api.DeleteByQueryRequest{User: "ana", Query: "NOT foto"}, api.InvalidQuery)
		wantHTTPError(t, url, api.PathAddTagsByQuery, api.TagsByQueryRequest{User: "ana", Query: "foto", Tags: []string{"a b"}}, api.InvalidTag)
		wantHTTPError(t, url, api.PathRemoveTagsByQuery, api.TagsByQueryRequest{User: "ana", Query: "(", Tags: []string{"mar"}}, api.InvalidQuery)
	})
}

func TestServerRejectsABodyThatIsNotJSON(t *testing.T) {
	forEachServer(t, func(t *testing.T, startServer starter) {
		_, url := startServer(t)

		for _, path := range []string{
			api.PathIntent, api.PathCreate, api.PathGet, api.PathAddTags, api.PathRemoveTags, api.PathRename,
			api.PathDelete, api.PathQuery, api.PathList, api.PathDeleteByQuery, api.PathAddTagsByQuery,
			api.PathRemoveTagsByQuery,
		} {
			status, answer := postRaw(t, url, path, "{no es json")
			var resp api.ErrorResponse
			if err := json.Unmarshal([]byte(answer), &resp); err != nil {
				t.Fatalf("%s: la respuesta no es un solo JSON: %s", path, answer)
			}
			if status != http.StatusBadRequest || resp.Error != api.InvalidRequest {
				t.Errorf("%s: %d %q, se esperaba 400 InvalidRequest", path, status, resp.Error)
			}
		}
	})
}

func TestServerOnlyAcceptsPOST(t *testing.T) {
	forEachServer(t, func(t *testing.T, startServer starter) {
		_, url := startServer(t)

		r, err := http.Get(url + api.PathGet)
		if err != nil {
			t.Fatal(err)
		}
		r.Body.Close()
		if r.StatusCode != http.StatusMethodNotAllowed {
			t.Errorf("GET: código %d, se esperaba 405", r.StatusCode)
		}
	})
}

func TestServerPutsItsOwnTimeOnEachCommand(t *testing.T) {
	forEachServer(t, func(t *testing.T, startServer starter) {
		srv, url := startServer(t)
		clock := t0
		srv.now = func() time.Time { return clock }

		var empty struct{}
		mustPost(t, url, api.PathIntent, api.IntentRequest{FileID: "f1", ContentHash: "h1"}, &empty)
		clock = t0.Add(intentTTL)

		wantHTTPError(t, url, api.PathCreate, createRequest("ana", "f1"), api.IntentExpired)
	})
}

func TestServerGivesTheContentInUse(t *testing.T) {
	forEachServer(t, func(t *testing.T, startServer starter) {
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
	})
}

func TestServerHandlesManyRequestsAtOnce(t *testing.T) {
	forEachServer(t, func(t *testing.T, startServer starter) {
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
	})
}

func TestServerRefusesACommandTooBigForTheLog(t *testing.T) {
	forEachServer(t, func(t *testing.T, startServer starter) {
		_, url := startServer(t)
		name := strings.Repeat("<", maxCommandBytes/5)
		body := `{"user":"ana","file_id":"f1","name":"` + name + `","content_hash":"h1"}`
		status, answer := postRaw(t, url, api.PathCreate, body)
		var resp api.ErrorResponse
		if err := json.Unmarshal([]byte(answer), &resp); err != nil {
			t.Fatalf("la respuesta no es JSON: %.200s", answer)
		}
		if status != http.StatusBadRequest || resp.Error != api.InvalidRequest || !strings.Contains(resp.Message, "comando") {
			t.Fatalf("%d %+v, se esperaba 400 InvalidRequest por el tamaño del comando", status, resp)
		}
	})
}
