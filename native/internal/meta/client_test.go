package meta

import (
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"testing"
	"time"

	"tagfs/internal/api"
	"tagfs/internal/model"
)

func startClient(t *testing.T) *Client {
	t.Helper()
	_, url := startServer(t)
	return NewClient(url + "/")
}

func TestClientCreatesAndGetsAFile(t *testing.T) {
	c := startClient(t)
	ctx := context.Background()

	if err := c.Intent(ctx, api.IntentRequest{FileID: "f1", ContentHash: "h1"}); err != nil {
		t.Fatalf("Intent: %v", err)
	}
	created, err := c.Create(ctx, createRequest("ana", "f1", "Foto"))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if created != (api.CreateResponse{FileID: "f1", Version: 1}) {
		t.Errorf("Create = %+v, se esperaba f1 en la versión 1", created)
	}

	file, err := c.Get(ctx, api.GetRequest{User: "ana", FileID: "f1"})
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if file.Name != "foto.jpg" || !slices.Equal(file.Tags, []string{"foto"}) || file.Version != 1 {
		t.Errorf("Get = %+v", file)
	}

	hashes, err := c.ContentInUse(ctx)
	if err != nil {
		t.Fatalf("ContentInUse: %v", err)
	}
	if !slices.Equal(hashes, []string{"h1"}) {
		t.Errorf("ContentInUse = %q, se esperaba [h1]", hashes)
	}
}

func clientPut(t *testing.T, c *Client, user, fileID string, tags ...string) {
	t.Helper()
	ctx := context.Background()
	if err := c.Intent(ctx, api.IntentRequest{FileID: fileID, ContentHash: "h1"}); err != nil {
		t.Fatalf("Intent: %v", err)
	}
	if _, err := c.Create(ctx, createRequest(user, fileID, tags...)); err != nil {
		t.Fatalf("Create: %v", err)
	}
}

func TestClientChangesAFile(t *testing.T) {
	c := startClient(t)
	ctx := context.Background()
	clientPut(t, c, "ana", "f1", "foto")

	wantStep := func(name string, version int, err error, wantVersion int, want api.File) {
		t.Helper()
		if err != nil || version != wantVersion {
			t.Fatalf("%s = %d, %v; se esperaba la versión %d", name, version, err, wantVersion)
		}
		got, err := c.Get(ctx, api.GetRequest{User: "ana", FileID: "f1"})
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("tras %s: %+v, %v; se esperaba %+v", name, got, err, want)
		}
	}

	file := api.File{FileID: "f1", Name: "foto.jpg", Tags: []string{"foto", "mar"}, ContentHash: "h1", Version: 2}
	version, err := c.AddTags(ctx, api.TagsRequest{User: "ana", FileID: "f1", Tags: []string{"mar"}})
	wantStep("AddTags", version, err, 2, file)

	file.Tags, file.Version = []string{"mar"}, 3
	version, err = c.RemoveTags(ctx, api.TagsRequest{User: "ana", FileID: "f1", Tags: []string{"foto"}})
	wantStep("RemoveTags", version, err, 3, file)

	file.Name, file.Version = "playa.jpg", 4
	version, err = c.Rename(ctx, api.RenameRequest{User: "ana", FileID: "f1", Name: "playa.jpg"})
	wantStep("Rename", version, err, 4, file)

	version, err = c.Delete(ctx, api.DeleteRequest{User: "ana", FileID: "f1"})
	if err != nil || version != 5 {
		t.Fatalf("Delete = %d, %v; se esperaba la versión 5", version, err)
	}
	_, err = c.Get(ctx, api.GetRequest{User: "ana", FileID: "f1"})
	wantError(t, err, api.FileNotFound)
}

func TestClientFindsAndChangesFilesByQuery(t *testing.T) {
	c := startClient(t)
	ctx := context.Background()
	clientPut(t, c, "ana", "f1", "foto")
	clientPut(t, c, "ana", "f2", "foto", "mar")
	clientPut(t, c, "ana", "f3")

	wantFound := func(name string, files []api.File, err error, want ...string) {
		t.Helper()
		if err != nil || !slices.Equal(fileIDs(files), want) {
			t.Fatalf("%s = %q, %v; se esperaba %q", name, fileIDs(files), err, want)
		}
	}
	wantChanged := func(name string, done map[string]int, err error, want map[string]int) {
		t.Helper()
		if err != nil || !reflect.DeepEqual(done, want) {
			t.Fatalf("%s = %v, %v; se esperaba %v", name, done, err, want)
		}
	}

	files, err := c.Query(ctx, api.QueryRequest{User: "ana", Query: "foto"})
	wantFound("Query", files, err, "f1", "f2")
	files, err = c.List(ctx, api.ListRequest{User: "ana"})
	wantFound("List", files, err, "f1", "f2", "f3")

	done, err := c.AddTagsByQuery(ctx, api.TagsByQueryRequest{User: "ana", Query: "foto", Tags: []string{"mar"}})
	wantChanged("AddTagsByQuery", done, err, map[string]int{"f1": 2, "f2": 1})
	done, err = c.RemoveTagsByQuery(ctx, api.TagsByQueryRequest{User: "ana", Query: "mar", Tags: []string{"foto"}})
	wantChanged("RemoveTagsByQuery", done, err, map[string]int{"f1": 3, "f2": 2})
	done, err = c.DeleteByQuery(ctx, api.DeleteByQueryRequest{User: "ana", Query: "mar"})
	wantChanged("DeleteByQuery", done, err, map[string]int{"f1": 4, "f2": 3})
	done, err = c.DeleteByQuery(ctx, api.DeleteByQueryRequest{User: "ana", Query: "mar"})
	wantChanged("DeleteByQuery sin archivos", done, err, map[string]int{})

	files, err = c.List(ctx, api.ListRequest{User: "ana"})
	wantFound("List", files, err, "f3")
}

func TestClientKeepsAnEmptyQueryInAList(t *testing.T) {
	empty := ""
	_, err := startClient(t).List(context.Background(), api.ListRequest{User: "ana", Query: &empty})
	wantError(t, err, api.InvalidQuery)
}

func TestClientReturnsTheErrorOfMetaAsAContractError(t *testing.T) {
	c := startClient(t)
	ctx := context.Background()

	_, err := c.Get(ctx, api.GetRequest{User: "ana", FileID: "f1"})
	wantError(t, err, api.FileNotFound)
	_, fromState := NewState().Get("ana", "f1")
	if err.Error() != fromState.Error() {
		t.Errorf("mensaje %q, se esperaba el de meta: %q", err, fromState)
	}

	_, err = c.Create(ctx, createRequest("ana", "f1"))
	wantError(t, err, api.IntentExpired)

	err = c.Intent(ctx, api.IntentRequest{FileID: "f1"})
	wantError(t, err, api.InvalidRequest)
}

func TestClientGivesServiceUnavailableWhenMetaIsDown(t *testing.T) {
	down := httptest.NewServer(http.NotFoundHandler())
	down.Close()

	_, err := NewClient(down.URL).Get(context.Background(), api.GetRequest{User: "ana", FileID: "f1"})
	wantError(t, err, api.ServiceUnavailable)
}

func TestClientGivesServiceUnavailableWhenMetaTakesTooLong(t *testing.T) {
	release := make(chan struct{})
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	t.Cleanup(slow.Close)
	t.Cleanup(func() { close(release) })

	c := NewClient(slow.URL)
	c.httpClient.Timeout = 50 * time.Millisecond

	start := time.Now()
	_, err := c.Get(context.Background(), api.GetRequest{User: "ana", FileID: "f1"})
	wantError(t, err, api.ServiceUnavailable)
	if waited := time.Since(start); waited > 5*time.Second {
		t.Errorf("esperó %v, se esperaba que se rindiera a los 50 ms", waited)
	}
}

func TestClientGivesServiceUnavailableForAnAnswerOutsideTheContract(t *testing.T) {
	for name, handler := range map[string]http.HandlerFunc{
		"502 en texto": func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "bad gateway", http.StatusBadGateway)
		},
		"200 que no es JSON": func(w http.ResponseWriter, r *http.Request) {
			w.Write([]byte("hola"))
		},
	} {
		other := httptest.NewServer(handler)
		_, err := NewClient(other.URL).Get(context.Background(), api.GetRequest{User: "ana", FileID: "f1"})
		other.Close()

		if got := model.NameOf(err); got != api.ServiceUnavailable {
			t.Errorf("%s: error %v, se esperaba ServiceUnavailable", name, err)
		}
	}
}

func TestClientStopsWhenTheCallerGivesUp(t *testing.T) {
	c := startClient(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := c.Get(ctx, api.GetRequest{User: "ana", FileID: "f1"})
	wantError(t, err, api.ServiceUnavailable)
}
