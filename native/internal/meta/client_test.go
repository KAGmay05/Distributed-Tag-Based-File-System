package meta

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"tagfs/internal/api"
	"tagfs/internal/httpjson"
	"tagfs/internal/model"
)

func startClient(t *testing.T) *Client {
	t.Helper()
	_, url := startAlone(t)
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

	c := NewClient(down.URL)
	c.budget = 200 * time.Millisecond
	_, err := c.Get(context.Background(), api.GetRequest{User: "ana", FileID: "f1"})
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
	c.budget = 200 * time.Millisecond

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
		c := NewClient(other.URL)
		c.budget = 200 * time.Millisecond
		_, err := c.Get(context.Background(), api.GetRequest{User: "ana", FileID: "f1"})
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

type fakeMeta struct {
	url   string
	calls atomic.Int32
}

func serveFake(t *testing.T, answer http.HandlerFunc) *fakeMeta {
	t.Helper()
	f := &fakeMeta{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.calls.Add(1)
		io.Copy(io.Discard, r.Body)
		answer(w, r)
	}))
	t.Cleanup(srv.Close)
	f.url = srv.URL
	return f
}

func answerError(name, leader string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		httpjson.Write(w, api.HTTPStatus(name), api.ErrorResponse{Error: name, Message: "respuesta de prueba", Leader: leader})
	}
}

func answerJSON(v any) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		httpjson.Write(w, http.StatusOK, v)
	}
}

func unusedAddress(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	addr := l.Addr().String()
	l.Close()
	return "http://" + addr
}

func addMar(requestID string) api.TagsRequest {
	return api.TagsRequest{RequestID: requestID, User: "ana", FileID: "f1", Tags: []string{"mar"}}
}

func TestNewClientCleansItsAddresses(t *testing.T) {
	c := NewClient("http://a:8102/", " http://a:8102", "", "http://b:8102")
	if want := []string{"http://a:8102", "http://b:8102"}; !slices.Equal(c.urls, want) {
		t.Fatalf("direcciones = %q, se esperaba %q", c.urls, want)
	}
	for _, c := range []*Client{NewClient(), NewClient("", " ")} {
		_, err := c.Get(context.Background(), api.GetRequest{User: "ana", FileID: "f1"})
		wantError(t, err, api.ServiceUnavailable)
	}
}

func TestClientFollowsTheLeaderThatAFollowerPointsToAndRemembersIt(t *testing.T) {
	leader := serveFake(t, answerJSON(api.VersionResponse{Version: 2}))
	skipped := serveFake(t, answerJSON(api.VersionResponse{Version: 99}))
	follower := serveFake(t, answerError(api.NotLeader, leader.url+"/"))
	c := NewClient(follower.url, skipped.url, leader.url)

	for range 2 {
		version, err := c.AddTags(context.Background(), addMar(""))
		if err != nil || version != 2 {
			t.Fatalf("AddTags = %d, %v; se esperaba la versión 2 del líder", version, err)
		}
	}
	if follower.calls.Load() != 1 || skipped.calls.Load() != 0 || leader.calls.Load() != 2 {
		t.Fatalf("llamadas: seguidor %d, saltado %d, líder %d; se esperaba 1, 0 y 2",
			follower.calls.Load(), skipped.calls.Load(), leader.calls.Load())
	}
}

func TestClientTriesTheOtherAddressesWhenItDoesNotKnowTheLeader(t *testing.T) {
	leader := serveFake(t, answerJSON(api.VersionResponse{Version: 2}))
	lost := serveFake(t, answerError(api.NotLeader, ""))
	c := NewClient(lost.url, unusedAddress(t), leader.url)

	version, err := c.AddTags(context.Background(), addMar(""))
	if err != nil || version != 2 {
		t.Fatalf("AddTags = %d, %v; se esperaba la versión 2 del líder", version, err)
	}
}

func TestClientDoesNotRepeatAChangeThatMayHaveBeenApplied(t *testing.T) {
	for name, doubtful := range map[string]http.HandlerFunc{
		"ServiceUnavailable": answerError(api.ServiceUnavailable, ""),
		"no contesta a tiempo": func(w http.ResponseWriter, r *http.Request) {
			<-r.Context().Done()
		},
		"contesta algo que no se entiende": func(w http.ResponseWriter, r *http.Request) {
			w.Write([]byte("hola"))
		},
	} {
		t.Run(name, func(t *testing.T) {
			second := serveFake(t, answerJSON(api.VersionResponse{Version: 2}))
			first := serveFake(t, doubtful)
			c := NewClient(first.url, second.url)
			c.httpClient.Timeout = 100 * time.Millisecond

			_, err := c.AddTags(context.Background(), addMar(""))
			wantError(t, err, api.ServiceUnavailable)
			if second.calls.Load() != 0 {
				t.Fatalf("repitió en otra réplica un cambio sin request_id")
			}

			version, err := c.AddTags(context.Background(), addMar("r1"))
			if err != nil || version != 2 {
				t.Fatalf("con request_id: AddTags = %d, %v; se esperaba que lo repitiera en la otra réplica", version, err)
			}
		})
	}
}

func TestClientRepeatsReadsIntentsAndCreatesThatMayHaveBeenApplied(t *testing.T) {
	_, url := startAlone(t)
	ctx := context.Background()
	direct := NewClient(url)
	if err := direct.Intent(ctx, api.IntentRequest{FileID: "f1", ContentHash: "h1"}); err != nil {
		t.Fatalf("Intent: %v", err)
	}
	if _, err := direct.Create(ctx, createRequest("ana", "f1", "foto")); err != nil {
		t.Fatalf("Create: %v", err)
	}
	busy := serveFake(t, answerError(api.ServiceUnavailable, ""))

	for name, call := range map[string]func(c *Client) error{
		"intent": func(c *Client) error {
			return c.Intent(ctx, api.IntentRequest{FileID: "f2", ContentHash: "h2"})
		},
		"create repetido": func(c *Client) error {
			_, err := c.Create(ctx, createRequest("ana", "f1", "foto"))
			return err
		},
		"get": func(c *Client) error {
			_, err := c.Get(ctx, api.GetRequest{User: "ana", FileID: "f1"})
			return err
		},
		"query": func(c *Client) error {
			_, err := c.Query(ctx, api.QueryRequest{User: "ana", Query: "foto"})
			return err
		},
		"list": func(c *Client) error {
			_, err := c.List(ctx, api.ListRequest{User: "ana"})
			return err
		},
		"content-in-use": func(c *Client) error {
			_, err := c.ContentInUse(ctx)
			return err
		},
		"cambio con request_id": func(c *Client) error {
			_, err := c.RemoveTagsByQuery(ctx, api.TagsByQueryRequest{RequestID: "r1", User: "ana", Query: "foto", Tags: []string{"mar"}})
			return err
		},
	} {
		before := busy.calls.Load()
		if err := call(NewClient(busy.url, url)); err != nil {
			t.Errorf("%s: %v, se esperaba que lo repitiera en la otra réplica", name, err)
		}
		if busy.calls.Load() == before {
			t.Errorf("%s: no empezó por la primera dirección", name)
		}
	}
}

func TestClientGivesUpWhenNoReplicaIsTheLeaderAndPausesBetweenRounds(t *testing.T) {
	var replicas []*fakeMeta
	var urls []string
	for range 3 {
		f := serveFake(t, answerError(api.NotLeader, ""))
		replicas, urls = append(replicas, f), append(urls, f.url)
	}
	c := NewClient(urls...)
	c.budget = 300 * time.Millisecond

	start := time.Now()
	_, err := c.Get(context.Background(), api.GetRequest{User: "ana", FileID: "f1"})
	took := time.Since(start)
	wantError(t, err, api.ServiceUnavailable)
	if !strings.Contains(err.Error(), "líder") {
		t.Errorf("mensaje %q, se esperaba que dijera que no hay líder", err)
	}
	if took < 250*time.Millisecond || took > 3*time.Second {
		t.Errorf("se rindió a los %v, se esperaba a los 300 ms", took)
	}
	calls := 0
	for _, f := range replicas {
		calls += int(f.calls.Load())
	}
	if calls > 40 {
		t.Errorf("hizo %d intentos en 300 ms: no espera entre vueltas", calls)
	}
}

func TestClientGivesUpAtOnceWhenNoReplicaCanBeReached(t *testing.T) {
	c := NewClient(unusedAddress(t), unusedAddress(t), unusedAddress(t))

	start := time.Now()
	_, err := c.Get(context.Background(), api.GetRequest{User: "ana", FileID: "f1"})
	wantError(t, err, api.ServiceUnavailable)
	if took := time.Since(start); took > retryBudget/2 {
		t.Errorf("tardó %v en rendirse sin ninguna réplica a la que llegar", took)
	}
}

func TestClientKeepsWorkingWhileTwoMetaReplicasFall(t *testing.T) {
	set := newReplicaSet(t, 2*time.Second)
	set.startAll()
	var urls []string
	for _, id := range replicaIDs {
		urls = append(urls, set.urls[id])
	}
	c := NewClient(urls...)
	ctx := context.Background()
	put := func(fileID string) {
		t.Helper()
		if err := c.Intent(ctx, api.IntentRequest{FileID: fileID, ContentHash: "h1"}); err != nil {
			t.Fatalf("Intent(%s): %v", fileID, err)
		}
		if _, err := c.Create(ctx, createRequest("ana", fileID, "foto")); err != nil {
			t.Fatalf("Create(%s): %v", fileID, err)
		}
	}

	put("f1")
	leader := set.waitForLeader()
	other := replicaIDs[0]
	if other == leader {
		other = replicaIDs[1]
	}
	set.stop(leader)
	set.stop(other)

	put("f2")
	if _, err := c.AddTags(ctx, api.TagsRequest{RequestID: "r1", User: "ana", FileID: "f1", Tags: []string{"mar"}}); err != nil {
		t.Fatalf("AddTags con dos réplicas caídas: %v", err)
	}
	files, err := c.List(ctx, api.ListRequest{User: "ana"})
	if err != nil || len(files) != 2 {
		t.Fatalf("List = %+v, %v; se esperaban f1 y f2", files, err)
	}

	set.start(leader)
	set.start(other)
	set.waitForSameState(set.stateOf(set.waitForLeader()), replicaIDs...)
}
