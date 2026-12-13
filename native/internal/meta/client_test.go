package meta

import (
	"context"
	"net/http"
	"net/http/httptest"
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
