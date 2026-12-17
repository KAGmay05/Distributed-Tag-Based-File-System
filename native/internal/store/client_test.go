package store

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"tagfs/internal/api"
	"tagfs/internal/model"
)

func wantName(t *testing.T, err error, name string) {
	t.Helper()
	if got := model.NameOf(err); got != name {
		t.Fatalf("error = %v, quería %s", err, name)
	}
}

// fakeStore arranca un store falso que contesta siempre con handler.
func fakeStore(t *testing.T, handler http.HandlerFunc) *Client {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	return NewClient(srv.URL)
}

func TestClientPutGetHas(t *testing.T) {
	ctx := context.Background()
	c := NewClient(startServer(t, t.TempDir()))

	for _, content := range [][]byte{data, {}, {0, 255, 10}} {
		hash := Hash(content)
		if ok, err := c.Has(ctx, hash); err != nil || ok {
			t.Fatalf("Has antes de guardar = %v, %v", ok, err)
		}
		if err := c.Put(ctx, hash, content); err != nil {
			t.Fatalf("Put: %v", err)
		}
		if ok, err := c.Has(ctx, hash); err != nil || !ok {
			t.Fatalf("Has después de guardar = %v, %v", ok, err)
		}
		got, err := c.Get(ctx, hash)
		if err != nil || !bytes.Equal(got, content) {
			t.Fatalf("Get = %q, %v; quería %q", got, err, content)
		}
	}
}

func TestClientReturnsContractErrors(t *testing.T) {
	ctx := context.Background()
	c := NewClient(startServer(t, t.TempDir()))

	_, err := c.Get(ctx, key)
	wantName(t, err, api.ContentNotFound)
	wantName(t, c.Put(ctx, key, []byte("otra cosa")), api.ContentCorrupted)
	wantName(t, c.Put(ctx, "../../config", data), api.InvalidRequest)
}

func TestClientWhenStoreIsDown(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	c := NewClient(srv.URL)
	srv.Close()

	wantName(t, c.Put(context.Background(), key, data), api.StorageUnavailable)
}

func TestClientWhenStoreTakesTooLong(t *testing.T) {
	release := make(chan struct{})
	c := fakeStore(t, func(w http.ResponseWriter, r *http.Request) { <-release })
	t.Cleanup(func() { close(release) })
	c.httpClient.Timeout = 50 * time.Millisecond

	wantName(t, c.Put(context.Background(), key, data), api.StorageUnavailable)
}

func TestClientRejectsAnswersOutsideTheContract(t *testing.T) {
	for _, status := range []int{http.StatusOK, http.StatusInternalServerError} {
		c := fakeStore(t, func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(status)
			io.WriteString(w, "esto no es json")
		})
		_, err := c.Get(context.Background(), key)
		wantName(t, err, api.StorageUnavailable)
	}
}

func TestClientDetectsBytesDamagedOnTheWay(t *testing.T) {
	c := fakeStore(t, func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{"content":"aG94YQ=="}`) // "hoxa"
	})
	_, err := c.Get(context.Background(), key)
	wantName(t, err, api.ContentCorrupted)
}
