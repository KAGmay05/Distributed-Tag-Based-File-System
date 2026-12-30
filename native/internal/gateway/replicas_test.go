package gateway

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"tagfs/internal/api"
	"tagfs/internal/model"
	"tagfs/internal/ring"
	"tagfs/internal/store"
)

// fakeStore es el store de un nodo en memoria. onPut y onGet, si no son nil, se
// ejecutan antes de guardar o leer y pueden fallar o no terminar.
type fakeStore struct {
	onPut func(ctx context.Context) error
	onGet func(ctx context.Context) error

	mu    sync.Mutex
	saved map[string][]byte
	calls int
	reads int
}

func (f *fakeStore) Put(ctx context.Context, hash string, data []byte) error {
	f.mu.Lock()
	f.calls++
	f.mu.Unlock()
	if f.onPut != nil {
		if err := f.onPut(ctx); err != nil {
			return err
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.saved[hash] = data
	return nil
}

func (f *fakeStore) Get(ctx context.Context, hash string) ([]byte, error) {
	f.mu.Lock()
	f.reads++
	data, ok := f.saved[hash]
	f.mu.Unlock()
	if f.onGet != nil {
		if err := f.onGet(ctx); err != nil {
			return nil, err
		}
	}
	if !ok {
		return nil, model.Errorf(api.ContentNotFound, "no lo tengo")
	}
	return data, nil
}

func down(context.Context) error { return errors.New("apagado") }

func corrupted(context.Context) error {
	return model.Errorf(api.ContentCorrupted, "copia dañada")
}

func frozen(ctx context.Context) error {
	<-ctx.Done()
	return ctx.Err()
}

var (
	content     = []byte("hola")
	contentHash = store.Hash(content)
)

// cluster son cinco nodos. order es el orden del anillo para contentHash: los
// tres primeros guardan las copias y los otros dos son suplentes.
type cluster struct {
	replicas *Replicas
	nodes    map[string]*fakeStore
	order    []string
}

func newCluster(t *testing.T) *cluster {
	t.Helper()
	c := &cluster{nodes: map[string]*fakeStore{}}
	stores := map[string]contentStore{}
	var names []string
	for i := 1; i <= 5; i++ {
		name := fmt.Sprintf("nodo%d", i)
		names = append(names, name)
		c.nodes[name] = &fakeStore{saved: map[string][]byte{}}
		stores[name] = c.nodes[name]
	}
	replicas, err := NewReplicas(stores, 3)
	if err != nil {
		t.Fatal(err)
	}
	c.replicas = replicas
	c.order = ring.New(names).NodesFor(contentHash)
	return c
}

// at devuelve el nodo que ocupa la posición i del anillo para contentHash.
func (c *cluster) at(i int) *fakeStore { return c.nodes[c.order[i]] }

// wantCopiesAt comprueba que solo tienen copia los nodos de esas posiciones.
func (c *cluster) wantCopiesAt(t *testing.T, want ...int) {
	t.Helper()
	var got []int
	for i := range c.order {
		node := c.at(i)
		node.mu.Lock()
		if string(node.saved[contentHash]) == string(content) {
			got = append(got, i)
		}
		node.mu.Unlock()
	}
	if !slices.Equal(got, want) {
		t.Fatalf("hay copias en las posiciones %v, quería %v", got, want)
	}
}

func TestPutSavesThreeCopies(t *testing.T) {
	c := newCluster(t)
	if err := c.replicas.Put(context.Background(), contentHash, content); err != nil {
		t.Fatal(err)
	}
	c.wantCopiesAt(t, 0, 1, 2)
}

func TestTheCopiesAreSentAtTheSameTime(t *testing.T) {
	c := newCluster(t)
	var together sync.WaitGroup
	together.Add(3)
	for i := range 3 {
		// Ninguna termina hasta que han llegado las tres.
		c.at(i).onPut = func(context.Context) error {
			together.Done()
			together.Wait()
			return nil
		}
	}
	if err := c.replicas.Put(context.Background(), contentHash, content); err != nil {
		t.Fatal(err)
	}
}

func TestPutWaitsForTheThirdCopy(t *testing.T) {
	c := newCluster(t)
	release := make(chan struct{})
	c.at(2).onPut = func(context.Context) error { <-release; return nil }

	done := make(chan error, 1)
	go func() { done <- c.replicas.Put(context.Background(), contentHash, content) }()
	select {
	case err := <-done:
		t.Fatalf("contestó (%v) con solo dos copias", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestASubstituteReplacesEachFailedNode(t *testing.T) {
	cases := []struct {
		down []int
		want []int
	}{
		{down: []int{1}, want: []int{0, 2, 3}},
		{down: []int{0, 2}, want: []int{1, 3, 4}},
		{down: []int{0, 3}, want: []int{1, 2, 4}}, // también falla un suplente
	}
	for _, tc := range cases {
		c := newCluster(t)
		for _, i := range tc.down {
			c.at(i).onPut = down
		}
		if err := c.replicas.Put(context.Background(), contentHash, content); err != nil {
			t.Fatalf("con %v apagados: %v", tc.down, err)
		}
		c.wantCopiesAt(t, tc.want...)
	}
}

func TestPutFailsWhenThreeCopiesAreImpossible(t *testing.T) {
	c := newCluster(t)
	for _, i := range []int{0, 1, 4} {
		c.at(i).onPut = down
	}
	err := c.replicas.Put(context.Background(), contentHash, content)
	wantName(t, err, api.StorageUnavailable)
}

func TestAFrozenNodeIsReplacedAfterAWhile(t *testing.T) {
	c := newCluster(t)
	c.replicas.copyTimeout = 50 * time.Millisecond
	c.at(0).onPut = frozen
	if err := c.replicas.Put(context.Background(), contentHash, content); err != nil {
		t.Fatal(err)
	}
	c.wantCopiesAt(t, 1, 2, 3)
}

func TestNoSubstitutesAreTriedWhenTheOperationIsOver(t *testing.T) {
	c := newCluster(t)
	for i := range 3 {
		c.at(i).onPut = frozen
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err := c.replicas.Put(ctx, contentHash, content)
	wantName(t, err, api.StorageUnavailable)
	if calls := c.at(3).calls + c.at(4).calls; calls != 0 {
		t.Fatalf("se llamó %d veces a los suplentes", calls)
	}
}

func TestThereMustBeEnoughNodesForTheCopies(t *testing.T) {
	one := map[string]contentStore{"nodo1": &fakeStore{}}
	for _, copies := range []int{0, 2} {
		if _, err := NewReplicas(one, copies); err == nil {
			t.Errorf("aceptó %d copias con un nodo", copies)
		}
	}
}

// withCopies deja copias en esas posiciones del anillo.
func (c *cluster) withCopies(positions ...int) *cluster {
	for _, i := range positions {
		c.at(i).saved[contentHash] = content
	}
	return c
}

func (c *cluster) wantRead(t *testing.T) {
	t.Helper()
	got, err := c.replicas.Get(context.Background(), contentHash)
	if err != nil || string(got) != string(content) {
		t.Fatalf("Get = %q, %v", got, err)
	}
}

func (c *cluster) reads(i int) int {
	c.at(i).mu.Lock()
	defer c.at(i).mu.Unlock()
	return c.at(i).reads
}

func TestGetOnlyAsksTheFirstNodeWhenItAnswers(t *testing.T) {
	c := newCluster(t).withCopies(0, 1, 2)
	c.wantRead(t)
	if c.reads(0) != 1 || c.reads(1)+c.reads(2)+c.reads(3)+c.reads(4) != 0 {
		t.Fatal("preguntó a más nodos de los necesarios")
	}
}

func TestGetTriesAnotherCopy(t *testing.T) {
	for name, fail := range map[string]func(context.Context) error{"apagado": down, "dañado": corrupted} {
		c := newCluster(t).withCopies(0, 1, 2)
		c.at(0).onGet, c.at(1).onGet = fail, fail
		t.Log(name)
		c.wantRead(t)
	}
}

func TestGetFindsTheCopyOfASubstitute(t *testing.T) {
	c := newCluster(t).withCopies(4)
	c.wantRead(t)
}

func TestGetDoesNotWaitForAFrozenNode(t *testing.T) {
	c := newCluster(t).withCopies(0, 1, 2)
	c.replicas.readDelay = 20 * time.Millisecond
	c.at(0).onGet, c.at(1).onGet = frozen, frozen
	c.wantRead(t)
}

func TestGetAcceptsTheAnswerOfASlowNode(t *testing.T) {
	// El único que tiene copia tarda más que readDelay, pero no se le abandona.
	c := newCluster(t).withCopies(0)
	c.replicas.readDelay = 10 * time.Millisecond
	c.at(0).onGet = func(context.Context) error { time.Sleep(100 * time.Millisecond); return nil }
	c.wantRead(t)
}

func TestGetSaysWhyThereIsNoGoodCopy(t *testing.T) {
	cases := []struct {
		name  string
		onGet map[int]func(context.Context) error
		want  string
	}{
		{"nadie la tiene", nil, api.ContentNotFound},
		{"la única copia está dañada", map[int]func(context.Context) error{1: corrupted}, api.ContentCorrupted},
		{"un nodo no contesta", map[int]func(context.Context) error{0: down, 1: corrupted}, api.StorageUnavailable},
	}
	for _, tc := range cases {
		c := newCluster(t)
		for i, onGet := range tc.onGet {
			c.at(i).onGet = onGet
		}
		_, err := c.replicas.Get(context.Background(), contentHash)
		t.Log(tc.name)
		wantName(t, err, tc.want)
	}
}

func TestGetEndsWhenTheOperationIsOver(t *testing.T) {
	c := newCluster(t).withCopies(0, 1, 2)
	for i := range c.order {
		c.at(i).onGet = frozen
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := c.replicas.Get(ctx, contentHash)
	wantName(t, err, api.StorageUnavailable)
}

func TestWhatPutSavesWithNodesDownCanBeRead(t *testing.T) {
	c := newCluster(t)
	c.at(0).onPut, c.at(1).onPut = down, down
	if err := c.replicas.Put(context.Background(), contentHash, content); err != nil {
		t.Fatal(err)
	}
	c.wantRead(t)
}
