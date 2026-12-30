package repair

import (
	"bytes"
	"context"
	"maps"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"tagfs/internal/api"
	"tagfs/internal/model"
	"tagfs/internal/store"
)

// fakeStore es un store en memoria al que se le pueden provocar fallos.
type fakeStore struct {
	mu       sync.Mutex
	data     map[string][]byte
	dead     bool            // no contesta a nada
	frozen   bool            // List se queda esperando hasta que se cancela
	corrupt  map[string]bool // Get de estos hashes da ContentCorrupted
	failPuts bool            // Put siempre falla
	gets     int             // cuántas veces se le pidió un contenido
	puts     int             // cuántas veces se le guardó uno
}

func newFake() *fakeStore {
	return &fakeStore{data: map[string][]byte{}, corrupt: map[string]bool{}}
}

func (f *fakeStore) List(ctx context.Context) ([]string, error) {
	f.mu.Lock()
	dead, frozen := f.dead, f.frozen
	f.mu.Unlock()
	if frozen {
		<-ctx.Done()
		return nil, model.Errorf(api.StorageUnavailable, "congelado: %v", ctx.Err())
	}
	if dead {
		return nil, model.Errorf(api.StorageUnavailable, "muerto")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Sorted(maps.Keys(f.data)), nil
}

func (f *fakeStore) Get(ctx context.Context, hash string) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.gets++
	switch {
	case f.dead:
		return nil, model.Errorf(api.StorageUnavailable, "muerto")
	case f.corrupt[hash]:
		return nil, model.Errorf(api.ContentCorrupted, "copia dañada")
	}
	data, ok := f.data[hash]
	if !ok {
		return nil, model.Errorf(api.ContentNotFound, "no lo tengo")
	}
	return data, nil
}

func (f *fakeStore) Put(ctx context.Context, hash string, data []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.dead || f.failPuts {
		return model.Errorf(api.StorageUnavailable, "no puedo guardar")
	}
	f.puts++
	f.data[hash] = bytes.Clone(data)
	return nil
}

func (f *fakeStore) has(hash string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := f.data[hash]
	return ok
}

// fakeCluster son 5 stores falsos con el repairer que los repara.
type fakeCluster struct {
	stores   map[string]*fakeStore
	repairer *Repairer
}

func newFakeCluster(t *testing.T) *fakeCluster {
	t.Helper()
	c := &fakeCluster{stores: map[string]*fakeStore{}}
	asStores := map[string]Store{}
	for _, node := range nodes {
		c.stores[node] = newFake()
		asStores[node] = c.stores[node]
	}
	r, err := New(asStores, copies)
	if err != nil {
		t.Fatal(err)
	}
	r.listTimeout = 200 * time.Millisecond // para que un nodo congelado no alargue la prueba
	c.repairer = r
	return c
}

// put guarda un contenido en sus 3 nodos, como lo haría el gateway.
func (c *fakeCluster) put(content []byte) (hash string, order []string) {
	hash = store.Hash(content)
	order = c.repairer.ring.NodesFor(hash)
	for _, node := range order[:copies] {
		s := c.stores[node]
		s.mu.Lock()
		s.data[hash] = content
		s.mu.Unlock()
	}
	return hash, order
}

// liveHolders son los nodos vivos que tienen el contenido.
func (c *fakeCluster) liveHolders(hash string) []string {
	var found []string
	for _, node := range nodes {
		if !c.stores[node].dead && c.stores[node].has(hash) {
			found = append(found, node)
		}
	}
	return found
}

func TestRunCopiesAContentWhoseNodeDied(t *testing.T) {
	c := newFakeCluster(t)
	hash, order := c.put([]byte("foto"))
	c.stores[order[0]].dead = true

	report := c.repairer.Run(context.Background())

	if report.Planned != 1 || report.Copied != 1 || len(report.Failures) != 0 {
		t.Fatalf("informe %+v; se esperaba 1 planeada, 1 copiada y ningún fallo", report)
	}
	if got := c.liveHolders(hash); len(got) != copies || !slices.Contains(got, order[3]) {
		t.Fatalf("el contenido está en %v; se esperaban 3 nodos vivos, entre ellos %s", got, order[3])
	}
}

func TestReadingDoesNotTakeTheContentAwayFromTheSource(t *testing.T) {
	c := newFakeCluster(t)
	hash, order := c.put([]byte("foto"))
	c.stores[order[0]].dead = true

	c.repairer.Run(context.Background())

	for _, source := range order[1:3] {
		if !c.stores[source].has(hash) {
			t.Fatalf("%s ya no tiene el contenido: la reparación copia, no mueve", source)
		}
	}
}

func TestTheDeadNodeIsNotInAlive(t *testing.T) {
	c := newFakeCluster(t)
	c.stores["node3"].dead = true

	report := c.repairer.Run(context.Background())

	if want := []string{"node1", "node2", "node4", "node5"}; !slices.Equal(report.Alive, want) {
		t.Fatalf("vivos = %v; se esperaba %v", report.Alive, want)
	}
}

func TestAContentThatNeedsTwoCopiesIsReadOnce(t *testing.T) {
	c := newFakeCluster(t)
	hash, order := c.put([]byte("foto"))
	c.stores[order[0]].dead = true
	c.stores[order[1]].dead = true // solo queda order[2]: le faltan 2 copias

	report := c.repairer.Run(context.Background())

	if report.Copied != 2 {
		t.Fatalf("se hicieron %d copias; se esperaban 2", report.Copied)
	}
	if gets := c.stores[order[2]].gets; gets != 1 {
		t.Fatalf("el contenido se leyó %d veces; bastaba con 1", gets)
	}
	if got := c.liveHolders(hash); len(got) != copies {
		t.Fatalf("el contenido está en %v; se esperaban 3 nodos vivos", got)
	}
}

func TestADamagedSourceIsSkippedForTheNextOne(t *testing.T) {
	c := newFakeCluster(t)
	hash, order := c.put([]byte("foto"))
	c.stores[order[0]].dead = true
	c.stores[order[1]].corrupt[hash] = true // la primera fuente está dañada

	report := c.repairer.Run(context.Background())

	if report.Copied != 1 || len(report.Failures) != 0 {
		t.Fatalf("informe %+v; se esperaba copiar desde la segunda fuente", report)
	}
	if !bytes.Equal(c.stores[order[3]].data[hash], []byte("foto")) {
		t.Fatal("la copia nueva no tiene los bytes buenos")
	}
}

func TestWhenNoSourceWorksTheCopyIsReportedAsFailed(t *testing.T) {
	c := newFakeCluster(t)
	hash, order := c.put([]byte("foto"))
	c.stores[order[0]].dead = true
	c.stores[order[1]].corrupt[hash] = true
	c.stores[order[2]].corrupt[hash] = true

	report := c.repairer.Run(context.Background())

	if report.Copied != 0 || len(report.Failures) != 1 || report.Failures[0].To != order[3] {
		t.Fatalf("informe %+v; se esperaba un fallo al copiar a %s", report, order[3])
	}
	if c.stores[order[3]].has(hash) {
		t.Fatal("no se debía guardar nada si no hay una copia buena")
	}
}

func TestAFailedWriteDoesNotStopTheOtherCopies(t *testing.T) {
	c := newFakeCluster(t)
	hash, order := c.put([]byte("foto"))
	c.stores[order[0]].dead = true
	c.stores[order[1]].dead = true     // le faltan 2 copias: en order[3] y order[4]
	c.stores[order[3]].failPuts = true // la primera no se puede guardar

	report := c.repairer.Run(context.Background())

	if len(report.Failures) != 1 || report.Failures[0].To != order[3] {
		t.Fatalf("informe %+v; se esperaba un solo fallo, en %s", report, order[3])
	}
	if report.Copied != 1 || !c.stores[order[4]].has(hash) {
		t.Fatalf("informe %+v; la copia en %s debía hacerse igual", report, order[4])
	}
}

func TestAFrozenNodeDoesNotStopTheRound(t *testing.T) {
	c := newFakeCluster(t)
	hash, order := c.put([]byte("foto"))
	c.stores[order[0]].frozen = true

	start := time.Now()
	report := c.repairer.Run(context.Background())

	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("la ronda tardó %v: el nodo congelado la detuvo", took)
	}
	if slices.Contains(report.Alive, order[0]) {
		t.Fatalf("el nodo congelado %s no debía contar como vivo", order[0])
	}
	if !c.stores[order[3]].has(hash) {
		t.Fatal("el contenido del nodo congelado no se copió al suplente")
	}
}

func TestASecondRoundHasNothingToDo(t *testing.T) {
	c := newFakeCluster(t)
	for _, text := range []string{"uno", "dos", "tres", "cuatro", "cinco"} {
		c.put([]byte(text))
	}
	c.stores["node2"].dead = true
	c.repairer.Run(context.Background())

	again := c.repairer.Run(context.Background())

	if again.Planned != 0 {
		t.Fatalf("la segunda ronda planeó %d copias; no debía quedar nada", again.Planned)
	}
}

func TestACanceledRoundStops(t *testing.T) {
	c := newFakeCluster(t)
	_, order := c.put([]byte("foto"))
	c.stores[order[0]].dead = true
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	report := c.repairer.Run(ctx)

	if report.Copied != 0 {
		t.Fatalf("con la ronda cancelada se hicieron %d copias", report.Copied)
	}
}

func TestNewNeedsEnoughNodes(t *testing.T) {
	stores := map[string]Store{"node1": newFake(), "node2": newFake()}
	for _, n := range []int{0, 3} {
		if _, err := New(stores, n); err == nil {
			t.Errorf("New con %d copias y 2 nodos debía fallar", n)
		}
	}
}

// Con stores de verdad: 5 servidores HTTP con su carpeta en disco y los
// mismos clientes que usa el gateway.
func TestRunWithRealStores(t *testing.T) {
	servers := map[string]*httptest.Server{}
	clients := map[string]Store{}
	for _, node := range nodes {
		s, err := store.Open(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		servers[node] = httptest.NewServer(store.Handler(s))
		t.Cleanup(servers[node].Close)
		clients[node] = store.NewClient(servers[node].URL)
	}
	r, err := New(clients, copies)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	content := []byte("foto de verdad")
	hash := store.Hash(content)
	order := r.ring.NodesFor(hash)
	for _, node := range order[:copies] {
		if err := clients[node].Put(ctx, hash, content); err != nil {
			t.Fatal(err)
		}
	}

	servers[order[1]].Close() // muere uno de los que lo tenían
	report := r.Run(ctx)

	if report.Copied != 1 {
		t.Fatalf("informe %+v; se esperaba 1 copia", report)
	}
	got, err := clients[order[3]].Get(ctx, hash)
	if err != nil || !bytes.Equal(got, content) {
		t.Fatalf("el suplente %s tiene %q, %v", order[3], got, err)
	}
}
