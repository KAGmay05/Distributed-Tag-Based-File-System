package cleanup

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"testing"
	"time"
)

const testTimeout = 200 * time.Millisecond

// events apunta, en orden, a quién se le preguntó.
type events struct {
	mu   sync.Mutex
	list []string
}

func (e *events) add(name string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.list = append(e.list, name)
}

func (e *events) all() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.list)
}

// fakeStore guarda hashes en memoria.
type fakeStore struct {
	name   string
	events *events
	mu     sync.Mutex
	hashes map[string]bool
	delay  time.Duration // lo que tarda en contestar
	frozen bool          // no contesta nunca
	// afterList se llama justo después de leer la lista, antes de devolverla.
	afterList func()

	// Para la limpieza (cleaner_test.go).
	damaged    map[string]bool // copias que list muestra pero has y get rechazan
	failHas    bool            // has no contesta
	failDelete bool            // delete no contesta
	onDelete   func(hash string)
}

func newStore(name string, ev *events, hashes ...string) *fakeStore {
	s := &fakeStore{name: name, events: ev, hashes: map[string]bool{}, damaged: map[string]bool{}}
	for _, h := range hashes {
		s.hashes[h] = true
	}
	return s
}

func (s *fakeStore) add(hash string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hashes[hash] = true
}

func (s *fakeStore) List(ctx context.Context) ([]string, error) {
	if s.frozen {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	select {
	case <-time.After(s.delay):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	s.mu.Lock()
	hashes := slices.Sorted(maps.Keys(s.hashes))
	s.mu.Unlock()
	if s.afterList != nil {
		s.afterList()
	}
	s.events.add("list " + s.name)
	return hashes, nil
}

// fakeMeta sabe qué fichas hay y qué avisos de put están pendientes.
type fakeMeta struct {
	events  *events
	mu      sync.Mutex
	files   map[string]bool
	intents map[string]bool
	err     error
	frozen  bool
	// onAsk se llama al llegar la pregunta, antes de contestarla.
	onAsk func()
}

func newMeta(ev *events, files ...string) *fakeMeta {
	m := &fakeMeta{events: ev, files: map[string]bool{}, intents: map[string]bool{}}
	for _, h := range files {
		m.files[h] = true
	}
	return m
}

func (m *fakeMeta) addIntent(hash string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.intents[hash] = true
}

func (m *fakeMeta) ContentInUse(ctx context.Context) ([]string, error) {
	if m.onAsk != nil {
		m.onAsk()
	}
	m.events.add("meta")
	if m.frozen {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if m.err != nil {
		return nil, m.err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	inUse := maps.Clone(m.files)
	maps.Copy(inUse, m.intents)
	return slices.Sorted(maps.Keys(inUse)), nil
}

// put hace lo mismo que el gateway, en el mismo orden: primero el aviso en el
// meta y después los bytes en los stores. La ficha llegaría después.
func put(meta *fakeMeta, hash string, stores ...*fakeStore) {
	meta.addIntent(hash)
	for _, s := range stores {
		s.add(hash)
	}
}

func storesOf(list ...*fakeStore) map[string]*fakeStore {
	m := map[string]*fakeStore{}
	for _, s := range list {
		m[s.name] = s
	}
	return m
}

func mustSnapshot(t *testing.T, stores map[string]*fakeStore, meta Meta) Snapshot {
	t.Helper()
	snap, err := TakeSnapshot(context.Background(), stores, meta, testTimeout)
	if err != nil {
		t.Fatalf("TakeSnapshot: %v", err)
	}
	return snap
}

// looksOrphan da los contenidos que algún store guarda y que no están en uso.
func looksOrphan(snap Snapshot) []string {
	orphans := map[string]bool{}
	for _, hashes := range snap.Holdings {
		for _, h := range hashes {
			if !snap.InUse[h] {
				orphans[h] = true
			}
		}
	}
	return slices.Sorted(maps.Keys(orphans))
}

func TestSnapshotHasWhatEachStoreHoldsAndWhatIsInUse(t *testing.T) {
	ev := &events{}
	n1 := newStore("node1", ev, "a", "b")
	n2 := newStore("node2", ev, "b", "c")
	meta := newMeta(ev, "a", "b")

	snap := mustSnapshot(t, storesOf(n1, n2), meta)

	if !slices.Equal(snap.Holdings["node1"], []string{"a", "b"}) ||
		!slices.Equal(snap.Holdings["node2"], []string{"b", "c"}) || len(snap.Holdings) != 2 {
		t.Errorf("Holdings = %v", snap.Holdings)
	}
	if !snap.InUse["a"] || !snap.InUse["b"] || snap.InUse["c"] || len(snap.InUse) != 2 {
		t.Errorf("InUse = %v; se esperaba a y b", snap.InUse)
	}
	if got := looksOrphan(snap); !slices.Equal(got, []string{"c"}) {
		t.Errorf("parecen basura %v; se esperaba solo c", got)
	}
}

func TestTheMetaIsAskedOnlyAfterEveryStoreAnswered(t *testing.T) {
	ev := &events{}
	fast := newStore("node1", ev)
	slow := newStore("node2", ev)
	slow.delay = 100 * time.Millisecond

	mustSnapshot(t, storesOf(fast, slow), newMeta(ev))

	got := ev.all()
	if len(got) != 3 || got[2] != "meta" {
		t.Fatalf("orden de las preguntas = %v; el meta debía ser el último", got)
	}
}

func TestAStoreThatDoesNotAnswerIsLeftOut(t *testing.T) {
	ev := &events{}
	alive := newStore("node1", ev, "a")
	frozen := newStore("node2", ev, "a")
	frozen.frozen = true

	snap := mustSnapshot(t, storesOf(alive, frozen), newMeta(ev, "a"))

	if _, ok := snap.Holdings["node2"]; ok || len(snap.Holdings) != 1 {
		t.Fatalf("Holdings = %v; el store congelado no debía aparecer", snap.Holdings)
	}
	if got := ev.all(); got[len(got)-1] != "meta" {
		t.Fatalf("orden = %v; el meta debía preguntarse igualmente, al final", got)
	}
}

func TestIfTheMetaFailsThereIsNoSnapshot(t *testing.T) {
	ev := &events{}
	meta := newMeta(ev)
	meta.err = errors.New("meta caído")

	_, err := TakeSnapshot(context.Background(), storesOf(newStore("node1", ev, "a")), meta, testTimeout)

	if err == nil {
		t.Fatal("se esperaba un error: sin el meta no se sabe qué está en uso")
	}
}

func TestIfTheMetaDoesNotAnswerThereIsNoSnapshot(t *testing.T) {
	ev := &events{}
	meta := newMeta(ev)
	meta.frozen = true

	start := time.Now()
	_, err := TakeSnapshot(context.Background(), storesOf(newStore("node1", ev, "a")), meta, testTimeout)

	if err == nil {
		t.Fatal("se esperaba un error con el meta congelado")
	}
	if waited := time.Since(start); waited > 5*testTimeout {
		t.Fatalf("esperó %v al meta congelado; debía rendirse a los %v", waited, testTimeout)
	}
}

// Un put puede ocurrir en cualquier momento mientras se toma la foto. En
// ninguno su contenido debe parecer basura.
func TestAPutDuringTheSnapshotNeverLooksOrphan(t *testing.T) {
	moments := []string{
		"antes de empezar",
		"mientras se listan los stores",
		"entre los stores y el meta",
	}
	for _, moment := range moments {
		t.Run(moment, func(t *testing.T) {
			ev := &events{}
			n1 := newStore("node1", ev, "viejo")
			n2 := newStore("node2", ev, "viejo")
			n3 := newStore("node3", ev, "viejo")
			meta := newMeta(ev, "viejo")
			doPut := func() { put(meta, "nuevo", n1, n2, n3) }

			switch moment {
			case "antes de empezar":
				doPut()
			case "mientras se listan los stores":
				var once sync.Once
				n1.afterList = func() { once.Do(doPut) } // node1 ya listó; los otros quizá no
			case "entre los stores y el meta":
				meta.onAsk = doPut
			}

			snap := mustSnapshot(t, storesOf(n1, n2, n3), meta)

			if got := looksOrphan(snap); len(got) != 0 {
				t.Fatalf("parecen basura %v; un put a medias nunca debe parecerlo", got)
			}
		})
	}
}

// Esta prueba muestra por qué el orden importa: si se preguntara primero al
// meta, un put que empieza justo después parecería basura y se borraría.
func TestAskingTheMetaFirstWouldMakeAPutLookOrphan(t *testing.T) {
	ev := &events{}
	n1 := newStore("node1", ev)
	meta := newMeta(ev)

	// El orden equivocado: primero el meta...
	hashes, _ := meta.ContentInUse(context.Background())
	// ...entonces empieza un put...
	put(meta, "nuevo", n1)
	// ...y después se listan los stores.
	listed, _ := n1.List(context.Background())

	inUse := map[string]bool{}
	for _, h := range hashes {
		inUse[h] = true
	}
	wrong := Snapshot{Holdings: map[string][]string{"node1": listed}, InUse: inUse}
	if got := looksOrphan(wrong); !slices.Equal(got, []string{"nuevo"}) {
		t.Fatalf("parecen basura %v; con el orden equivocado se esperaba [nuevo]", got)
	}

	// Con TakeSnapshot, la misma situación no da basura.
	if got := looksOrphan(mustSnapshot(t, storesOf(n1), meta)); len(got) != 0 {
		t.Fatalf("con TakeSnapshot parecen basura %v; no debía haber", got)
	}
}
