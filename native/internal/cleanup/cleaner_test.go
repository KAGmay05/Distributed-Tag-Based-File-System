package cleanup

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"
)

// Lo que guardaría un store de verdad para cada hash de las pruebas.
func content(hash string) []byte { return []byte("bytes de " + hash) }

func (s *fakeStore) Has(ctx context.Context, hash string) (bool, error) {
	if s.failHas {
		return false, errors.New("has no contesta")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hashes[hash] && !s.damaged[hash], nil
}

func (s *fakeStore) Get(ctx context.Context, hash string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case !s.hashes[hash]:
		return nil, errors.New("no está")
	case s.damaged[hash]:
		return nil, errors.New("copia dañada")
	}
	return content(hash), nil
}

func (s *fakeStore) Put(ctx context.Context, hash string, data []byte) error {
	if !bytes.Equal(data, content(hash)) {
		return errors.New("los bytes no coinciden con el hash")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hashes[hash] = true
	delete(s.damaged, hash)
	return nil
}

func (s *fakeStore) Delete(ctx context.Context, hash string) (bool, error) {
	if s.failDelete {
		return false, errors.New("delete no contesta")
	}
	if s.onDelete != nil {
		s.onDelete(hash)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	existed := s.hashes[hash]
	delete(s.hashes, hash)
	return existed, nil
}

func (m *fakeMeta) use(hash string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.files[hash] = true
}

func (m *fakeMeta) forget(hash string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.files, hash)
}

// cluster son cinco stores falsos, un meta falso y una limpieza con un reloj
// que solo avanza cuando la prueba lo dice.
type cluster struct {
	stores  map[string]*fakeStore
	meta    *fakeMeta
	cleaner *Cleaner
	clock   time.Time
}

func newCluster(t *testing.T) *cluster {
	t.Helper()
	ev := &events{}
	c := &cluster{stores: map[string]*fakeStore{}, meta: newMeta(ev), clock: time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)}
	stores := map[string]Store{}
	for _, node := range nodes {
		c.stores[node] = newStore(node, ev)
		stores[node] = c.stores[node]
	}
	cleaner, err := New(stores, c.meta, copies)
	if err != nil {
		t.Fatal(err)
	}
	cleaner.timeout = testTimeout
	cleaner.copyTimeout = testTimeout
	cleaner.now = func() time.Time { return c.clock }
	c.cleaner = cleaner
	return c
}

func (c *cluster) place(hash string, nodes ...string) {
	for _, node := range nodes {
		c.stores[node].add(hash)
	}
}

// holders da, ordenados, los nodos que tienen hash.
func (c *cluster) holders(hash string) []string {
	var out []string
	for node, s := range c.stores {
		s.mu.Lock()
		if s.hashes[hash] {
			out = append(out, node)
		}
		s.mu.Unlock()
	}
	slices.Sort(out)
	return out
}

func (c *cluster) run() Report { return c.cleaner.Run(context.Background()) }

func (c *cluster) wait(d time.Duration) { c.clock = c.clock.Add(d) }

// askCount hace que el meta llame a f con el número de cada pregunta:
// 1 es la de la foto, 2 la de justo antes de borrar y 3 la de después.
func (c *cluster) askCount(f func(n int)) {
	n := 0
	c.meta.onAsk = func() { n++; f(n) }
}

func sorted(list []string) []string { return slices.Sorted(slices.Values(list)) }

func wantHolders(t *testing.T, c *cluster, hash string, want []string) {
	t.Helper()
	if got := c.holders(hash); !slices.Equal(got, sorted(want)) {
		t.Fatalf("%s está en %v; se esperaba en %v", hash, got, sorted(want))
	}
}

// --- Copias de más ---

func TestAnExtraCopyIsRemovedWhenTheGoodOnesAreHealthy(t *testing.T) {
	c := newCluster(t)
	o := order("foto")
	c.place("foto", o[:4]...)
	c.meta.use("foto")

	report := c.run()

	wantHolders(t, c, "foto", o[:3])
	if report.Removed != 1 || report.Kept != 0 {
		t.Fatalf("report = %+v; se esperaba 1 borrada", report)
	}
}

func TestAnExtraCopyIsKeptWhenAGoodOneIsDamaged(t *testing.T) {
	c := newCluster(t)
	o := order("foto")
	c.place("foto", o[:4]...)
	c.meta.use("foto")
	c.stores[o[1]].damaged["foto"] = true // list la muestra, pero está dañada

	report := c.run()

	wantHolders(t, c, "foto", o[:4])
	if report.Removed != 0 || report.Kept != 1 {
		t.Fatalf("report = %+v; la copia de más podía ser la única buena", report)
	}
}

func TestAnExtraCopyIsKeptWhenAGoodNodeDoesNotAnswerHas(t *testing.T) {
	c := newCluster(t)
	o := order("foto")
	c.place("foto", o[:4]...)
	c.meta.use("foto")
	c.stores[o[2]].failHas = true

	report := c.run()

	wantHolders(t, c, "foto", o[:4])
	if report.Kept != 1 {
		t.Fatalf("report = %+v; sin saber si la buena está sana, no se borra", report)
	}
}

// Es la demostración del A7: muere un nodo bueno, la reparación copia al
// siguiente y el nodo vuelve. Al final quedan 3 copias, no 4.
func TestWhenADeadNodeComesBackTheCopiesGoBackToThree(t *testing.T) {
	c := newCluster(t)
	o := order("foto")
	c.place("foto", o[:3]...)
	c.meta.use("foto")

	c.stores[o[1]].frozen = true
	c.place("foto", o[3]) // lo que copió la reparación
	if report := c.run(); report.Removed != 0 {
		t.Fatalf("con %s muerto no debía borrarse nada: %+v", o[1], report)
	}

	c.stores[o[1]].frozen = false
	c.run()

	wantHolders(t, c, "foto", o[:3])
}

// --- Huérfanos ---

func TestAnOrphanWaitsForTheGraceBeforeBeingRemoved(t *testing.T) {
	c := newCluster(t)
	o := order("viejo")
	c.place("viejo", o[0], o[2], o[4]) // nadie lo usa

	if r := c.run(); r.Waiting != 1 || r.Removed != 0 {
		t.Fatalf("primera ronda: %+v; debía esperar", r)
	}
	c.wait(defaultOrphanGrace - time.Second)
	if r := c.run(); r.Waiting != 1 || r.Removed != 0 {
		t.Fatalf("antes del margen: %+v; debía seguir esperando", r)
	}
	c.wait(time.Second)
	r := c.run()

	if r.Removed != 3 {
		t.Fatalf("pasado el margen: %+v; se esperaban 3 borradas", r)
	}
	wantHolders(t, c, "viejo", nil)
}

func TestAnOrphanThatIsUsedAgainStartsItsGraceAgain(t *testing.T) {
	c := newCluster(t)
	o := order("viejo")
	c.place("viejo", o[:3]...)

	c.run() // empieza a contar
	c.wait(defaultOrphanGrace / 2)
	c.meta.use("viejo") // alguien sube esos bytes
	c.run()             // ya no es huérfano: se olvida
	c.meta.forget("viejo")
	c.wait(defaultOrphanGrace / 2)
	c.run() // vuelve a ser huérfano: empieza a contar otra vez
	c.wait(defaultOrphanGrace / 2)

	if r := c.run(); r.Removed != 0 {
		t.Fatalf("report = %+v; el margen debía empezar de nuevo", r)
	}
	c.wait(defaultOrphanGrace / 2)
	if r := c.run(); r.Removed != 3 {
		t.Fatalf("report = %+v; ya había cumplido el margen", r)
	}
}

func TestAnOrphanUsedAgainJustBeforeRemovingIsKept(t *testing.T) {
	c := newCluster(t)
	o := order("viejo")
	c.place("viejo", o[:3]...)
	c.run()
	c.wait(defaultOrphanGrace)
	c.askCount(func(n int) {
		if n == 2 { // entre la foto y el borrado, alguien sube esos bytes
			c.meta.use("viejo")
		}
	})

	r := c.run()

	wantHolders(t, c, "viejo", o[:3])
	if r.Removed != 0 || r.Kept != 3 {
		t.Fatalf("report = %+v; se esperaban 3 copias guardadas", r)
	}
}

// El hueco entre decidir y borrar: alguien sube un archivo con los mismos
// bytes mientras se borran. Los stores ya los tenían, así que su put no
// escribe nada; si la limpieza no los devolviera, el archivo se quedaría sin
// bytes.
func TestAContentUploadedWhileItIsBeingRemovedIsGivenBack(t *testing.T) {
	c := newCluster(t)
	o := order("viejo")
	c.place("viejo", o[0], o[2], o[4])
	c.run()
	c.wait(defaultOrphanGrace)
	first := true
	for _, s := range c.stores {
		s.onDelete = func(string) {
			if first { // al primer borrado empieza el put: deja su aviso
				first = false
				c.meta.addIntent("viejo")
			}
		}
	}

	r := c.run()

	if r.Restored != 3 {
		t.Fatalf("report = %+v; se esperaban 3 copias devueltas", r)
	}
	wantHolders(t, c, "viejo", o[:3]) // donde lo pondría un put
	for _, node := range o[:3] {
		got, err := c.stores[node].Get(context.Background(), "viejo")
		if err != nil || !bytes.Equal(got, content("viejo")) {
			t.Fatalf("%s devolvió %q, %v; se esperaban los bytes originales", node, got, err)
		}
	}
}

func TestIfTheMetaFailsAfterRemovingTheOrphanIsGivenBack(t *testing.T) {
	c := newCluster(t)
	o := order("viejo")
	c.place("viejo", o[:3]...)
	c.run()
	c.wait(defaultOrphanGrace)
	c.askCount(func(n int) {
		if n == 3 { // no se puede saber si alguien empezó a usarlo
			c.meta.err = errors.New("meta caído")
		}
	})

	r := c.run()

	if r.Restored != 3 {
		t.Fatalf("report = %+v; sin poder confirmarlo, debía devolverlo", r)
	}
	wantHolders(t, c, "viejo", o[:3])
}

func TestAnOrphanWithNoReadableCopyIsKept(t *testing.T) {
	c := newCluster(t)
	o := order("viejo")
	c.place("viejo", o[:2]...)
	c.stores[o[0]].damaged["viejo"] = true
	c.stores[o[1]].damaged["viejo"] = true
	c.run()
	c.wait(defaultOrphanGrace)

	r := c.run()

	if r.Removed != 0 || r.Kept != 2 {
		t.Fatalf("report = %+v; sin poder leerlo no se podría devolver", r)
	}
}

// Un meta que se reinicia vacío contesta sin error, pero dice que no se usa
// nada. Si se le creyera, se borraría todo.
func TestWhenTooManyContentsLookOrphanNoneIsRemoved(t *testing.T) {
	c := newCluster(t)
	var lost []string
	for i := range defaultMinOrphansToHold {
		h := fmt.Sprintf("archivo%02d", i)
		c.place(h, order(h)[:3]...)
		lost = append(lost, h)
	}
	c.place("e", order("e")[:4]...) // una copia de más
	c.meta.use("e")                 // el meta solo conoce uno: perdió los demás
	c.run()
	c.wait(defaultOrphanGrace)

	r := c.run()

	if !r.OrphansHeld || r.Removed != 0 {
		t.Fatalf("report = %+v; no debía borrar ningún huérfano", r)
	}
	wantHolders(t, c, "e", order("e")[:3]) // la copia de más sí se borró
	for _, h := range lost {
		wantHolders(t, c, h, order(h)[:3])
	}
}

// Con pocos contenidos, que la mitad sean huérfanos es normal: no se bloquea.
func TestDeletingTheOnlyFileRemovesItsContent(t *testing.T) {
	c := newCluster(t)
	o := order("unico")
	c.place("unico", o[:3]...)
	c.run()
	c.wait(defaultOrphanGrace)

	r := c.run()

	if r.OrphansHeld || r.Removed != 3 {
		t.Fatalf("report = %+v; se esperaba borrar sus 3 copias", r)
	}
}

func TestAFewOrphansAreRemovedNormally(t *testing.T) {
	c := newCluster(t)
	for _, h := range []string{"a", "b", "c", "d"} {
		c.place(h, order(h)[:3]...)
		c.meta.use(h)
	}
	c.meta.forget("d") // se borró un archivo de cuatro
	c.run()
	c.wait(defaultOrphanGrace)

	r := c.run()

	if r.OrphansHeld || r.Removed != 3 {
		t.Fatalf("report = %+v; se esperaba borrar las 3 copias de d", r)
	}
	wantHolders(t, c, "d", nil)
}

// --- Generales ---

func TestIfTheMetaDoesNotAnswerNothingIsRemoved(t *testing.T) {
	c := newCluster(t)
	c.place("viejo", order("viejo")[:3]...)
	c.place("foto", order("foto")[:4]...)
	c.meta.err = errors.New("meta caído")

	r := c.run()

	if r.Skipped == "" || r.Removed != 0 {
		t.Fatalf("report = %+v; sin el meta no debía hacer nada", r)
	}
}

func TestOnlyTheResponsibleRemoves(t *testing.T) {
	c := newCluster(t)
	o := order("viejo")
	c.place("viejo", o[:3]...)
	if err := c.cleaner.SetNode(o[1]); err != nil {
		t.Fatal(err)
	}
	c.run()
	c.wait(defaultOrphanGrace)

	if r := c.run(); r.Removed != 0 {
		t.Fatalf("%s no es el responsable y borró: %+v", o[1], r)
	}
	c.cleaner.SetNode(o[0])
	if r := c.run(); r.Removed != 3 {
		t.Fatalf("%s es el responsable y no borró: %+v", o[0], r)
	}
}

func TestAFailedDeleteIsRetriedInTheNextRound(t *testing.T) {
	c := newCluster(t)
	o := order("foto")
	c.place("foto", o[:4]...)
	c.meta.use("foto")
	c.stores[o[3]].failDelete = true

	if r := c.run(); len(r.Failures) != 1 || r.Removed != 0 {
		t.Fatalf("report = %+v; se esperaba 1 fallo", r)
	}
	c.stores[o[3]].failDelete = false
	c.run()

	wantHolders(t, c, "foto", o[:3])
}

func TestSetNodeRejectsAnUnknownNode(t *testing.T) {
	c := newCluster(t)
	if err := c.cleaner.SetNode("node9"); err == nil {
		t.Fatal("se esperaba un error con un nodo que no existe")
	}
}

func TestNewRejectsMoreCopiesThanNodes(t *testing.T) {
	stores := map[string]Store{"node1": newStore("node1", &events{})}
	if _, err := New(stores, newMeta(&events{}), 3); err == nil {
		t.Fatal("se esperaba un error: 3 copias con 1 nodo")
	}
}

// El store falso debe portarse como el de verdad, o las pruebas no valdrían.
func TestTheFakeStoreBehavesLikeTheRealOne(t *testing.T) {
	s := newStore("node1", &events{}, "a")
	if ok, _ := s.Has(context.Background(), "a"); !ok {
		t.Fatal("has de una copia sana debía ser true")
	}
	s.damaged["a"] = true
	if ok, _ := s.Has(context.Background(), "a"); ok {
		t.Fatal("has de una copia dañada debía ser false, como en el store de verdad")
	}
	if err := s.Put(context.Background(), "a", content("a")); err != nil {
		t.Fatal(err)
	}
	if ok, _ := s.Has(context.Background(), "a"); !ok {
		t.Fatal("put debía reparar la copia dañada, como en el store de verdad")
	}
}
