package repair

import (
	"context"
	"fmt"
	"testing"
	"time"

	"tagfs/internal/ring"
)

func TestTheResponsibleIsTheFirstLiveNodeOfTheRing(t *testing.T) {
	r := ring.New(nodes)
	h := hashOf("foto")
	o := order(r, h)
	c := newCluster()
	c.store(h, o[:3]...)

	c.kill(o[0]) // el responsable pasa a ser o[1], el primero vivo

	plan := Plan(r, copies, c)
	if len(plan) != 1 || plan[0].Responsible != o[1] {
		t.Fatalf("plan %+v; el responsable debía ser %s", plan, o[1])
	}
}

func TestANodeThatCameBackEmptyCanBeResponsibleForItsOwnCopy(t *testing.T) {
	r := ring.New(nodes)
	h := hashOf("foto")
	o := order(r, h)
	c := newCluster()
	c.store(h, o[1], o[2]) // o[0] está vivo pero vacío: es el primero vivo y el destino

	plan := Plan(r, copies, c)
	if len(plan) != 1 || plan[0].To != o[0] || plan[0].Responsible != o[0] {
		t.Fatalf("plan %+v; o[0] debía copiarse a sí mismo desde %v", plan, o[1:3])
	}
}

// fiveRepairers son las reparaciones de los 5 nodos, sobre los mismos stores.
func fiveRepairers(t *testing.T, c *fakeCluster) []*Repairer {
	t.Helper()
	stores := map[string]Store{}
	for node, s := range c.stores {
		stores[node] = s
	}
	var repairers []*Repairer
	for _, node := range nodes {
		r, err := New(stores, copies)
		if err != nil {
			t.Fatal(err)
		}
		r.listTimeout = 200 * time.Millisecond
		if err := r.SetNode(node); err != nil {
			t.Fatal(err)
		}
		repairers = append(repairers, r)
	}
	return repairers
}

func TestFiveNodesRepairingAtOnceMakeEachCopyOnce(t *testing.T) {
	c := newFakeCluster(t)
	var hashes []string
	for i := range 40 {
		h, _ := c.put([]byte(fmt.Sprint("archivo ", i)))
		hashes = append(hashes, h)
	}
	c.stores["node3"].dead = true

	// Las 5 rondas a la vez, como en el cluster.
	reports := make(chan Report, len(nodes))
	for _, r := range fiveRepairers(t, c) {
		go func() { reports <- r.Run(context.Background()) }()
	}
	copied := 0
	for range nodes {
		copied += (<-reports).Copied
	}

	puts := 0
	for _, node := range nodes {
		puts += c.stores[node].puts
	}
	if copied != puts {
		t.Fatalf("los informes suman %d copias y los stores recibieron %d", copied, puts)
	}
	planned := len(Plan(c.repairer.ring, copies, listAllOf(c)))
	if planned != 0 {
		t.Fatalf("después de la ronda siguen faltando %d copias", planned)
	}
	wantMissing := 0
	for _, h := range hashes {
		if len(c.liveHolders(h)) != copies {
			wantMissing++
		}
	}
	if wantMissing != 0 {
		t.Fatalf("%d contenidos siguen sin sus 3 copias", wantMissing)
	}
	// Cada copia la hizo un solo nodo: tantas escrituras como copias faltaban.
	missingBefore := 0
	for _, h := range hashes {
		if contains(c.repairer.ring.NodesFor(h)[:copies], "node3") {
			missingBefore++
		}
	}
	if puts != missingBefore {
		t.Fatalf("se guardaron %d copias; faltaban %d: alguna se hizo dos veces o ninguna", puts, missingBefore)
	}
}

func TestARepairerOnlyDoesTheCopiesItIsResponsibleFor(t *testing.T) {
	c := newFakeCluster(t)
	hash, order := c.put([]byte("foto"))
	c.stores[order[0]].dead = true
	responsible := order[1]
	var other string
	for _, node := range nodes {
		if node != responsible && node != order[0] {
			other = node
			break
		}
	}

	if err := c.repairer.SetNode(other); err != nil {
		t.Fatal(err)
	}
	if report := c.repairer.Run(context.Background()); report.Planned != 0 {
		t.Fatalf("%s hizo %d copias que le tocaban a %s", other, report.Planned, responsible)
	}

	c.repairer.SetNode(responsible)
	if report := c.repairer.Run(context.Background()); report.Copied != 1 || !c.stores[order[3]].has(hash) {
		t.Fatalf("informe %+v; %s debía copiar a %s", report, responsible, order[3])
	}
}

func TestSetNodeRejectsAnUnknownNode(t *testing.T) {
	c := newFakeCluster(t)

	if err := c.repairer.SetNode("node9"); err == nil {
		t.Fatal("SetNode(node9) debía fallar: no está entre los stores")
	}
}

func TestLoopRepairsAgainAndAgainUntilItIsStopped(t *testing.T) {
	c := newFakeCluster(t)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		c.repairer.Loop(ctx, 20*time.Millisecond)
		close(done)
	}()

	// Mientras el bucle corre, se cae un nodo: la siguiente ronda lo arregla.
	hash, order := c.put([]byte("foto"))
	c.stores[order[0]].mu.Lock()
	c.stores[order[0]].dead = true
	c.stores[order[0]].mu.Unlock()

	deadline := time.Now().Add(2 * time.Second)
	for !c.stores[order[3]].has(hash) {
		if time.Now().After(deadline) {
			t.Fatal("el bucle no repuso la copia")
		}
		time.Sleep(5 * time.Millisecond)
	}

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("el bucle no se detuvo al cancelarlo")
	}
}

func TestLoopDoesNotRepairRightAtTheStart(t *testing.T) {
	c := newFakeCluster(t)
	_, order := c.put([]byte("foto"))
	c.stores[order[0]].dead = true // parece muerto, pero quizá está arrancando
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go c.repairer.Loop(ctx, time.Hour)
	time.Sleep(100 * time.Millisecond)

	if puts := c.stores[order[3]].puts; puts != 0 {
		t.Fatal("el bucle reparó nada más arrancar; debía esperar una vuelta")
	}
}

// listAllOf es lo que contestarían ahora los stores vivos a list.
func listAllOf(c *fakeCluster) map[string][]string {
	holdings := map[string][]string{}
	for node, s := range c.stores {
		if hashes, err := s.List(context.Background()); err == nil {
			holdings[node] = hashes
		}
	}
	return holdings
}

func contains(list []string, item string) bool {
	for _, x := range list {
		if x == item {
			return true
		}
	}
	return false
}
