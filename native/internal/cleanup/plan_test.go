package cleanup

import (
	"cmp"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"tagfs/internal/ring"
)

const copies = 3

var nodes = []string{"node1", "node2", "node3", "node4", "node5"}

func testRing() *ring.Ring { return ring.New(nodes) }

// order es el orden del anillo para hash: los 3 primeros son los que deben
// tenerlo y los otros 2 no.
func order(hash string) []string { return testRing().NodesFor(hash) }

// snapshot arma una foto. alive son los nodos que contestaron; held dice qué
// nodos tienen cada hash (solo cuentan los vivos); inUse son los hashes en uso.
func snapshot(alive []string, held map[string][]string, inUse ...string) Snapshot {
	snap := Snapshot{Holdings: map[string][]string{}, InUse: map[string]bool{}}
	for _, node := range alive {
		snap.Holdings[node] = []string{}
	}
	for hash, holders := range held {
		for _, node := range holders {
			if _, ok := snap.Holdings[node]; ok {
				snap.Holdings[node] = append(snap.Holdings[node], hash)
			}
		}
	}
	for _, h := range inUse {
		snap.InUse[h] = true
	}
	return snap
}

func without(list []string, drop ...string) []string {
	return slices.DeleteFunc(slices.Clone(list), func(n string) bool { return slices.Contains(drop, n) })
}

func wantNothing(t *testing.T, plan []Removal) {
	t.Helper()
	if len(plan) != 0 {
		t.Fatalf("plan = %+v; no debía borrar nada", plan)
	}
}

func TestNothingIsRemovedWhenEachContentIsOnItsThreeNodes(t *testing.T) {
	o := order("a")
	snap := snapshot(nodes, map[string][]string{"a": o[:3]}, "a")

	wantNothing(t, Plan(testRing(), copies, snap))
}

func TestAnOrphanIsRemovedFromEveryNodeThatHasIt(t *testing.T) {
	o := order("viejo")
	snap := snapshot(nodes, map[string][]string{"viejo": {o[0], o[2], o[4]}}) // nadie lo usa

	plan := Plan(testRing(), copies, snap)

	var from []string
	for _, r := range plan {
		if r.Hash != "viejo" || r.Reason != Orphan || r.Responsible != o[0] {
			t.Errorf("borrado inesperado: %+v", r)
		}
		from = append(from, r.From)
	}
	if want := slices.Sorted(slices.Values([]string{o[0], o[2], o[4]})); !slices.Equal(from, want) {
		t.Fatalf("se borra de %v; se esperaba de %v", from, want)
	}
}

func TestNothingIsPlannedOnADeadNode(t *testing.T) {
	o := order("viejo")
	alive := without(nodes, o[1])
	snap := snapshot(alive, map[string][]string{"viejo": {o[0], o[1]}})

	plan := Plan(testRing(), copies, snap)

	if len(plan) != 1 || plan[0].From != o[0] {
		t.Fatalf("plan = %+v; solo debía borrarse de %s, que está vivo", plan, o[0])
	}
}

func TestAnExtraCopyIsRemovedWhenTheThreeGoodOnesExist(t *testing.T) {
	o := order("foto")
	snap := snapshot(nodes, map[string][]string{"foto": {o[0], o[1], o[2], o[4]}}, "foto")

	plan := Plan(testRing(), copies, snap)

	want := Removal{Hash: "foto", From: o[4], Reason: Extra, Keep: o[:3], Responsible: o[0]}
	if len(plan) != 1 || plan[0].From != want.From || plan[0].Reason != Extra ||
		!slices.Equal(plan[0].Keep, want.Keep) || plan[0].Responsible != want.Responsible {
		t.Fatalf("plan = %+v; se esperaba %+v", plan, want)
	}
}

func TestAnExtraCopyIsKeptWhileAGoodNodeLacksIt(t *testing.T) {
	o := order("foto")
	// A o[1] le falta: la reparación todavía no lo ha copiado.
	snap := snapshot(nodes, map[string][]string{"foto": {o[0], o[2], o[3]}}, "foto")

	wantNothing(t, Plan(testRing(), copies, snap))
}

// Es lo que pasó en la demostración del A7: muere un nodo bueno, la reparación
// copia al siguiente, y el nodo vuelve.
func TestWhenADeadNodeComesBackTheRepairCopyIsTheExtraOne(t *testing.T) {
	o := order("foto")
	held := map[string][]string{"foto": {o[0], o[1], o[2], o[3]}} // o[3] es la copia de la reparación

	// Mientras o[1] está muerto, o[3] es uno de los tres buenos: no sobra.
	wantNothing(t, Plan(testRing(), copies, snapshot(without(nodes, o[1]), held, "foto")))

	// Cuando o[1] vuelve, sobra la de o[3].
	plan := Plan(testRing(), copies, snapshot(nodes, held, "foto"))
	if len(plan) != 1 || plan[0].From != o[3] || plan[0].Reason != Extra {
		t.Fatalf("plan = %+v; se esperaba borrar la copia de %s", plan, o[3])
	}
}

// Con un nodo muerto, los tres buenos son los tres primeros vivos: lo que esté
// más allá sigue sobrando.
func TestWithADeadNodeAnExtraCopyBeyondTheThreeLiveOnesIsRemoved(t *testing.T) {
	o := order("foto")
	alive := without(nodes, o[1])
	snap := snapshot(alive, map[string][]string{"foto": {o[0], o[2], o[3], o[4]}}, "foto")

	plan := Plan(testRing(), copies, snap)

	want := []string{o[0], o[2], o[3]}
	if len(plan) != 1 || plan[0].From != o[4] || !slices.Equal(plan[0].Keep, want) {
		t.Fatalf("plan = %+v; se esperaba borrar de %s y quedarse con %v", plan, o[4], want)
	}
}

func TestWithFewerLiveNodesThanCopiesNothingIsExtra(t *testing.T) {
	o := order("foto")
	alive := o[:2] // solo quedan dos nodos vivos
	snap := snapshot(alive, map[string][]string{"foto": o[:2]}, "foto")

	wantNothing(t, Plan(testRing(), copies, snap))
}

func TestAContentInUseThatNoStoreHasIsNotPlanned(t *testing.T) {
	snap := snapshot(nodes, nil, "a-medias")

	wantNothing(t, Plan(testRing(), copies, snap))
}

func TestTheResponsibleIsTheFirstLiveNodeOfTheRing(t *testing.T) {
	o := order("viejo")
	alive := without(nodes, o[0])
	snap := snapshot(alive, map[string][]string{"viejo": {o[1], o[2]}})

	for _, r := range Plan(testRing(), copies, snap) {
		if r.Responsible != o[1] {
			t.Fatalf("responsable = %s; con %s muerto debía ser %s", r.Responsible, o[0], o[1])
		}
	}
}

func TestThePlanIsSortedAndAlwaysTheSame(t *testing.T) {
	held := map[string][]string{}
	for i := range 20 {
		held[fmt.Sprintf("h%02d", i)] = nodes
	}
	snap := snapshot(nodes, held, "h03", "h07")

	first := Plan(testRing(), copies, snap)
	for range 5 {
		if again := Plan(testRing(), copies, snap); !slices.EqualFunc(first, again, sameRemoval) {
			t.Fatal("el plan cambió con los mismos datos")
		}
	}
	if !slices.IsSortedFunc(first, func(a, b Removal) int {
		if a.Hash != b.Hash {
			return cmp.Compare(a.Hash, b.Hash)
		}
		return cmp.Compare(a.From, b.From)
	}) {
		t.Fatalf("el plan no está ordenado: %+v", first)
	}
}

// Las dos promesas de Plan, comprobadas con muchas situaciones al azar: nunca
// borra de un nodo que debe tener el contenido, y nunca deja un contenido en
// uso con menos copias de las debidas.
func TestThePlanNeverLeavesAContentInUseWithTooFewCopies(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	for round := range 2000 {
		alive := randomSubset(rng, nodes)
		held := map[string][]string{}
		var inUse []string
		for i := range 5 {
			hash := fmt.Sprintf("r%d-h%d", round, i)
			held[hash] = randomSubset(rng, nodes)
			if rng.IntN(2) == 0 {
				inUse = append(inUse, hash)
			}
		}
		snap := snapshot(alive, held, inUse...)

		plan := Plan(testRing(), copies, snap)

		checkPromises(t, snap, plan)
	}
}

// Durante una partición, dos gateways pueden ver vivos a nodos distintos y
// cada uno borra según lo que ve. Aun así, juntos no deben dejar un contenido
// en uso con menos copias de las debidas.
func TestTwoGatewaysThatSeeDifferentNodesNeverRemoveTooMuchTogether(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	for round := range 2000 {
		hash := fmt.Sprintf("p%d", round)
		holders := randomSubset(rng, nodes)
		held := map[string][]string{hash: holders}
		seenByA := randomSubset(rng, nodes)
		seenByB := randomSubset(rng, nodes)

		removed := map[string]bool{}
		for _, seen := range [][]string{seenByA, seenByB} {
			for _, r := range Plan(testRing(), copies, snapshot(seen, held, hash)) {
				removed[r.From] = true
			}
		}

		left := without(holders, mapKeys(removed)...)
		if len(removed) > 0 && len(left) < copies {
			t.Fatalf("tenían %v, A veía %v, B veía %v: quedan %v; debían quedar al menos %d",
				holders, seenByA, seenByB, left, copies)
		}
	}
}

func checkPromises(t *testing.T, snap Snapshot, plan []Removal) {
	t.Helper()
	removed := map[string][]string{} // hash → nodos de los que se borra
	for _, r := range plan {
		removed[r.Hash] = append(removed[r.Hash], r.From)
		if _, alive := snap.Holdings[r.From]; !alive {
			t.Fatalf("%+v: se borra de un nodo que no contestó", r)
		}
		if !slices.Contains(snap.Holdings[r.From], r.Hash) {
			t.Fatalf("%+v: se borra de un nodo que no lo tiene", r)
		}
		if snap.InUse[r.Hash] != (r.Reason == Extra) {
			t.Fatalf("%+v: el motivo no coincide con si está en uso (%v)", r, snap.InUse[r.Hash])
		}
		if r.Reason == Extra && slices.Contains(r.Keep, r.From) {
			t.Fatalf("%+v: se borra de un nodo que debe quedárselo", r)
		}
	}
	for hash, from := range removed {
		if !snap.InUse[hash] {
			continue
		}
		var left int
		for node, hashes := range snap.Holdings {
			if slices.Contains(hashes, hash) && !slices.Contains(from, node) {
				left++
			}
		}
		if left < copies {
			t.Fatalf("a %s, que está en uso, le quedarían %d copias", hash, left)
		}
	}
}

func randomSubset(rng *rand.Rand, list []string) []string {
	var out []string
	for _, item := range list {
		if rng.IntN(2) == 0 {
			out = append(out, item)
		}
	}
	return out
}

func mapKeys(m map[string]bool) []string {
	var keys []string
	for k := range m {
		keys = append(keys, k)
	}
	return keys
}

func sameRemoval(a, b Removal) bool {
	return a.Hash == b.Hash && a.From == b.From && a.Reason == b.Reason &&
		a.Responsible == b.Responsible && slices.Equal(a.Keep, b.Keep)
}
