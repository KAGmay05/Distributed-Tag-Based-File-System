package repair

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"testing"

	"tagfs/internal/ring"
)

var nodes = []string{"node1", "node2", "node3", "node4", "node5"}

const copies = 3

// hashOf da el hash de un texto, como lo calcula el store.
func hashOf(text string) string {
	sum := sha256.Sum256([]byte(text))
	return hex.EncodeToString(sum[:])
}

// cluster es lo que cada nodo vivo dice que guarda. Se empieza con los 5 nodos
// vivos y vacíos, y cada prueba lo cambia.
type cluster map[string][]string

func newCluster() cluster {
	c := cluster{}
	for _, node := range nodes {
		c[node] = []string{}
	}
	return c
}

func (c cluster) store(hash string, on ...string) {
	for _, node := range on {
		c[node] = append(c[node], hash)
	}
}

func (c cluster) kill(node string) { delete(c, node) }

// order es el orden del anillo para hash: los primeros 3 deben tener la copia.
func order(r *ring.Ring, hash string) []string { return r.NodesFor(hash) }

func wantPlan(t *testing.T, got, want []Copy) {
	t.Helper()
	if !slices.EqualFunc(got, want, func(a, b Copy) bool {
		return a.Hash == b.Hash && a.To == b.To && slices.Equal(a.From, b.From)
	}) {
		t.Fatalf("plan:\n  %v\nse esperaba:\n  %v", got, want)
	}
}

func TestNothingToDoWhenEveryContentHasItsThreeCopies(t *testing.T) {
	r := ring.New(nodes)
	c := newCluster()
	for i := range 20 {
		h := hashOf(fmt.Sprint("archivo ", i))
		c.store(h, order(r, h)[:copies]...)
	}

	wantPlan(t, Plan(r, copies, c), nil)
}

func TestADeadNodeCopyGoesToTheNextLiveNodeOfTheRing(t *testing.T) {
	r := ring.New(nodes)
	h := hashOf("foto")
	o := order(r, h) // o[0], o[1], o[2] tienen la copia; o[3] es el primer suplente
	c := newCluster()
	c.store(h, o[:3]...)

	c.kill(o[0]) // muere uno de los que la tenían

	wantPlan(t, Plan(r, copies, c), []Copy{{Hash: h, To: o[3], From: []string{o[1], o[2]}}})
}

func TestANodeThatCameBackEmptyGetsItsCopiesAgain(t *testing.T) {
	r := ring.New(nodes)
	h := hashOf("foto")
	o := order(r, h)
	c := newCluster()
	c.store(h, o[0], o[2]) // o[1] volvió con el disco vacío: está vivo, pero no la tiene

	wantPlan(t, Plan(r, copies, c), []Copy{{Hash: h, To: o[1], From: []string{o[0], o[2]}}})
}

func TestACopyKeptByASubstituteIsUsedAsTheSource(t *testing.T) {
	r := ring.New(nodes)
	h := hashOf("foto")
	o := order(r, h)
	c := newCluster()
	// Mientras o[0] estaba muerto, el put guardó la copia en el suplente o[3].
	// Ahora o[0] volvió y no la tiene.
	c.store(h, o[1], o[2], o[3])

	wantPlan(t, Plan(r, copies, c), []Copy{{Hash: h, To: o[0], From: []string{o[1], o[2], o[3]}}})
}

func TestAContentWithOneCopyLeftGetsTwoNewOnes(t *testing.T) {
	r := ring.New(nodes)
	h := hashOf("foto")
	o := order(r, h)
	c := newCluster()
	c.store(h, o[:3]...)

	c.kill(o[0])
	c.kill(o[1])

	want := []Copy{
		{Hash: h, To: o[3], From: []string{o[2]}},
		{Hash: h, To: o[4], From: []string{o[2]}},
	}
	// El plan va ordenado por destino, y o[3] puede ir antes o después de o[4].
	slices.SortFunc(want, func(a, b Copy) int { return strings.Compare(a.To, b.To) })
	wantPlan(t, Plan(r, copies, c), want)
}

func TestAnExtraCopyIsLeftAlone(t *testing.T) {
	r := ring.New(nodes)
	h := hashOf("foto")
	o := order(r, h)
	c := newCluster()
	c.store(h, o[0], o[1], o[2], o[4]) // 4 copias: una de más

	wantPlan(t, Plan(r, copies, c), nil)
}

func TestWithFewerLiveNodesThanCopiesEveryLiveNodeGetsOne(t *testing.T) {
	r := ring.New(nodes)
	h := hashOf("foto")
	o := order(r, h)
	c := newCluster()
	c.store(h, o[0])
	c.kill(o[2])
	c.kill(o[3])
	c.kill(o[4]) // solo quedan vivos o[0] y o[1]

	wantPlan(t, Plan(r, copies, c), []Copy{{Hash: h, To: o[1], From: []string{o[0]}}})
}

func TestAContentNobodyLiveHasIsNotInThePlan(t *testing.T) {
	r := ring.New(nodes)
	h := hashOf("foto")
	o := order(r, h)
	c := newCluster()
	c.store(h, o[0])
	c.kill(o[0]) // el único que la tenía no contesta: no hay de dónde copiarla

	wantPlan(t, Plan(r, copies, c), nil)
}

func TestThePlanIsSortedAndTheSameEveryTime(t *testing.T) {
	r := ring.New(nodes)
	c := newCluster()
	var hashes []string
	for i := range 30 {
		h := hashOf(fmt.Sprint("archivo ", i))
		hashes = append(hashes, h)
		c.store(h, order(r, h)[1]) // cada uno, con una sola copia: le faltan 2
	}

	first := Plan(r, copies, c)

	if len(first) != 2*len(hashes) {
		t.Fatalf("el plan tiene %d copias; se esperaban %d", len(first), 2*len(hashes))
	}
	if !slices.IsSortedFunc(first, func(a, b Copy) int {
		return cmp.Or(strings.Compare(a.Hash, b.Hash), strings.Compare(a.To, b.To))
	}) {
		t.Fatal("el plan no está ordenado por hash y destino")
	}
	for range 5 {
		wantPlan(t, Plan(r, copies, c), first)
	}
}
