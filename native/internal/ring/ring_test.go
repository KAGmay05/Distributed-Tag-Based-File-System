package ring

import (
	"fmt"
	"slices"
	"testing"
)

var fiveNodes = []string{"nodo1", "nodo2", "nodo3", "nodo4", "nodo5"}

func keys() []string {
	result := make([]string, 3000)
	for i := range result {
		result[i] = fmt.Sprintf("key-%d", i)
	}
	return result
}

func TestItGivesTheSameOrderAsThePhase1Ring(t *testing.T) {
	// Calculado con src/tagfs/ring.py.
	want := map[string][]string{
		"key-0": {"nodo5", "nodo4", "nodo2", "nodo1", "nodo3"},
		"key-1": {"nodo4", "nodo3", "nodo2", "nodo5", "nodo1"},
		"key-2": {"nodo2", "nodo5", "nodo1", "nodo4", "nodo3"},
		"key-3": {"nodo5", "nodo3", "nodo2", "nodo4", "nodo1"},
		"key-4": {"nodo5", "nodo3", "nodo2", "nodo1", "nodo4"},
		"key-5": {"nodo4", "nodo1", "nodo2", "nodo5", "nodo3"},
	}
	r := New(fiveNodes)
	for key, nodes := range want {
		if got := r.NodesFor(key); !slices.Equal(got, nodes) {
			t.Errorf("NodesFor(%s) = %v, quería %v", key, got, nodes)
		}
	}
}

func TestTheOrderOfTheNodesDoesNotMatter(t *testing.T) {
	a := New(fiveNodes)
	b := New([]string{"nodo3", "nodo5", "nodo1", "nodo4", "nodo2", "nodo1"})
	for _, key := range keys() {
		if !slices.Equal(a.NodesFor(key), b.NodesFor(key)) {
			t.Fatalf("%s: %v y %v", key, a.NodesFor(key), b.NodesFor(key))
		}
	}
}

func TestEveryNodeAppearsOnce(t *testing.T) {
	r := New(fiveNodes)
	for _, key := range keys() {
		got := r.NodesFor(key)
		slices.Sort(got)
		if !slices.Equal(got, fiveNodes) {
			t.Fatalf("NodesFor(%s) = %v", key, got)
		}
	}
}

func TestAnEmptyRingHasNoNodes(t *testing.T) {
	if got := New(nil).NodesFor("key-0"); len(got) != 0 {
		t.Fatalf("NodesFor = %v, quería una lista vacía", got)
	}
}

func TestTheCopiesSpreadEvenly(t *testing.T) {
	r := New(fiveNodes)
	copies := map[string]int{}
	for _, key := range keys() {
		for _, node := range r.NodesFor(key)[:3] {
			copies[node]++
		}
	}
	// 3000 contenidos x 3 copias / 5 nodos = 1800 por nodo.
	for _, node := range fiveNodes {
		if copies[node] < 1350 || copies[node] > 2250 {
			t.Errorf("%s tiene %d copias, lejos de 1800: %v", node, copies[node], copies)
		}
	}
	t.Logf("copias por nodo: %v", copies)
}

func TestWithoutANodeTheOthersKeepTheirOrder(t *testing.T) {
	all, without := New(fiveNodes), New([]string{"nodo1", "nodo2", "nodo4", "nodo5"})
	for _, key := range keys() {
		want := slices.DeleteFunc(all.NodesFor(key), func(node string) bool { return node == "nodo3" })
		if got := without.NodesFor(key); !slices.Equal(got, want) {
			t.Fatalf("%s: %v, quería %v", key, got, want)
		}
	}
}
