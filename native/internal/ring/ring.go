package ring

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"slices"
	"strings"
)

// Puntos de cada nodo en el anillo. Con muchos, el reparto sale más igualado.
const pointsPerNode = 100

type position [sha256.Size]byte

type point struct {
	pos  position
	node string
}

// Ring reparte contenidos entre nodos. No cambia después de crearse, así que se
// puede usar desde muchas peticiones a la vez.
type Ring struct {
	nodes  int
	points []point // ordenados por posición
}

// New crea el anillo. El orden de nodes no importa: todos los gateways con los
// mismos nombres calculan el mismo reparto, sin hablar entre ellos.
func New(nodes []string) *Ring {
	unique := slices.Clone(nodes)
	slices.Sort(unique)
	unique = slices.Compact(unique)

	r := &Ring{nodes: len(unique)}
	for _, node := range unique {
		for i := range pointsPerNode {
			r.points = append(r.points, point{positionOf(fmt.Sprintf("%s#%d", node, i)), node})
		}
	}
	slices.SortFunc(r.points, func(a, b point) int {
		if order := bytes.Compare(a.pos[:], b.pos[:]); order != 0 {
			return order
		}
		return strings.Compare(a.node, b.node)
	})
	return r
}

// NodesFor devuelve todos los nodos, distintos y por orden de preferencia para
// key. Los primeros guardan las copias y los demás son sus sustitutos.
func (r *Ring) NodesFor(key string) []string {
	pos := positionOf(key)
	start, _ := slices.BinarySearchFunc(r.points, pos, func(p point, pos position) int {
		return bytes.Compare(p.pos[:], pos[:])
	})
	found := make([]string, 0, r.nodes)
	for i := 0; len(found) < r.nodes; i++ {
		node := r.points[(start+i)%len(r.points)].node
		if !slices.Contains(found, node) {
			found = append(found, node)
		}
	}
	return found
}

func positionOf(text string) position {
	return sha256.Sum256([]byte(text))
}
