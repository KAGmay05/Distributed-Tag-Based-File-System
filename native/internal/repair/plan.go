package repair

import (
	"cmp"
	"slices"

	"tagfs/internal/ring"
)

// Copy es una copia que falta: hay que leer Hash de uno de los nodos de From
// y guardarlo en To.
type Copy struct {
	Hash string
	To   string
	// From son los nodos vivos que tienen el contenido, en el orden del anillo:
	// se prueba el primero y, si su copia está dañada o no contesta, el siguiente.
	From []string
	// Responsible es el nodo que debe hacer esta copia: el primer nodo vivo
	// del anillo para este hash. Así, aunque los 5 nodos reparen a la vez,
	// cada copia la hace uno solo.
	Responsible string
}

// Plan dice qué copias faltan.
//
// holdings tiene, por cada nodo que contestó, los hashes que guarda. Un nodo
// que no contestó no aparece: está muerto, congelado o aislado, y sus copias
// no cuentan, porque nadie puede leerlas ahora.
//
// Cada contenido debe estar en los primeros copies nodos vivos, siguiendo el
// orden del anillo para su hash. Es el mismo orden que usa el gateway al
// guardar: si un nodo no contesta, la copia va al siguiente. Así, lo que copia
// la reparación coincide con lo que habría hecho un put.
//
// Si hay menos nodos vivos que copies, el contenido debe estar en todos ellos.
// Las copias de más (en otros nodos) se dejan: no es trabajo de Plan borrar.
//
// El resultado sale ordenado por hash y por destino, así que es siempre el
// mismo para los mismos datos.
func Plan(r *ring.Ring, copies int, holdings map[string][]string) []Copy {
	holders := map[string]map[string]bool{} // hash → nodos vivos que lo tienen
	for node, hashes := range holdings {
		for _, hash := range hashes {
			if holders[hash] == nil {
				holders[hash] = map[string]bool{}
			}
			holders[hash][node] = true
		}
	}

	var plan []Copy
	for hash, has := range holders {
		var alive []string // los nodos vivos, en el orden del anillo para este hash
		for _, node := range r.NodesFor(hash) {
			if _, answered := holdings[node]; answered {
				alive = append(alive, node)
			}
		}
		targets := alive[:min(copies, len(alive))]

		var from []string
		for _, node := range alive {
			if has[node] {
				from = append(from, node)
			}
		}
		for _, target := range targets {
			if !has[target] {
				plan = append(plan, Copy{Hash: hash, To: target, From: from, Responsible: alive[0]})
			}
		}
	}

	slices.SortFunc(plan, func(a, b Copy) int {
		return cmp.Or(cmp.Compare(a.Hash, b.Hash), cmp.Compare(a.To, b.To))
	})
	return plan
}
