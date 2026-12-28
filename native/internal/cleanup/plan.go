package cleanup

import (
	"cmp"
	"slices"

	"tagfs/internal/ring"
)

// Reason dice por qué sobra una copia.
type Reason string

const (
	// Orphan es un contenido que no usa nadie: ni un archivo vivo ni un put a
	// medias. Se borra de todos los nodos.
	Orphan Reason = "orphan"
	// Extra es una copia de un contenido en uso que está en un nodo que no le
	// toca, cuando los nodos que sí le tocan ya lo tienen.
	Extra Reason = "extra"
)

// Removal es una copia que sobra: hay que borrar Hash del nodo From.
type Removal struct {
	Hash   string
	From   string
	Reason Reason
	// Keep son los nodos que deben quedarse con el contenido (solo para Extra).
	// Antes de borrar hay que comprobar que de verdad tienen una copia sana.
	Keep []string
	// Responsible es el nodo que debe hacer este borrado: el primer nodo vivo
	// del anillo para este hash, como en la reparación. Así lo hace uno solo.
	Responsible string
}

// Plan dice qué copias sobran según la foto snap.
//
// Solo mira los nodos que contestaron: un nodo muerto no aparece, así que no
// se planea nada en él, y sus copias no cuentan como buenas. Cuando vuelva, la
// siguiente ronda decidirá qué hacer con lo que tenga.
//
// Un contenido en uso debe estar en los primeros copies nodos vivos del anillo
// (los mismos que elige el gateway al guardar y la reparación al copiar). Una
// copia en cualquier otro nodo sobra, pero solo se borra si esos copies nodos
// ya lo tienen todos: si a alguno le falta, primero tiene que copiarlo la
// reparación, y la copia de más podría ser la que se use para ello.
//
// Plan nunca borra una copia de un nodo que debe tenerla, y nunca deja un
// contenido en uso con menos de copies copias en los nodos vivos.
//
// El resultado sale ordenado por hash y por nodo.
func Plan(r *ring.Ring, copies int, snap Snapshot) []Removal {
	holders := map[string]map[string]bool{} // hash → nodos vivos que lo tienen
	for node, hashes := range snap.Holdings {
		for _, hash := range hashes {
			if holders[hash] == nil {
				holders[hash] = map[string]bool{}
			}
			holders[hash][node] = true
		}
	}

	var plan []Removal
	for hash, has := range holders {
		alive := liveOrder(r, hash, snap)
		responsible := alive[0]

		if !snap.InUse[hash] {
			for _, node := range alive {
				if has[node] {
					plan = append(plan, Removal{Hash: hash, From: node, Reason: Orphan, Responsible: responsible})
				}
			}
			continue
		}

		keep := alive[:min(copies, len(alive))]
		if len(keep) < copies || slices.ContainsFunc(keep, func(n string) bool { return !has[n] }) {
			continue // faltan copias buenas: no se toca nada
		}
		for _, node := range alive[len(keep):] {
			if has[node] {
				plan = append(plan, Removal{
					Hash: hash, From: node, Reason: Extra,
					Keep: slices.Clone(keep), Responsible: responsible,
				})
			}
		}
	}

	slices.SortFunc(plan, func(a, b Removal) int {
		return cmp.Or(cmp.Compare(a.Hash, b.Hash), cmp.Compare(a.From, b.From))
	})
	return plan
}

// liveOrder da los nodos que contestaron, en el orden del anillo para hash.
func liveOrder(r *ring.Ring, hash string, snap Snapshot) []string {
	var alive []string
	for _, node := range r.NodesFor(hash) {
		if _, answered := snap.Holdings[node]; answered {
			alive = append(alive, node)
		}
	}
	return alive
}
