package cleanup

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"time"

	"tagfs/internal/repair"
	"tagfs/internal/ring"
)

const (
	// Lo que se espera a list, a has y al meta. Es corto: un nodo congelado
	// no debe dejar parada la limpieza.
	defaultTimeout = 5 * time.Second
	// Lo que se espera a leer o escribir los bytes de un contenido.
	defaultCopyTimeout = 30 * time.Second
	// Cuánto tiempo tiene que llevar un contenido sin usarse antes de borrarlo.
	defaultOrphanGrace = time.Minute
	// Si en una ronda parecen huérfanos más de esta parte de los contenidos,
	// no se borra ninguno: es más probable que el meta se equivoque (por
	// ejemplo, que se haya reiniciado vacío) que que se hayan borrado tantos
	// archivos a la vez.
	defaultMaxOrphanShare = 0.5
	// Pero solo si son al menos tantos: con pocos contenidos, que la mitad sean
	// huérfanos es normal (por ejemplo, borrar el único archivo que había).
	defaultMinOrphansToHold = 10
)

// Store es lo que la limpieza necesita de cada store. store.Client lo cumple.
type Store interface {
	repair.Lister
	Has(ctx context.Context, hash string) (bool, error)
	Get(ctx context.Context, hash string) ([]byte, error)
	Put(ctx context.Context, hash string, data []byte) error
	Delete(ctx context.Context, hash string) (bool, error)
}

// Cleaner borra lo que sobra en los stores, con varias protecciones para no
// borrar nunca algo que haga falta. Ante la duda, no borra: sobrar algo un
// rato no hace daño, y perder un archivo sí.
type Cleaner struct {
	ring           *ring.Ring
	stores         map[string]Store
	meta           Meta
	copies         int
	self           string
	timeout        time.Duration
	copyTimeout    time.Duration
	orphanGrace    time.Duration
	maxOrphanShare float64
	minOrphans     int // con menos huérfanos que esto, nunca se bloquean
	now            func() time.Time
	// orphanSince guarda desde cuándo parece huérfano cada contenido. Se
	// recuerda entre rondas; si un contenido vuelve a estar en uso, se olvida.
	orphanSince map[string]time.Time
}

// New prepara la limpieza para estos stores. Deben ser los mismos nombres que
// usa el gateway, porque el anillo reparte según el nombre de cada nodo.
func New(stores map[string]Store, meta Meta, copies int) (*Cleaner, error) {
	if copies < 1 || copies > len(stores) {
		return nil, fmt.Errorf("no se pueden mantener %d copias con %d nodos", copies, len(stores))
	}
	return &Cleaner{
		ring:           ring.New(slices.Collect(maps.Keys(stores))),
		stores:         stores,
		meta:           meta,
		copies:         copies,
		timeout:        defaultTimeout,
		copyTimeout:    defaultCopyTimeout,
		orphanGrace:    defaultOrphanGrace,
		maxOrphanShare: defaultMaxOrphanShare,
		minOrphans:     defaultMinOrphansToHold,
		now:            time.Now,
		orphanSince:    map[string]time.Time{},
	}, nil
}

// SetNode dice en qué nodo corre la limpieza. Desde entonces solo hace los
// borrados de los que ese nodo es responsable (ver Removal.Responsible).
func (c *Cleaner) SetNode(node string) error {
	if _, ok := c.stores[node]; !ok {
		return fmt.Errorf("el nodo %q no está entre los stores", node)
	}
	c.self = node
	return nil
}

// Loop hace una ronda cada every, hasta que se cancela ctx.
//
// La primera ronda no es al arrancar, sino pasado every, por lo mismo que la
// reparación: al encender el cluster, los demás nodos pueden estar arrancando
// todavía.
func (c *Cleaner) Loop(ctx context.Context, every time.Duration) {
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.Run(ctx)
		}
	}
}

// SetOrphanGrace cambia cuánto tiene que llevar un contenido sin usarse antes
// de borrarlo.
func (c *Cleaner) SetOrphanGrace(d time.Duration) { c.orphanGrace = d }

// Report cuenta lo que hizo una ronda de limpieza.
type Report struct {
	Alive []string // los nodos que contestaron a list, ordenados
	// Skipped dice por qué no se hizo nada, si no se hizo (por ejemplo, el
	// meta no contestó).
	Skipped string
	// OrphansHeld es true si parecían huérfanos demasiados contenidos y por eso
	// no se borró ninguno.
	OrphansHeld bool
	Waiting     int // huérfanos que todavía no han cumplido el margen
	Removed     int // copias borradas
	Kept        int // copias que se iban a borrar y una protección lo impidió
	Restored    int // copias devueltas porque alguien empezó a usar el contenido
	Failures    []Failure
}

// Failure es un borrado o una devolución que no se pudo hacer.
type Failure struct {
	Hash string
	Node string
	Err  error
}

// Run hace una ronda de limpieza. Las protecciones, en orden:
//
//  1. Si el meta no dice qué está en uso, no se borra nada (TakeSnapshot).
//  2. La foto se toma en el orden que impide borrar un put a medias
//     (TakeSnapshot), y el plan nunca deja menos de copies copias (Plan).
//  3. Si parecen huérfanos demasiados contenidos, no se borra ninguno.
//  4. Una copia de más solo se borra si las copias que se quedan están sanas.
//  5. Un huérfano solo se borra si lleva sin usarse al menos orphanGrace.
//  6. Justo antes de borrar un huérfano se vuelve a preguntar al meta.
//  7. Antes de borrar un huérfano se leen sus bytes, y después se vuelve a
//     preguntar al meta: si alguien empezó a usarlo mientras tanto (por
//     ejemplo, subiendo un archivo con los mismos bytes), se devuelve.
func (c *Cleaner) Run(ctx context.Context) Report {
	snap, err := TakeSnapshot(ctx, c.stores, c.meta, c.timeout)
	if err != nil {
		slog.Warn("limpieza: no se borra nada en esta ronda", "error", err)
		return Report{Skipped: err.Error()}
	}
	report := Report{Alive: slices.Sorted(maps.Keys(snap.Holdings))}

	plan := Plan(c.ring, c.copies, snap)
	c.trackOrphans(plan)
	if c.tooManyOrphans(snap, plan) {
		report.OrphansHeld = true
		plan = slices.DeleteFunc(plan, func(r Removal) bool { return r.Reason == Orphan })
	}
	if c.self != "" {
		plan = slices.DeleteFunc(plan, func(r Removal) bool { return r.Responsible != c.self })
	}

	orphans := map[string][]string{} // hash → nodos de los que borrarlo
	for _, r := range plan {
		switch r.Reason {
		case Extra:
			c.removeExtra(ctx, r, &report)
		case Orphan:
			orphans[r.Hash] = append(orphans[r.Hash], r.From)
		}
	}
	c.removeOrphans(ctx, orphans, snap, &report)

	if report.Removed+report.Kept+report.Restored+len(report.Failures) > 0 || report.OrphansHeld {
		slog.Info("limpieza terminada", "alive", report.Alive, "removed", report.Removed,
			"kept", report.Kept, "restored", report.Restored, "waiting", report.Waiting,
			"orphans_held", report.OrphansHeld, "failed", len(report.Failures))
	}
	return report
}

// trackOrphans apunta desde cuándo parece huérfano cada contenido del plan y
// olvida los que ya no lo parecen. Mira el plan entero, no solo lo que le toca
// a este nodo, porque el responsable puede cambiar de una ronda a otra.
func (c *Cleaner) trackOrphans(plan []Removal) {
	now := c.now()
	current := map[string]bool{}
	for _, r := range plan {
		if r.Reason == Orphan {
			current[r.Hash] = true
			if _, seen := c.orphanSince[r.Hash]; !seen {
				c.orphanSince[r.Hash] = now
			}
		}
	}
	maps.DeleteFunc(c.orphanSince, func(hash string, _ time.Time) bool { return !current[hash] })
}

// tooManyOrphans dice si parecen huérfanos más de maxOrphanShare de los
// contenidos que hay en los stores vivos, y al menos minOrphans.
//
// Protege de un meta que contesta sin error pero mal: por ejemplo, uno que se
// ha reiniciado y ha perdido sus fichas. Diría que no se usa nada, y todo
// parecería basura.
//
// Es una suposición, no una certeza: desde fuera, un meta vacío y un usuario
// que acaba de borrar casi todo se ven igual. Por eso solo frena las pérdidas
// grandes. Saber de verdad si el meta perdió su estado le toca al meta.
func (c *Cleaner) tooManyOrphans(snap Snapshot, plan []Removal) bool {
	all := map[string]bool{}
	for _, hashes := range snap.Holdings {
		for _, h := range hashes {
			all[h] = true
		}
	}
	orphans := map[string]bool{}
	for _, r := range plan {
		if r.Reason == Orphan {
			orphans[r.Hash] = true
		}
	}
	if len(orphans) < c.minOrphans || float64(len(orphans)) <= c.maxOrphanShare*float64(len(all)) {
		return false
	}
	slog.Warn("limpieza: parecen huérfanos demasiados contenidos; no se borra ninguno",
		"orphans", len(orphans), "contents", len(all),
		"hint", "¿se reinició el meta y perdió sus fichas?")
	return true
}

// removeExtra borra una copia de más, pero antes comprueba que cada nodo de
// Keep tiene una copia sana. list solo mira los nombres de los archivos, así
// que una copia que aparece en la lista puede estar dañada; si lo estuviera,
// la copia de más podría ser la única buena.
func (c *Cleaner) removeExtra(ctx context.Context, r Removal, report *Report) {
	for _, node := range r.Keep {
		healthy, err := c.has(ctx, node, r.Hash)
		if err != nil || !healthy {
			report.Kept++
			slog.Warn("limpieza: no se borra una copia de más porque una de las buenas no está sana",
				"hash", r.Hash, "node", r.From, "good_node", node, "error", err)
			return
		}
	}
	c.remove(ctx, r.Hash, r.From, report)
}

// removeOrphans borra los huérfanos que ya cumplieron el margen.
func (c *Cleaner) removeOrphans(ctx context.Context, orphans map[string][]string, snap Snapshot, report *Report) {
	var ready []string
	for _, hash := range slices.Sorted(maps.Keys(orphans)) {
		if c.now().Sub(c.orphanSince[hash]) < c.orphanGrace {
			report.Waiting++
			continue
		}
		ready = append(ready, hash)
	}
	if len(ready) == 0 {
		return
	}

	// Se vuelve a preguntar justo antes de borrar: la foto ya tiene un rato.
	inUse, err := c.inUse(ctx)
	if err != nil {
		for _, hash := range ready {
			report.Kept += len(orphans[hash])
		}
		slog.Warn("limpieza: el meta no contestó antes de borrar los huérfanos", "error", err)
		return
	}
	for _, hash := range ready {
		if inUse[hash] {
			report.Kept += len(orphans[hash])
			slog.Info("limpieza: un huérfano volvió a usarse; no se borra", "hash", hash)
			continue
		}
		c.removeOrphan(ctx, hash, orphans[hash], snap, report)
	}
}

// removeOrphan lee el contenido, lo borra de nodes y vuelve a preguntar al
// meta. Si mientras tanto alguien empezó a usarlo, lo devuelve.
//
// Hace falta porque dos archivos con los mismos bytes comparten el contenido.
// Si alguien sube esos bytes justo ahora, su put deja el aviso en el meta y
// pide a los stores que los guarden; un store que ya los tiene contesta que sí
// sin escribir nada. Si la limpieza los borra después, el archivo nuevo se
// queda sin bytes. Pero como el aviso va antes que los bytes, la pregunta del
// final lo ve, y la limpieza devuelve el contenido. Si el put deja su aviso
// después de esa pregunta, sus bytes llegan cuando el borrado ya terminó, y el
// store los escribe de verdad.
func (c *Cleaner) removeOrphan(ctx context.Context, hash string, nodes []string, snap Snapshot, report *Report) {
	data, err := c.read(ctx, hash, nodes)
	if err != nil {
		// Sin los bytes no se podría devolver; mejor dejarlo.
		report.Kept += len(nodes)
		slog.Warn("limpieza: no se pudo leer un huérfano; no se borra", "hash", hash, "error", err)
		return
	}

	removed := 0
	for _, node := range nodes {
		if c.remove(ctx, hash, node, report) {
			removed++
		}
	}
	if removed == 0 {
		return
	}

	inUse, err := c.inUse(ctx)
	if err == nil && !inUse[hash] {
		delete(c.orphanSince, hash)
		return
	}
	// Alguien lo usa ahora, o el meta no contestó y no se puede saber: se
	// devuelve a donde lo pondría un put.
	alive := liveOrder(c.ring, hash, snap)
	restored := 0
	for _, node := range alive[:min(c.copies, len(alive))] {
		if err := c.write(ctx, node, hash, data); err != nil {
			report.Failures = append(report.Failures, Failure{Hash: hash, Node: node, Err: err})
			slog.Error("limpieza: no se pudo devolver un contenido que volvió a usarse",
				"hash", hash, "node", node, "error", err)
			continue
		}
		restored++
	}
	report.Restored += restored
	slog.Warn("limpieza: un contenido empezó a usarse mientras se borraba; se devolvió",
		"hash", hash, "copies", restored, "meta_error", err)
}

// remove borra hash de node y dice si lo consiguió.
func (c *Cleaner) remove(ctx context.Context, hash, node string, report *Report) bool {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	if _, err := c.stores[node].Delete(ctx, hash); err != nil {
		report.Failures = append(report.Failures, Failure{Hash: hash, Node: node, Err: err})
		slog.Warn("limpieza: borrado fallido", "hash", hash, "node", node, "error", err)
		return false
	}
	report.Removed++
	slog.Info("copia sobrante borrada", "hash", hash, "node", node)
	return true
}

// read prueba los nodos en orden hasta que uno da una copia buena.
func (c *Cleaner) read(ctx context.Context, hash string, nodes []string) ([]byte, error) {
	var failures []error
	for _, node := range nodes {
		ctx, cancel := context.WithTimeout(ctx, c.copyTimeout)
		data, err := c.stores[node].Get(ctx, hash)
		cancel()
		if err == nil {
			return data, nil
		}
		failures = append(failures, fmt.Errorf("%s: %w", node, err))
	}
	if len(failures) == 0 {
		return nil, errors.New("ningún nodo tiene el contenido")
	}
	return nil, errors.Join(failures...)
}

func (c *Cleaner) has(ctx context.Context, node, hash string) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	return c.stores[node].Has(ctx, hash)
}

func (c *Cleaner) write(ctx context.Context, node, hash string, data []byte) error {
	ctx, cancel := context.WithTimeout(ctx, c.copyTimeout)
	defer cancel()
	return c.stores[node].Put(ctx, hash, data)
}

func (c *Cleaner) inUse(ctx context.Context) (map[string]bool, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	hashes, err := c.meta.ContentInUse(ctx)
	if err != nil {
		return nil, err
	}
	set := make(map[string]bool, len(hashes))
	for _, h := range hashes {
		set[h] = true
	}
	return set, nil
}
