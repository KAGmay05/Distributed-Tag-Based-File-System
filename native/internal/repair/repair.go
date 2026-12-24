package repair

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"time"

	"tagfs/internal/ring"
)

// Lo que se espera a cada store al pedirle su lista. Es corto a propósito: un
// nodo congelado no contesta nunca, y la reparación no debe quedarse parada.
const defaultListTimeout = 5 * time.Second

// Lo que se espera a cada lectura o escritura de una copia. Es más largo porque
// viajan los bytes del contenido.
const defaultCopyTimeout = 30 * time.Second

// Store es lo que la reparación necesita de cada store. store.Client lo cumple.
type Store interface {
	List(ctx context.Context) ([]string, error)
	Get(ctx context.Context, hash string) ([]byte, error)
	Put(ctx context.Context, hash string, data []byte) error
}

// Repairer vuelve a copiar los contenidos a los que les faltan copias.
type Repairer struct {
	ring        *ring.Ring
	stores      map[string]Store // el store de cada nodo, por su nombre
	copies      int
	listTimeout time.Duration
	copyTimeout time.Duration
	// self es el nodo donde corre esta reparación. Si está puesto, solo hace
	// las copias de las que ese nodo es responsable (ver Copy.Responsible).
	self string
}

// SetNode dice en qué nodo corre la reparación. Desde entonces solo hace las
// copias que le tocan a ese nodo, y deja las demás a la reparación de los otros.
//
// Si los nodos no se ponen de acuerdo en quién está vivo (por ejemplo, durante
// una partición), dos pueden hacer la misma copia. No pasa nada: guardar un
// contenido que ya está no cambia nada.
func (r *Repairer) SetNode(node string) error {
	if _, ok := r.stores[node]; !ok {
		return fmt.Errorf("el nodo %q no está entre los stores", node)
	}
	r.self = node
	return nil
}

// Loop hace una ronda cada every, hasta que se cancela ctx.
//
// La primera ronda no es al arrancar, sino pasado every: al encender el
// cluster, los demás nodos pueden estar arrancando todavía, y parecerían
// muertos. Copiar sus contenidos a otro sitio sería trabajo inútil.
func (r *Repairer) Loop(ctx context.Context, every time.Duration) {
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.Run(ctx)
		}
	}
}

// New prepara la reparación para estos stores. Deben ser los mismos nombres
// que usa el gateway, porque el anillo reparte según el nombre de cada nodo.
func New(stores map[string]Store, copies int) (*Repairer, error) {
	if copies < 1 || copies > len(stores) {
		return nil, fmt.Errorf("no se pueden mantener %d copias con %d nodos", copies, len(stores))
	}
	return &Repairer{
		ring:        ring.New(slices.Collect(maps.Keys(stores))),
		stores:      stores,
		copies:      copies,
		listTimeout: defaultListTimeout,
		copyTimeout: defaultCopyTimeout,
	}, nil
}

// Report cuenta lo que hizo una ronda de reparación.
type Report struct {
	Alive    []string  // los nodos que contestaron a list, ordenados
	Planned  int       // las copias que faltaban y le tocaban a este nodo
	Copied   int       // las que se hicieron
	Failures []Failure // las que no se pudieron hacer
}

// Failure es una copia que no se pudo hacer en esta ronda. La siguiente ronda
// la volverá a intentar.
type Failure struct {
	Hash string
	To   string
	Err  error
}

// Run hace una ronda: pregunta a cada store qué guarda, decide qué copias
// faltan y las hace. Nunca borra nada.
//
// Lo que falle se queda en el Report y se reintenta en la próxima ronda: la
// reparación no necesita acertar a la primera, solo ir acercándose.
func (r *Repairer) Run(ctx context.Context) Report {
	holdings := r.listAll(ctx)
	plan := Plan(r.ring, r.copies, holdings)
	if r.self != "" {
		plan = slices.DeleteFunc(plan, func(c Copy) bool { return c.Responsible != r.self })
	}

	report := Report{Alive: slices.Sorted(maps.Keys(holdings)), Planned: len(plan)}
	// El plan va ordenado por hash: las copias de un mismo contenido van
	// juntas, así se lee una sola vez aunque haya que guardarlo en dos nodos.
	for start := 0; start < len(plan); {
		end := start + 1
		for end < len(plan) && plan[end].Hash == plan[start].Hash {
			end++
		}
		r.copyContent(ctx, plan[start:end], &report)
		start = end
	}

	if report.Planned > 0 {
		slog.Info("reparación terminada", "alive", report.Alive, "planned", report.Planned,
			"copied", report.Copied, "failed", len(report.Failures))
	}
	return report
}

func (r *Repairer) listAll(ctx context.Context) map[string][]string {
	return ListAll(ctx, r.stores, r.listTimeout)
}

// Lister es un store al que se le puede pedir su lista.
type Lister interface {
	List(ctx context.Context) ([]string, error)
}

// ListAll pide la lista a todos los stores a la vez y espera a que contesten
// todos, o a que pase timeout. Los que no contestan a tiempo no aparecen en el
// resultado: se dan por muertos en esta ronda. La usan la reparación y la
// limpieza.
func ListAll[S Lister](ctx context.Context, stores map[string]S, timeout time.Duration) map[string][]string {
	type answer struct {
		node   string
		hashes []string
		err    error
	}
	answers := make(chan answer, len(stores))
	for node, s := range stores {
		go func() {
			ctx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			hashes, err := s.List(ctx)
			answers <- answer{node, hashes, err}
		}()
	}

	holdings := map[string][]string{}
	for range stores {
		a := <-answers
		if a.err != nil {
			slog.Warn("un store no contestó a list", "node", a.node, "error", a.err)
			continue
		}
		holdings[a.node] = a.hashes
	}
	return holdings
}

// copyContent hace las copias que faltan de un contenido: lo lee una vez de
// un nodo que lo tiene y lo guarda en cada nodo que le falta.
func (r *Repairer) copyContent(ctx context.Context, copies []Copy, report *Report) {
	hash := copies[0].Hash
	data, err := r.read(ctx, hash, copies[0].From)
	if err != nil {
		for _, c := range copies {
			report.Failures = append(report.Failures, Failure{Hash: hash, To: c.To, Err: err})
		}
		slog.Warn("no se pudo leer ninguna copia para repararla", "hash", hash, "error", err)
		return
	}
	for _, c := range copies {
		if err := r.write(ctx, c.To, hash, data); err != nil {
			report.Failures = append(report.Failures, Failure{Hash: hash, To: c.To, Err: err})
			slog.Warn("copia de reparación fallida", "hash", hash, "node", c.To, "error", err)
			continue
		}
		report.Copied++
		slog.Info("copia reparada", "hash", hash, "node", c.To)
	}
}

// read prueba los nodos de from en orden hasta que uno da una copia buena.
// Leer no borra nada: el nodo de origen sigue teniendo su copia.
func (r *Repairer) read(ctx context.Context, hash string, from []string) ([]byte, error) {
	if len(from) == 0 {
		return nil, errors.New("ningún nodo vivo tiene el contenido")
	}
	var failures []error
	for _, node := range from {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		data, err := r.get(ctx, node, hash)
		if err == nil {
			return data, nil
		}
		// Una copia dañada, o un nodo que justo se cayó: se prueba el siguiente.
		failures = append(failures, fmt.Errorf("%s: %w", node, err))
	}
	return nil, errors.Join(failures...)
}

func (r *Repairer) get(ctx context.Context, node, hash string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, r.copyTimeout)
	defer cancel()
	return r.stores[node].Get(ctx, hash)
}

func (r *Repairer) write(ctx context.Context, node, hash string, data []byte) error {
	ctx, cancel := context.WithTimeout(ctx, r.copyTimeout)
	defer cancel()
	return r.stores[node].Put(ctx, hash, data)
}
