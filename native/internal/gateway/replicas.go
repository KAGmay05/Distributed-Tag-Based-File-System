package gateway

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"time"

	"tagfs/internal/api"
	"tagfs/internal/model"
	"tagfs/internal/ring"
)

// Espera máxima por cada copia. Es mucho menor que la de la operación entera
// para que, si un nodo está congelado, quede tiempo de usar un suplente.
const defaultCopyTimeout = 8 * time.Second

// Lo que se espera a un nodo al leer antes de preguntar también al siguiente.
const defaultReadDelay = 2 * time.Second

// Replicas guarda cada contenido en varios nodos. El anillo dice en cuáles.
type Replicas struct {
	ring        *ring.Ring
	stores      map[string]contentStore // el store de cada nodo, por su nombre
	copies      int
	copyTimeout time.Duration
	readDelay   time.Duration
}

func NewReplicas(stores map[string]contentStore, copies int) (*Replicas, error) {
	if copies < 1 || copies > len(stores) {
		return nil, fmt.Errorf("no se pueden guardar %d copias con %d nodos", copies, len(stores))
	}
	return &Replicas{
		ring:        ring.New(slices.Collect(maps.Keys(stores))),
		stores:      stores,
		copies:      copies,
		copyTimeout: defaultCopyTimeout,
		readDelay:   defaultReadDelay,
	}, nil
}

// Put devuelve nil solo cuando todas las copias están confirmadas. Las envía a
// la vez, y por cada nodo que falla prueba con el siguiente suplente.
//
// Si falla, puede quedar alguna copia suelta. La borrará la limpieza.
func (r *Replicas) Put(ctx context.Context, hash string, data []byte) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	order := r.ring.NodesFor(hash)
	results := make(chan error, len(order))
	send := func(node string) {
		go func() { results <- r.putCopy(ctx, node, hash, data) }()
	}
	for _, node := range order[:r.copies] {
		send(node)
	}
	substitutes := order[r.copies:]

	var failures []string
	for saved := 0; saved < r.copies; {
		err := <-results
		if err == nil {
			saved++
			continue
		}
		failures = append(failures, err.Error())
		if len(substitutes) == 0 || ctx.Err() != nil {
			return model.Errorf(api.StorageUnavailable, "no se pudieron guardar %d copias: %s",
				r.copies, strings.Join(failures, "; "))
		}
		send(substitutes[0])
		substitutes = substitutes[1:]
	}
	return nil
}

func (r *Replicas) putCopy(ctx context.Context, node, hash string, data []byte) error {
	ctx, cancel := context.WithTimeout(ctx, r.copyTimeout)
	defer cancel()
	if err := r.stores[node].Put(ctx, hash, data); err != nil {
		slog.Warn("copia fallida", "node", node, "hash", hash, "error", err)
		return fmt.Errorf("%s: %w", node, err)
	}
	return nil
}

// Get devuelve la primera copia buena. Pregunta a los nodos en el orden del
// anillo, también a los suplentes, porque pudieron guardar una copia. Pasa al
// siguiente si uno falla o si tarda, pero a uno lento le sigue esperando.
func (r *Replicas) Get(ctx context.Context, hash string) ([]byte, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	type answer struct {
		node string
		data []byte
		err  error
	}
	toAsk := r.ring.NodesFor(hash)
	answers := make(chan answer, len(toAsk))
	waiting := 0
	askNext := func() {
		if len(toAsk) == 0 || ctx.Err() != nil {
			return
		}
		node := toAsk[0]
		toAsk = toAsk[1:]
		waiting++
		go func() {
			data, err := r.stores[node].Get(ctx, hash)
			answers <- answer{node, data, err}
		}()
	}

	var failures []error
	askNext()
	for waiting > 0 {
		select {
		case a := <-answers:
			waiting--
			if a.err == nil {
				return a.data, nil
			}
			slog.Warn("lectura fallida", "node", a.node, "hash", hash, "error", a.err)
			failures = append(failures, fmt.Errorf("%s: %w", a.node, a.err))
			askNext()
		case <-time.After(r.readDelay):
			askNext()
		}
	}
	return nil, readError(failures)
}

// readError resume por qué ningún nodo dio una copia buena.
func readError(failures []error) error {
	name := api.ContentNotFound
	messages := make([]string, len(failures))
	for i, err := range failures {
		messages[i] = err.Error()
		switch model.NameOf(err) {
		case api.ContentNotFound:
		case api.ContentCorrupted:
			if name == api.ContentNotFound {
				name = api.ContentCorrupted
			}
		default:
			// Un nodo no contestó y quizá tenga una copia buena: conviene reintentar.
			name = api.StorageUnavailable
		}
	}
	return model.Errorf(name, "ningún nodo dio una copia buena: %s", strings.Join(messages, "; "))
}
