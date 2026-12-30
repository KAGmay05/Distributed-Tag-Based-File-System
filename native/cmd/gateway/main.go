// Command gateway arranca el proceso gateway de un nodo: recibe las peticiones
// de los clientes y coordina meta y los stores de todos los nodos.
//
//	gateway -addr :8100 -meta http://nodo1:8102,http://nodo2:8102,http://nodo3:8102 \
//	  -stores nodo1=http://nodo1:8101,nodo2=http://nodo2:8101,nodo3=http://nodo3:8101 \
//	  -users users.json
//
// -meta lleva las direcciones de las réplicas de meta separadas por comas; el
// cliente busca al líder entre ellas. Conviene poner primero la de este nodo.
//
// Para probar con un solo store hay que añadir -copies 1.
//
// Con -node node1 -repair-every 10s, cada 10 segundos revisa qué contenidos
// tienen menos copias de las que deberían y repone las que le tocan a node1.
//
// Con -node node1 -cleanup-every 15s, cada 15 segundos borra lo que sobra y le
// toca a node1: los contenidos que ya no usa nadie (cuando llevan -orphan-grace
// sin usarse) y las copias de más.
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"tagfs/internal/auth"
	"tagfs/internal/cleanup"
	"tagfs/internal/gateway"
	"tagfs/internal/httpjson"
	"tagfs/internal/meta"
	"tagfs/internal/repair"
	"tagfs/internal/store"
)

func main() {
	addr := flag.String("addr", ":8100", "dirección donde escucha")
	metaURL := flag.String("meta", "http://localhost:8102", "direcciones de las réplicas de meta, separadas por comas")
	storeList := flag.String("stores", "", "stores de todos los nodos: nombre=dirección,…")
	copies := flag.Int("copies", 3, "copias de cada contenido")
	usersPath := flag.String("users", "users.json", "archivo de usuarios")
	node := flag.String("node", "", "nombre de este nodo en -stores; hace falta para reparar")
	repairEvery := flag.Duration("repair-every", 0, "cada cuánto revisar y reponer las copias que faltan (0: nunca)")
	cleanupEvery := flag.Duration("cleanup-every", 0, "cada cuánto borrar lo que sobra en los stores (0: nunca)")
	orphanGrace := flag.Duration("orphan-grace", time.Minute, "cuánto tiene que llevar un contenido sin usarse para borrarlo")
	flag.Parse()

	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, nil)).With("process", "gateway"))

	users, err := auth.Load(*usersPath)
	if err != nil {
		slog.Error("no se pudieron cargar los usuarios", "error", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	stores, err := gateway.ParseStores(*storeList)
	if err != nil {
		slog.Error("la opción -stores no es válida", "error", err)
		os.Exit(1)
	}
	replicas, err := gateway.NewReplicas(stores, *copies)
	if err != nil {
		slog.Error("no hay suficientes stores", "error", err)
		os.Exit(1)
	}
	metaURLs := strings.Split(*metaURL, ",")
	if strings.TrimSpace(*metaURL) == "" {
		slog.Error("la opción -meta no tiene ninguna dirección")
		os.Exit(1)
	}
	metaClient := meta.NewClient(metaURLs...)
	g := gateway.New(metaClient, replicas, users)

	if *cleanupEvery > 0 {
		cleaner, err := newCleaner(*storeList, metaClient, *copies, *node, *orphanGrace)
		if err != nil {
			slog.Error("no se pudo preparar la limpieza", "error", err)
			os.Exit(1)
		}
		slog.Info("limpieza activada", "node", *node, "every", cleanupEvery.String(), "orphan_grace", orphanGrace.String())
		go cleaner.Loop(ctx, *cleanupEvery)
	}

	if *repairEvery > 0 {
		repairer, err := newRepairer(*storeList, *copies, *node)
		if err != nil {
			slog.Error("no se pudo preparar la reparación", "error", err)
			os.Exit(1)
		}
		slog.Info("reparación activada", "node", *node, "every", repairEvery.String())
		go repairer.Loop(ctx, *repairEvery)
	}

	slog.Info("gateway escuchando", "addr", *addr, "meta", *metaURL, "stores", *storeList, "copies", *copies)
	if err := httpjson.Serve(ctx, *addr, g.Handler()); err != nil {
		slog.Error("el servidor se detuvo", "error", err)
		os.Exit(1)
	}
	slog.Info("gateway detenido")
}

// newRepairer prepara la reparación de este nodo: revisa los mismos stores
// que el gateway y solo hace las copias de las que este nodo es responsable.
func newRepairer(storeList string, copies int, node string) (*repair.Repairer, error) {
	stores, err := storesFor[repair.Store](storeList, node)
	if err != nil {
		return nil, err
	}
	repairer, err := repair.New(stores, copies)
	if err != nil {
		return nil, err
	}
	if err := repairer.SetNode(node); err != nil {
		return nil, err
	}
	return repairer, nil
}

// newCleaner prepara la limpieza de este nodo: revisa los mismos stores que el
// gateway, pregunta al mismo meta y solo hace los borrados de los que este
// nodo es responsable.
func newCleaner(storeList string, m cleanup.Meta, copies int, node string, orphanGrace time.Duration) (*cleanup.Cleaner, error) {
	if orphanGrace <= 0 {
		return nil, errors.New("-orphan-grace debe ser mayor que 0: sin margen se podría borrar un put a medias")
	}
	stores, err := storesFor[cleanup.Store](storeList, node)
	if err != nil {
		return nil, err
	}
	cleaner, err := cleanup.New(stores, m, copies)
	if err != nil {
		return nil, err
	}
	if err := cleaner.SetNode(node); err != nil {
		return nil, err
	}
	cleaner.SetOrphanGrace(orphanGrace)
	return cleaner, nil
}

// storesFor da un cliente por cada store de -stores, con el tipo que pide la
// reparación o la limpieza. Las dos necesitan -node para saber qué les toca.
func storesFor[S any](storeList, node string) (map[string]S, error) {
	if node == "" {
		return nil, errors.New("hace falta -node para saber qué le toca a este nodo")
	}
	clients, err := gateway.ParseStoreClients(storeList)
	if err != nil {
		return nil, err
	}
	stores := make(map[string]S, len(clients))
	for name, c := range clients {
		s, ok := any(c).(S)
		if !ok {
			return nil, errors.New("el cliente del store no tiene las operaciones necesarias")
		}
		stores[name] = s
	}
	return stores, nil
}

// Comprobación al compilar: los clientes de store y de meta tienen lo que
// necesitan la reparación y la limpieza.
var (
	_ repair.Store  = (*store.Client)(nil)
	_ cleanup.Store = (*store.Client)(nil)
	_ cleanup.Meta  = (*meta.Client)(nil)
)
