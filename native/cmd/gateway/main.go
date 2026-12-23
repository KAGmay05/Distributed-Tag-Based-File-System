// Command gateway arranca el proceso gateway de un nodo: recibe las peticiones
// de los clientes y coordina meta y los stores de todos los nodos.
//
//	gateway -addr :8100 -meta http://localhost:8102 \
//	  -stores nodo1=http://nodo1:8101,nodo2=http://nodo2:8101,nodo3=http://nodo3:8101 \
//	  -users users.json
//
// Para probar con un solo store hay que añadir -copies 1.
//
// Con -node node1 -repair-every 10s, cada 10 segundos revisa qué contenidos
// tienen menos copias de las que deberían y repone las que le tocan a node1.
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"tagfs/internal/auth"
	"tagfs/internal/gateway"
	"tagfs/internal/httpjson"
	"tagfs/internal/meta"
	"tagfs/internal/repair"
)

func main() {
	addr := flag.String("addr", ":8100", "dirección donde escucha")
	metaURL := flag.String("meta", "http://localhost:8102", "dirección de meta")
	storeList := flag.String("stores", "", "stores de todos los nodos: nombre=dirección,…")
	copies := flag.Int("copies", 3, "copias de cada contenido")
	usersPath := flag.String("users", "users.json", "archivo de usuarios")
	node := flag.String("node", "", "nombre de este nodo en -stores; hace falta para reparar")
	repairEvery := flag.Duration("repair-every", 0, "cada cuánto revisar y reponer las copias que faltan (0: nunca)")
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
	g := gateway.New(meta.NewClient(*metaURL), replicas, users)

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
	if node == "" {
		return nil, errors.New("hace falta -node para saber qué copias le tocan a este nodo")
	}
	clients, err := gateway.ParseStoreClients(storeList)
	if err != nil {
		return nil, err
	}
	stores := make(map[string]repair.Store, len(clients))
	for name, c := range clients {
		stores[name] = c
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
