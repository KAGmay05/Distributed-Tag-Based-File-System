// Command gateway arranca el proceso gateway de un nodo: recibe las peticiones
// de los clientes y coordina meta y los stores de todos los nodos.
//
//	gateway -addr :8100 -meta http://localhost:8102 \
//	  -stores nodo1=http://nodo1:8101,nodo2=http://nodo2:8101,nodo3=http://nodo3:8101 \
//	  -users users.json
//
// Para probar con un solo store hay que añadir -copies 1.
package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"tagfs/internal/auth"
	"tagfs/internal/gateway"
	"tagfs/internal/httpjson"
	"tagfs/internal/meta"
)

func main() {
	addr := flag.String("addr", ":8100", "dirección donde escucha")
	metaURL := flag.String("meta", "http://localhost:8102", "dirección de meta")
	storeList := flag.String("stores", "", "stores de todos los nodos: nombre=dirección,…")
	copies := flag.Int("copies", 3, "copias de cada contenido")
	usersPath := flag.String("users", "users.json", "archivo de usuarios")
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

	slog.Info("gateway escuchando", "addr", *addr, "meta", *metaURL, "stores", *storeList, "copies", *copies)
	if err := httpjson.Serve(ctx, *addr, g.Handler()); err != nil {
		slog.Error("el servidor se detuvo", "error", err)
		os.Exit(1)
	}
	slog.Info("gateway detenido")
}
