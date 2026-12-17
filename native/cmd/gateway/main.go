// Command gateway arranca el proceso gateway de un nodo: recibe las peticiones
// de los clientes y coordina meta y store.
//
//	gateway -addr :8100 -meta http://localhost:8102 -store http://localhost:8101 -users users.json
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
	"tagfs/internal/store"
)

func main() {
	addr := flag.String("addr", ":8100", "dirección donde escucha")
	metaURL := flag.String("meta", "http://localhost:8102", "dirección de meta")
	storeURL := flag.String("store", "http://localhost:8101", "dirección del store")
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

	g := gateway.New(meta.NewClient(*metaURL), store.NewClient(*storeURL), users)

	slog.Info("gateway escuchando", "addr", *addr, "meta", *metaURL, "store", *storeURL)
	if err := httpjson.Serve(ctx, *addr, g.Handler()); err != nil {
		slog.Error("el servidor se detuvo", "error", err)
		os.Exit(1)
	}
	slog.Info("gateway detenido")
}
