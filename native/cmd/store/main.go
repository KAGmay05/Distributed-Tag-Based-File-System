// Command store arranca el proceso store de un nodo: guarda contenidos en una
// carpeta y los sirve por HTTP.
//
//	store -addr :8101 -data ./data/store
package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"tagfs/internal/httpjson"
	"tagfs/internal/store"
)

func main() {
	addr := flag.String("addr", ":8101", "dirección donde escucha")
	dir := flag.String("data", "data/store", "carpeta donde guarda los contenidos")
	flag.Parse()

	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, nil)).With("process", "store"))

	s, err := store.Open(*dir)
	if err != nil {
		slog.Error("no se pudo abrir el almacén", "data", *dir, "error", err)
		os.Exit(1)
	}

	// Al recibir Ctrl+C o la señal de parada de Docker, termina las
	// peticiones en curso antes de salir.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	slog.Info("store escuchando", "addr", *addr, "data", *dir)
	if err := httpjson.Serve(ctx, *addr, store.Handler(s)); err != nil {
		slog.Error("el servidor se detuvo", "error", err)
		os.Exit(1)
	}
	slog.Info("store detenido")
}
