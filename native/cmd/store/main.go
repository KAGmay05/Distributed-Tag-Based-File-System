// Command store arranca el proceso store de un nodo: guarda contenidos en una
// carpeta y los sirve por HTTP.
//
//	store -addr :8101 -data ./data/store
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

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

	srv := &http.Server{
		Addr:              *addr,
		Handler:           store.Handler(s),
		ReadHeaderTimeout: 5 * time.Second,
	}

	// Al recibir Ctrl+C o la señal de parada de Docker, termina las
	// peticiones en curso antes de salir.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		srv.Shutdown(shutdownCtx)
	}()

	slog.Info("store escuchando", "addr", *addr, "data", *dir)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		slog.Error("el servidor se detuvo", "error", err)
		os.Exit(1)
	}
	slog.Info("store detenido")
}
