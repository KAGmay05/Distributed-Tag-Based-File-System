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

	"tagfs/internal/meta"
)

func main() {
	addr := flag.String("addr", ":8102", "dirección donde escucha")
	id := flag.String("id", "meta", "nombre de esta réplica en -peers")
	peerList := flag.String("peers", "", "todas las réplicas de meta, esta incluida: nombre=dirección,… (vacío: una sola réplica)")
	dataDir := flag.String("data", "", "carpeta donde guarda el log de Raft (obligatoria)")
	flag.Parse()

	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, nil)).With("process", "meta"))

	peers, err := meta.ParsePeers(*peerList)
	if err != nil {
		slog.Error("la opción -peers no es válida", "error", err)
		os.Exit(1)
	}
	replica, err := meta.OpenReplica(*id, peers, *dataDir)
	if err != nil {
		slog.Error("no se pudo arrancar la réplica de meta", "error", err)
		os.Exit(1)
	}

	srv := &http.Server{
		Addr:              *addr,
		Handler:           replica.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	slog.Info("meta escuchando", "addr", *addr, "id", *id, "replicas", max(len(peers), 1), "data", *dataDir)
	err = serve(ctx, srv, replica)
	if closeErr := replica.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		slog.Error("meta se detuvo por un fallo", "error", err)
		os.Exit(1)
	}
	slog.Info("meta detenido")
}

func serve(ctx context.Context, srv *http.Server, replica *meta.Replica) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	ran := make(chan error, 1)
	go func() {
		ran <- replica.Run(ctx)
		cancel()
	}()
	served := make(chan error, 1)
	go func() {
		served <- srv.ListenAndServe()
		cancel()
	}()

	<-ctx.Done()
	shutdownCtx, stopWaiting := context.WithTimeout(context.Background(), 10*time.Second)
	defer stopWaiting()
	srv.Shutdown(shutdownCtx)

	runErr := <-ran
	serveErr := <-served
	if errors.Is(serveErr, http.ErrServerClosed) {
		serveErr = nil
	}
	return errors.Join(runErr, serveErr)
}
