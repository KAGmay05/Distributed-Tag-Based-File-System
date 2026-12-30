package httpjson

import (
	"context"
	"errors"
	"net/http"
	"time"
)

const (
	// Un cliente muy lento no puede ocupar una plaza para siempre.
	readTimeout  = time.Minute
	writeTimeout = 2 * time.Minute

	// Docker mata el proceso 10 segundos después de pedirle que pare.
	shutdownTimeout = 8 * time.Second
)

// Serve atiende peticiones en addr hasta que se cancela ctx. Entonces deja de
// aceptar peticiones nuevas y espera a que terminen las que están en curso.
func Serve(ctx context.Context, addr string, handler http.Handler) error {
	srv := &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
	}
	failed := make(chan error, 1)
	go func() { failed <- srv.ListenAndServe() }()

	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		return errors.Join(errors.New("quedaron peticiones sin terminar"), err)
	}
	return nil
}
