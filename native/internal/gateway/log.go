package gateway

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"tagfs/internal/api"
)

// logKey es la clave con la que cada petición lleva sus notas en el contexto.
type logKey struct{}

// logNotes son los datos que un handler añade a la línea de su petición.
type logNotes struct {
	attrs []slog.Attr
}

// addToLog añade un dato a la línea que se escribirá al terminar la petición.
// No hay que anotar nunca contenidos ni contraseñas.
func addToLog(r *http.Request, key, value string) {
	if notes, ok := r.Context().Value(logKey{}).(*logNotes); ok {
		notes.attrs = append(notes.attrs, slog.String(key, value))
	}
}

// logRequests escribe una línea por cada petición cuando termina.
func logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		notes := &logNotes{}
		rec := &recorder{ResponseWriter: w, status: http.StatusOK}

		next.ServeHTTP(rec, r.WithContext(context.WithValue(r.Context(), logKey{}, notes)))

		attrs := append([]slog.Attr{
			slog.String("path", r.URL.Path),
			slog.Int("status", rec.status),
			slog.Int64("duration_ms", time.Since(start).Milliseconds()),
		}, notes.attrs...)

		var failure api.ErrorResponse
		if json.Unmarshal(rec.errorBody, &failure) == nil && failure.Error != "" {
			attrs = append(attrs, slog.String("error", failure.Error), slog.String("message", failure.Message))
		}
		level := slog.LevelInfo
		if rec.status >= http.StatusInternalServerError {
			level = slog.LevelWarn
		}
		slog.LogAttrs(r.Context(), level, "petición", attrs...)
	})
}

// recorder deja pasar la respuesta y recuerda su código y, si es un error, su cuerpo.
type recorder struct {
	http.ResponseWriter
	status    int
	errorBody []byte
}

func (rec *recorder) WriteHeader(status int) {
	rec.status = status
	rec.ResponseWriter.WriteHeader(status)
}

func (rec *recorder) Write(data []byte) (int, error) {
	if rec.status >= http.StatusBadRequest {
		rec.errorBody = append(rec.errorBody, data...)
	}
	return rec.ResponseWriter.Write(data)
}
