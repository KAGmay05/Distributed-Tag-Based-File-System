package httpjson

import (
	"encoding/json"
	"log/slog"
	"net/http"

	"tagfs/internal/api"
)

// Read lee el cuerpo JSON de la petición en v. Si no puede, contesta
// InvalidRequest y devuelve false: el handler solo tiene que terminar.
func Read(w http.ResponseWriter, r *http.Request, v any, maxBytes int64) bool {
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	if err := json.NewDecoder(r.Body).Decode(v); err != nil {
		WriteError(w, api.InvalidRequest, "cuerpo JSON inválido: "+err.Error())
		return false
	}
	return true
}

// Write contesta v como JSON con el código HTTP status.
func Write(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		slog.Warn("no se pudo enviar la respuesta", "error", err)
	}
}

// WriteError contesta un error del contrato con su código HTTP.
func WriteError(w http.ResponseWriter, name, message string) {
	Write(w, api.HTTPStatus(name), api.ErrorResponse{Error: name, Message: message})
}
