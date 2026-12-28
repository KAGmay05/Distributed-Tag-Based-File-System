package gateway

import (
	"errors"
	"log/slog"
	"net/http"

	"tagfs/internal/api"
	"tagfs/internal/auth"
	"tagfs/internal/httpjson"
	"tagfs/internal/model"
)

// Es menor que el límite del store, para que todo lo que acepta el gateway
// quepa también en la petición al store.
const maxBodyBytes = 96 << 20

// Límite de las peticiones que no llevan el contenido de un archivo.
const maxSmallBodyBytes = 1 << 20

// Handler atiende las direcciones que usan los clientes.
func (g *Gateway) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+api.PathFilePut, g.handlePut)
	mux.HandleFunc("POST "+api.PathFileGet, g.handleGet)
	mux.HandleFunc("POST "+api.PathAuthCheck, handleAuthCheck)
	g.registerMetadata(mux)
	// El límite va antes que la contraseña, porque comprobarla gasta CPU.
	return readRestOfBody(logRequests(limitRequests(g.maxRequests, g.users.Require(mux))))
}

func (g *Gateway) handlePut(w http.ResponseWriter, r *http.Request) {
	var req api.PutRequest
	if !httpjson.Read(w, r, &req, maxBodyBytes) {
		return
	}
	addToLog(r, "request_id", req.RequestID)
	fileID, err := g.Put(r.Context(), auth.UserFrom(r.Context()), req)
	if err != nil {
		writeError(w, err)
		return
	}
	addToLog(r, "file_id", fileID)
	httpjson.Write(w, http.StatusOK, api.PutResponse{FileID: fileID})
}

func (g *Gateway) handleGet(w http.ResponseWriter, r *http.Request) {
	var req api.GetRequest
	if !httpjson.Read(w, r, &req, maxSmallBodyBytes) {
		return
	}
	addToLog(r, "file_id", req.FileID)
	// No se usa req.User: el usuario nunca se lee del cuerpo de la petición.
	file, err := g.Get(r.Context(), auth.UserFrom(r.Context()), req.FileID)
	if err != nil {
		writeError(w, err)
		return
	}
	httpjson.Write(w, http.StatusOK, file)
}

func writeError(w http.ResponseWriter, err error) {
	var contractErr *model.Error
	if !errors.As(err, &contractErr) {
		slog.Error("error fuera del contrato", "error", err)
		httpjson.WriteError(w, "", err.Error())
		return
	}
	httpjson.WriteError(w, contractErr.Name, contractErr.Message)
}
