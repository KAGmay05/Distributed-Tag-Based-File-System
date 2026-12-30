package store

import (
	"errors"
	"log/slog"
	"net/http"

	"tagfs/internal/api"
	"tagfs/internal/httpjson"
)

// Tamaño máximo del cuerpo de una petición. En JSON los bytes viajan en
// base64, que ocupa un tercio más: caben contenidos de unos 75 MiB.
const maxBodyBytes = 100 << 20

// Handler expone el almacén por HTTP en las direcciones de api.
func Handler(s *Store) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+api.PathStorePut, s.handlePut)
	mux.HandleFunc("POST "+api.PathStoreGet, s.handleGet)
	mux.HandleFunc("POST "+api.PathStoreHas, s.handleHas)
	mux.HandleFunc("POST "+api.PathStoreList, s.handleList)
	mux.HandleFunc("POST "+api.PathStoreDelete, s.handleDelete)
	return mux
}

// La petición de delete solo lleva un hash.
const maxDeleteBodyBytes = 1 << 10

// La petición de list no lleva nada: un cuerpo grande es un error del cliente.
const maxListBodyBytes = 1 << 10

func (s *Store) handlePut(w http.ResponseWriter, r *http.Request) {
	var req api.ContentPutRequest
	if !httpjson.Read(w, r, &req, maxBodyBytes) {
		return
	}
	if err := s.Put(req.Hash, req.Content); err != nil {
		writeStoreError(w, err)
		return
	}
	httpjson.Write(w, http.StatusOK, struct{}{})
}

func (s *Store) handleGet(w http.ResponseWriter, r *http.Request) {
	var req api.ContentRequest
	if !httpjson.Read(w, r, &req, maxBodyBytes) {
		return
	}
	data, err := s.Get(req.Hash)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	httpjson.Write(w, http.StatusOK, api.ContentResponse{Content: data})
}

func (s *Store) handleHas(w http.ResponseWriter, r *http.Request) {
	var req api.ContentRequest
	if !httpjson.Read(w, r, &req, maxBodyBytes) {
		return
	}
	healthy, err := s.Has(req.Hash)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	httpjson.Write(w, http.StatusOK, api.ContentHasResponse{Healthy: healthy})
}

func (s *Store) handleList(w http.ResponseWriter, r *http.Request) {
	var req struct{}
	if !httpjson.Read(w, r, &req, maxListBodyBytes) {
		return
	}
	hashes, err := s.List()
	if err != nil {
		writeStoreError(w, err)
		return
	}
	httpjson.Write(w, http.StatusOK, api.ContentListResponse{Hashes: hashes})
}

func (s *Store) handleDelete(w http.ResponseWriter, r *http.Request) {
	var req api.ContentRequest
	if !httpjson.Read(w, r, &req, maxDeleteBodyBytes) {
		return
	}
	deleted, err := s.Delete(req.Hash)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	if deleted {
		slog.Info("contenido borrado", "hash", req.Hash)
	}
	httpjson.Write(w, http.StatusOK, api.ContentDeleteResponse{Deleted: deleted})
}

// writeStoreError traduce los errores del almacén a los del contrato.
// Cualquier otro error es un fallo del disco.
func writeStoreError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrBadHash):
		httpjson.WriteError(w, api.InvalidRequest, err.Error())
	case errors.Is(err, ErrNotFound):
		httpjson.WriteError(w, api.ContentNotFound, err.Error())
	case errors.Is(err, ErrCorrupted):
		httpjson.WriteError(w, api.ContentCorrupted, err.Error())
	default:
		slog.Error("fallo del disco", "error", err)
		httpjson.WriteError(w, api.StorageUnavailable, err.Error())
	}
}
