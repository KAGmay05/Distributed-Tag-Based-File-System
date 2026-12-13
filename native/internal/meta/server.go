package meta

import (
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"tagfs/internal/api"
	"tagfs/internal/httpjson"
	"tagfs/internal/model"
)

const maxBodyBytes = 1 << 20

type Server struct {
	mu    sync.Mutex
	state *State
	now   func() time.Time
}

func NewServer() *Server {
	return &Server{state: NewState(), now: time.Now}
}

func (srv *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+api.PathIntent, srv.handleIntent)
	mux.HandleFunc("POST "+api.PathCreate, srv.handleCreate)
	mux.HandleFunc("POST "+api.PathGet, srv.handleGet)
	mux.HandleFunc("POST "+api.PathContentInUse, srv.handleContentInUse)
	return mux
}

func (srv *Server) apply(cmd Command) (Result, error) {
	srv.mu.Lock()
	defer srv.mu.Unlock()
	cmd.Time = srv.now().Round(0)
	return srv.state.Apply(cmd)
}

func (srv *Server) handleIntent(w http.ResponseWriter, r *http.Request) {
	var req api.IntentRequest
	if !httpjson.Read(w, r, &req, maxBodyBytes) {
		return
	}
	if _, err := srv.apply(Command{Op: OpIntent, FileID: req.FileID, ContentHash: req.ContentHash}); err != nil {
		writeError(w, err)
		return
	}
	httpjson.Write(w, http.StatusOK, struct{}{})
}

func (srv *Server) handleCreate(w http.ResponseWriter, r *http.Request) {
	var req api.CreateRequest
	if !httpjson.Read(w, r, &req, maxBodyBytes) {
		return
	}
	result, err := srv.apply(Command{
		Op:          OpCreate,
		User:        req.User,
		RequestID:   req.RequestID,
		FileID:      req.FileID,
		Name:        req.Name,
		Tags:        req.Tags,
		ContentHash: req.ContentHash,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	httpjson.Write(w, http.StatusOK, api.CreateResponse{FileID: result.FileID, Version: result.Version})
}

func (srv *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	var req api.GetRequest
	if !httpjson.Read(w, r, &req, maxBodyBytes) {
		return
	}
	srv.mu.Lock()
	file, err := srv.state.Get(req.User, req.FileID)
	srv.mu.Unlock()
	if err != nil {
		writeError(w, err)
		return
	}
	httpjson.Write(w, http.StatusOK, file)
}

func (srv *Server) handleContentInUse(w http.ResponseWriter, r *http.Request) {
	srv.mu.Lock()
	hashes := srv.state.ContentInUse()
	srv.mu.Unlock()
	httpjson.Write(w, http.StatusOK, api.ContentInUseResponse{Hashes: hashes})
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
