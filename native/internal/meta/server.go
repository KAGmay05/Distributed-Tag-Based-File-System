package meta

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"sync"
	"time"

	"tagfs/internal/api"
	"tagfs/internal/httpjson"
	"tagfs/internal/model"
	"tagfs/internal/raft"
)

const (
	maxBodyBytes    = 1 << 20
	maxCommandBytes = 1 << 20
)

var (
	errLost       = errors.New("la entrada se perdió con su líder")
	readMarker, _ = json.Marshal(Command{Op: OpRead})
)

type Server struct {
	mu        sync.Mutex
	state     *State
	now       func() time.Time
	runner    *raft.Runner
	addresses map[string]string
	wait      time.Duration
	waiting   map[uint64][]waiter
}

type Replication struct {
	Node      *raft.Node
	Transport raft.Transport
	Addresses map[string]string
	Tick      time.Duration
	Wait      time.Duration
}

type waiter struct {
	term uint64
	done chan answer
}

type answer struct {
	result Result
	err    error
}

type notLeader struct {
	leader string
}

func (e *notLeader) Error() string {
	if e.leader == "" {
		return "este nodo de meta no es el líder y no sabe cuál es"
	}
	return fmt.Sprintf("este nodo de meta no es el líder; el líder está en %s", e.leader)
}

func NewServer() *Server {
	return &Server{state: NewState(), now: time.Now}
}

func NewReplicatedServer(r Replication) (*Server, error) {
	if r.Wait <= 0 {
		return nil, errors.New("la espera de cada petición tiene que durar más de 0")
	}
	srv := &Server{
		state:     NewState(),
		now:       time.Now,
		addresses: maps.Clone(r.Addresses),
		wait:      r.Wait,
		waiting:   make(map[uint64][]waiter),
	}
	runner, err := raft.NewRunner(r.Node, r.Transport, srv.applyEntry, r.Tick)
	if err != nil {
		return nil, err
	}
	srv.runner = runner
	return srv, nil
}

func (srv *Server) Run(ctx context.Context) error {
	if srv.runner == nil {
		<-ctx.Done()
		return nil
	}
	return srv.runner.Run(ctx)
}

func (srv *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+api.PathIntent, srv.handleIntent)
	mux.HandleFunc("POST "+api.PathCreate, srv.handleCreate)
	mux.HandleFunc("POST "+api.PathGet, srv.handleGet)
	mux.HandleFunc("POST "+api.PathAddTags, srv.handleTags(OpAddTags))
	mux.HandleFunc("POST "+api.PathRemoveTags, srv.handleTags(OpRemoveTags))
	mux.HandleFunc("POST "+api.PathRename, srv.handleRename)
	mux.HandleFunc("POST "+api.PathDelete, srv.handleDelete)
	mux.HandleFunc("POST "+api.PathQuery, srv.handleQuery)
	mux.HandleFunc("POST "+api.PathList, srv.handleList)
	mux.HandleFunc("POST "+api.PathDeleteByQuery, srv.handleDeleteByQuery)
	mux.HandleFunc("POST "+api.PathAddTagsByQuery, srv.handleTagsByQuery(OpAddTagsByQuery))
	mux.HandleFunc("POST "+api.PathRemoveTagsByQuery, srv.handleTagsByQuery(OpRemoveTagsByQuery))
	mux.HandleFunc("POST "+api.PathContentInUse, srv.handleContentInUse)
	if srv.runner != nil {
		mux.Handle(raft.MessagesPath, raft.Handler(srv.runner.Step))
	}
	return mux
}

func (srv *Server) apply(ctx context.Context, cmd Command) (Result, error) {
	cmd.Time = srv.now().Round(0)
	data, err := json.Marshal(cmd)
	if err != nil {
		return Result{}, model.Errorf(api.InvalidRequest, "no se pudo preparar el comando: %v", err)
	}
	if len(data) > maxCommandBytes {
		return Result{}, model.Errorf(api.InvalidRequest, "el comando ocupa %d bytes y el máximo es %d", len(data), maxCommandBytes)
	}
	if srv.runner == nil {
		srv.mu.Lock()
		defer srv.mu.Unlock()
		a := srv.execute(data)
		return a.result, a.err
	}
	return srv.replicate(ctx, data)
}

func (srv *Server) read(ctx context.Context, look func(*State) error) error {
	if srv.runner != nil {
		if _, err := srv.replicate(ctx, readMarker); err != nil {
			return err
		}
	}
	srv.mu.Lock()
	defer srv.mu.Unlock()
	return look(srv.state)
}

func (srv *Server) replicate(ctx context.Context, data []byte) (Result, error) {
	srv.mu.Lock()
	entry, err := srv.runner.Propose(data)
	var done chan answer
	if err == nil {
		done = srv.await(entry)
	}
	srv.mu.Unlock()
	switch {
	case errors.Is(err, raft.ErrNotLeader):
		return Result{}, srv.notLeader()
	case err != nil:
		return Result{}, model.Errorf(api.ServiceUnavailable, "meta no puede guardar su log: %v", err)
	}

	timer := time.NewTimer(srv.wait)
	defer timer.Stop()
	select {
	case a := <-done:
		return srv.answered(a)
	case <-ctx.Done():
	case <-timer.C:
	}
	srv.mu.Lock()
	srv.waiting[entry.Index] = slices.DeleteFunc(srv.waiting[entry.Index], func(w waiter) bool { return w.done == done })
	if len(srv.waiting[entry.Index]) == 0 {
		delete(srv.waiting, entry.Index)
	}
	srv.mu.Unlock()
	select {
	case a := <-done:
		return srv.answered(a)
	default:
	}
	return Result{}, model.Errorf(api.ServiceUnavailable, "la petición no se confirmó a tiempo; puede que se aplique más tarde")
}

func (srv *Server) await(e raft.Entry) chan answer {
	done := make(chan answer, 1)
	srv.waiting[e.Index] = append(srv.waiting[e.Index], waiter{term: e.Term, done: done})
	return done
}

func (srv *Server) answered(a answer) (Result, error) {
	if errors.Is(a.err, errLost) {
		return Result{}, srv.notLeader()
	}
	return a.result, a.err
}

func (srv *Server) notLeader() error {
	return &notLeader{leader: srv.addresses[srv.runner.Status().Leader]}
}

func (srv *Server) applyEntry(e raft.Entry) {
	srv.mu.Lock()
	defer srv.mu.Unlock()
	var a answer
	if len(e.Command) > 0 {
		a = srv.execute(e.Command)
	}
	for _, w := range srv.waiting[e.Index] {
		if w.term == e.Term {
			w.done <- a
		} else {
			w.done <- answer{err: errLost}
		}
	}
	delete(srv.waiting, e.Index)
}

func (srv *Server) execute(data []byte) answer {
	var cmd Command
	if err := json.Unmarshal(data, &cmd); err != nil {
		slog.Error("una entrada del log de meta no es un comando", "error", err)
		return answer{err: model.Errorf(api.ServiceUnavailable, "meta no entiende una entrada de su log")}
	}
	if cmd.Op == OpRead {
		return answer{}
	}
	result, err := srv.state.Apply(cmd)
	return answer{result: result, err: err}
}

func (srv *Server) handleIntent(w http.ResponseWriter, r *http.Request) {
	var req api.IntentRequest
	if !httpjson.Read(w, r, &req, maxBodyBytes) {
		return
	}
	if _, err := srv.apply(r.Context(), Command{Op: OpIntent, FileID: req.FileID, ContentHash: req.ContentHash}); err != nil {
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
	result, err := srv.apply(r.Context(), Command{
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
	var file api.File
	err := srv.read(r.Context(), func(s *State) (err error) {
		file, err = s.Get(req.User, req.FileID)
		return err
	})
	if err != nil {
		writeError(w, err)
		return
	}
	httpjson.Write(w, http.StatusOK, file)
}

func (srv *Server) handleTags(op string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req api.TagsRequest
		if !httpjson.Read(w, r, &req, maxBodyBytes) {
			return
		}
		srv.changeFile(w, r, Command{
			Op:        op,
			User:      req.User,
			RequestID: req.RequestID,
			FileID:    req.FileID,
			Tags:      req.Tags,
		})
	}
}

func (srv *Server) handleRename(w http.ResponseWriter, r *http.Request) {
	var req api.RenameRequest
	if !httpjson.Read(w, r, &req, maxBodyBytes) {
		return
	}
	srv.changeFile(w, r, Command{
		Op:        OpRename,
		User:      req.User,
		RequestID: req.RequestID,
		FileID:    req.FileID,
		Name:      req.Name,
	})
}

func (srv *Server) handleDelete(w http.ResponseWriter, r *http.Request) {
	var req api.DeleteRequest
	if !httpjson.Read(w, r, &req, maxBodyBytes) {
		return
	}
	srv.changeFile(w, r, Command{
		Op:        OpDelete,
		User:      req.User,
		RequestID: req.RequestID,
		FileID:    req.FileID,
	})
}

func (srv *Server) handleQuery(w http.ResponseWriter, r *http.Request) {
	var req api.QueryRequest
	if !httpjson.Read(w, r, &req, maxBodyBytes) {
		return
	}
	var files []api.File
	err := srv.read(r.Context(), func(s *State) (err error) {
		files, err = s.Query(req.User, req.Query)
		return err
	})
	writeFiles(w, files, err)
}

func (srv *Server) handleList(w http.ResponseWriter, r *http.Request) {
	var req api.ListRequest
	if !httpjson.Read(w, r, &req, maxBodyBytes) {
		return
	}
	var files []api.File
	err := srv.read(r.Context(), func(s *State) (err error) {
		files, err = s.List(req.User, req.Query)
		return err
	})
	writeFiles(w, files, err)
}

func (srv *Server) handleDeleteByQuery(w http.ResponseWriter, r *http.Request) {
	var req api.DeleteByQueryRequest
	if !httpjson.Read(w, r, &req, maxBodyBytes) {
		return
	}
	srv.changeByQuery(w, r, Command{
		Op:        OpDeleteByQuery,
		User:      req.User,
		RequestID: req.RequestID,
		Query:     req.Query,
	})
}

func (srv *Server) handleTagsByQuery(op string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req api.TagsByQueryRequest
		if !httpjson.Read(w, r, &req, maxBodyBytes) {
			return
		}
		srv.changeByQuery(w, r, Command{
			Op:        op,
			User:      req.User,
			RequestID: req.RequestID,
			Query:     req.Query,
			Tags:      req.Tags,
		})
	}
}

func (srv *Server) handleContentInUse(w http.ResponseWriter, r *http.Request) {
	var hashes []string
	err := srv.read(r.Context(), func(s *State) error {
		hashes = s.ContentInUse()
		return nil
	})
	if err != nil {
		writeError(w, err)
		return
	}
	httpjson.Write(w, http.StatusOK, api.ContentInUseResponse{Hashes: hashes})
}

func (srv *Server) changeFile(w http.ResponseWriter, r *http.Request, cmd Command) {
	result, err := srv.apply(r.Context(), cmd)
	if err != nil {
		writeError(w, err)
		return
	}
	httpjson.Write(w, http.StatusOK, api.VersionResponse{Version: result.Version})
}

func (srv *Server) changeByQuery(w http.ResponseWriter, r *http.Request, cmd Command) {
	result, err := srv.apply(r.Context(), cmd)
	if err != nil {
		writeError(w, err)
		return
	}
	httpjson.Write(w, http.StatusOK, api.BulkResponse{Done: result.Done})
}

func writeFiles(w http.ResponseWriter, files []api.File, err error) {
	if err != nil {
		writeError(w, err)
		return
	}
	httpjson.Write(w, http.StatusOK, api.FilesResponse{Files: files})
}

func writeError(w http.ResponseWriter, err error) {
	var redirect *notLeader
	if errors.As(err, &redirect) {
		httpjson.Write(w, api.HTTPStatus(api.NotLeader), api.ErrorResponse{
			Error:   api.NotLeader,
			Message: redirect.Error(),
			Leader:  redirect.leader,
		})
		return
	}
	var contractErr *model.Error
	if !errors.As(err, &contractErr) {
		slog.Error("error fuera del contrato", "error", err)
		httpjson.WriteError(w, "", err.Error())
		return
	}
	httpjson.WriteError(w, contractErr.Name, contractErr.Message)
}
