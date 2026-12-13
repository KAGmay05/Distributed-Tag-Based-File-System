package meta

import (
	"errors"
	"slices"
	"time"

	"tagfs/internal/api"
	"tagfs/internal/model"
)

const intentTTL = 10 * time.Minute

type record struct {
	FileID      string   `json:"file_id"`
	Owner       string   `json:"owner"`
	Name        string   `json:"name"`
	Tags        []string `json:"tags"`
	ContentHash string   `json:"content_hash"`
	Version     int      `json:"version"`
	Deleted     bool     `json:"deleted"`
}

func (r *record) equal(other *record) bool {
	return r.FileID == other.FileID &&
		r.Owner == other.Owner &&
		r.Name == other.Name &&
		slices.Equal(r.Tags, other.Tags) &&
		r.ContentHash == other.ContentHash &&
		r.Version == other.Version &&
		r.Deleted == other.Deleted
}

func (r *record) file() api.File {
	return api.File{
		FileID:      r.FileID,
		Name:        r.Name,
		Tags:        slices.Clone(r.Tags),
		ContentHash: r.ContentHash,
		Version:     r.Version,
	}
}

type intent struct {
	ContentHash string    `json:"content_hash"`
	ExpiresAt   time.Time `json:"expires_at"`
}

type outcome struct {
	Result  Result `json:"result"`
	Error   string `json:"error,omitempty"`
	Message string `json:"message,omitempty"`
}

func (o outcome) replay() (Result, error) {
	if o.Error == "" {
		return o.Result, nil
	}
	return o.Result, &model.Error{Name: o.Error, Message: o.Message}
}

type State struct {
	files   map[string]*record
	intents map[string]intent
	results map[string]map[string]outcome
}

func NewState() *State {
	return &State{
		files:   make(map[string]*record),
		intents: make(map[string]intent),
		results: make(map[string]map[string]outcome),
	}
}

func (s *State) Apply(cmd Command) (Result, error) {
	s.dropExpiredIntents(cmd.Time)
	if cmd.Op == OpIntent {
		return s.registerIntent(cmd)
	}
	if err := checkUser(cmd.User); err != nil {
		return Result{}, err
	}
	if cmd.RequestID == "" {
		return s.run(cmd)
	}
	if previous, ok := s.results[cmd.User][cmd.RequestID]; ok {
		return previous.replay()
	}
	result, err := s.run(cmd)
	s.remember(cmd.User, cmd.RequestID, result, err)
	return result, err
}

func (s *State) run(cmd Command) (Result, error) {
	switch cmd.Op {
	case OpCreate:
		return s.create(cmd)
	}
	return Result{}, model.Errorf(api.InvalidRequest, "operación desconocida: %q", cmd.Op)
}

func (s *State) remember(user, requestID string, result Result, err error) {
	saved := outcome{Result: result}
	if err != nil {
		var contractErr *model.Error
		if !errors.As(err, &contractErr) {
			return
		}
		saved.Error, saved.Message = contractErr.Name, contractErr.Message
	}
	if s.results[user] == nil {
		s.results[user] = make(map[string]outcome)
	}
	s.results[user][requestID] = saved
}

func (s *State) Get(user, fileID string) (api.File, error) {
	if err := checkUser(user); err != nil {
		return api.File{}, err
	}
	rec, err := s.live(user, fileID)
	if err != nil {
		return api.File{}, err
	}
	return rec.file(), nil
}

func (s *State) ContentInUse() []string {
	hashes := make([]string, 0, len(s.files)+len(s.intents))
	for _, rec := range s.files {
		if !rec.Deleted {
			hashes = append(hashes, rec.ContentHash)
		}
	}
	for _, pending := range s.intents {
		hashes = append(hashes, pending.ContentHash)
	}
	slices.Sort(hashes)
	return slices.Compact(hashes)
}

func (s *State) registerIntent(cmd Command) (Result, error) {
	if cmd.FileID == "" || cmd.ContentHash == "" {
		return Result{}, model.Errorf(api.InvalidRequest, "el aviso necesita file_id y content_hash")
	}
	s.intents[cmd.FileID] = intent{ContentHash: cmd.ContentHash, ExpiresAt: cmd.Time.Add(intentTTL)}
	return Result{}, nil
}

func (s *State) dropExpiredIntents(now time.Time) {
	for fileID, pending := range s.intents {
		if !now.Before(pending.ExpiresAt) {
			delete(s.intents, fileID)
		}
	}
}

func (s *State) create(cmd Command) (Result, error) {
	if cmd.FileID == "" {
		return Result{}, model.Errorf(api.InvalidRequest, "falta el file_id")
	}
	tags, err := model.NormalizeTags(cmd.Tags)
	if err != nil {
		return Result{}, err
	}
	created := &record{
		FileID:      cmd.FileID,
		Owner:       cmd.User,
		Name:        cmd.Name,
		Tags:        tags,
		ContentHash: cmd.ContentHash,
		Version:     1,
	}
	if existing, ok := s.files[cmd.FileID]; ok {
		if !existing.equal(created) {
			return Result{}, model.Errorf(api.FileIDConflict, "el file_id %q ya está en uso", cmd.FileID)
		}
		return Result{FileID: existing.FileID, Version: existing.Version}, nil
	}
	pending, ok := s.intents[cmd.FileID]
	if !ok {
		return Result{}, model.Errorf(api.IntentExpired, "no hay un aviso vigente para %q", cmd.FileID)
	}
	if pending.ContentHash != cmd.ContentHash {
		return Result{}, model.Errorf(api.InvalidRequest, "el aviso de %q es de otro contenido", cmd.FileID)
	}
	delete(s.intents, cmd.FileID)
	s.files[cmd.FileID] = created
	return Result{FileID: created.FileID, Version: created.Version}, nil
}

func (s *State) live(user, fileID string) (*record, error) {
	rec, ok := s.files[fileID]
	if !ok || rec.Owner != user || rec.Deleted {
		return nil, model.Errorf(api.FileNotFound, "el archivo %q no existe", fileID)
	}
	return rec, nil
}

func checkUser(user string) error {
	if user == "" {
		return model.Errorf(api.InvalidRequest, "falta el usuario")
	}
	return nil
}
