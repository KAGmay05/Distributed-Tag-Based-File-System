package meta

import (
	"slices"

	"tagfs/internal/api"
	"tagfs/internal/model"
)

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

type State struct {
	files map[string]*record
}

func NewState() *State {
	return &State{files: make(map[string]*record)}
}

func (s *State) Apply(cmd Command) (Result, error) {
	switch cmd.Op {
	case OpCreate:
		return s.create(cmd)
	}
	return Result{}, model.Errorf(api.InvalidRequest, "operación desconocida: %q", cmd.Op)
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

func (s *State) create(cmd Command) (Result, error) {
	if err := checkUser(cmd.User); err != nil {
		return Result{}, err
	}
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
