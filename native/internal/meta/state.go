package meta

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"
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
		return o.Result.clone(), nil
	}
	return o.Result, &model.Error{Name: o.Error, Message: o.Message}
}

type State struct {
	files   map[string]*record
	index   map[string]map[string]map[string]bool
	intents map[string]intent
	results map[string]map[string]outcome
}

func NewState() *State {
	return &State{
		files:   make(map[string]*record),
		index:   make(map[string]map[string]map[string]bool),
		intents: make(map[string]intent),
		results: make(map[string]map[string]outcome),
	}
}

type stateJSON struct {
	Files   map[string]*record                    `json:"files"`
	Index   map[string]map[string]map[string]bool `json:"index"`
	Intents map[string]intent                     `json:"intents"`
	Results map[string]map[string]outcome         `json:"results"`
}

func (s *State) MarshalJSON() ([]byte, error) {
	return json.Marshal(stateJSON{
		Files:   s.files,
		Index:   s.index,
		Intents: s.intents,
		Results: s.results,
	})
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
	case OpAddTags:
		return s.addTags(cmd)
	case OpRemoveTags:
		return s.removeTags(cmd)
	case OpRename:
		return s.rename(cmd)
	case OpDelete:
		return s.deleteFile(cmd)
	case OpDeleteByQuery:
		return s.deleteByQuery(cmd)
	case OpAddTagsByQuery:
		return s.addTagsByQuery(cmd)
	case OpRemoveTagsByQuery:
		return s.removeTagsByQuery(cmd)
	}
	return Result{}, model.Errorf(api.InvalidRequest, "operación desconocida: %q", cmd.Op)
}

func (s *State) remember(user, requestID string, result Result, err error) {
	saved := outcome{Result: result.clone()}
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

func (s *State) Query(user, query string) ([]api.File, error) {
	if err := checkUser(user); err != nil {
		return nil, err
	}
	found, err := s.matching(user, query)
	if err != nil {
		return nil, err
	}
	return sortedFiles(found), nil
}

func (s *State) List(user string, query *string) ([]api.File, error) {
	if query != nil {
		return s.Query(user, *query)
	}
	if err := checkUser(user); err != nil {
		return nil, err
	}
	var found []*record
	for _, rec := range s.files {
		if rec.Owner == user && !rec.Deleted {
			found = append(found, rec)
		}
	}
	return sortedFiles(found), nil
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
	s.addToIndex(created)
	return Result{FileID: created.FileID, Version: created.Version}, nil
}

func (s *State) addTags(cmd Command) (Result, error) {
	added, err := model.NormalizeTags(cmd.Tags)
	if err != nil {
		return Result{}, err
	}
	rec, err := s.live(cmd.User, cmd.FileID)
	if err != nil {
		return Result{}, err
	}
	s.addTagsTo(rec, added)
	return Result{FileID: rec.FileID, Version: rec.Version}, nil
}

func (s *State) removeTags(cmd Command) (Result, error) {
	removed, err := model.NormalizeTags(cmd.Tags)
	if err != nil {
		return Result{}, err
	}
	rec, err := s.live(cmd.User, cmd.FileID)
	if err != nil {
		return Result{}, err
	}
	s.removeTagsFrom(rec, removed)
	return Result{FileID: rec.FileID, Version: rec.Version}, nil
}

func (s *State) rename(cmd Command) (Result, error) {
	rec, err := s.live(cmd.User, cmd.FileID)
	if err != nil {
		return Result{}, err
	}
	if rec.Name != cmd.Name {
		rec.Name = cmd.Name
		rec.Version++
	}
	return Result{FileID: rec.FileID, Version: rec.Version}, nil
}

func (s *State) deleteFile(cmd Command) (Result, error) {
	rec, err := s.owned(cmd.User, cmd.FileID)
	if err != nil {
		return Result{}, err
	}
	s.markDeleted(rec)
	return Result{FileID: rec.FileID, Version: rec.Version}, nil
}

func (s *State) deleteByQuery(cmd Command) (Result, error) {
	return s.changeMatching(cmd, s.markDeleted)
}

func (s *State) addTagsByQuery(cmd Command) (Result, error) {
	added, err := model.NormalizeTags(cmd.Tags)
	if err != nil {
		return Result{}, err
	}
	return s.changeMatching(cmd, func(rec *record) { s.addTagsTo(rec, added) })
}

func (s *State) removeTagsByQuery(cmd Command) (Result, error) {
	removed, err := model.NormalizeTags(cmd.Tags)
	if err != nil {
		return Result{}, err
	}
	return s.changeMatching(cmd, func(rec *record) { s.removeTagsFrom(rec, removed) })
}

func (s *State) changeMatching(cmd Command, change func(rec *record)) (Result, error) {
	found, err := s.matching(cmd.User, cmd.Query)
	if err != nil {
		return Result{}, err
	}
	done := make(map[string]int, len(found))
	for _, rec := range found {
		change(rec)
		done[rec.FileID] = rec.Version
	}
	return Result{Done: done}, nil
}

func (s *State) addTagsTo(rec *record, added []string) {
	tags := slices.Concat(rec.Tags, added)
	slices.Sort(tags)
	s.setTags(rec, slices.Compact(tags))
}

func (s *State) removeTagsFrom(rec *record, removed []string) {
	s.setTags(rec, slices.DeleteFunc(slices.Clone(rec.Tags), func(tag string) bool {
		return slices.Contains(removed, tag)
	}))
}

func (s *State) markDeleted(rec *record) {
	if rec.Deleted {
		return
	}
	s.removeFromIndex(rec)
	rec.Tags = []string{}
	rec.Deleted = true
	rec.Version++
}

func (s *State) setTags(rec *record, tags []string) {
	if slices.Equal(rec.Tags, tags) {
		return
	}
	s.removeFromIndex(rec)
	rec.Tags = tags
	rec.Version++
	s.addToIndex(rec)
}

func (s *State) addToIndex(rec *record) {
	for _, tag := range rec.Tags {
		if s.index[rec.Owner] == nil {
			s.index[rec.Owner] = make(map[string]map[string]bool)
		}
		if s.index[rec.Owner][tag] == nil {
			s.index[rec.Owner][tag] = make(map[string]bool)
		}
		s.index[rec.Owner][tag][rec.FileID] = true
	}
}

func (s *State) removeFromIndex(rec *record) {
	byTag := s.index[rec.Owner]
	for _, tag := range rec.Tags {
		delete(byTag[tag], rec.FileID)
		if len(byTag[tag]) == 0 {
			delete(byTag, tag)
		}
	}
	if len(byTag) == 0 {
		delete(s.index, rec.Owner)
	}
}

func (s *State) matching(user, query string) ([]*record, error) {
	expr, err := model.ParseQuery(query)
	if err != nil {
		return nil, err
	}
	lookup := func(tag string) map[string]bool { return s.index[user][tag] }
	var found []*record
	for fileID := range model.Candidates(expr, lookup) {
		if rec := s.files[fileID]; model.Matches(expr, rec.Tags) {
			found = append(found, rec)
		}
	}
	return found, nil
}

func (s *State) owned(user, fileID string) (*record, error) {
	rec, ok := s.files[fileID]
	if !ok || rec.Owner != user {
		return nil, fileNotFound(fileID)
	}
	return rec, nil
}

func (s *State) live(user, fileID string) (*record, error) {
	rec, err := s.owned(user, fileID)
	if err != nil {
		return nil, err
	}
	if rec.Deleted {
		return nil, fileNotFound(fileID)
	}
	return rec, nil
}

func fileNotFound(fileID string) error {
	return model.Errorf(api.FileNotFound, "el archivo %q no existe", fileID)
}

func sortedFiles(records []*record) []api.File {
	files := make([]api.File, 0, len(records))
	for _, rec := range records {
		files = append(files, rec.file())
	}
	slices.SortFunc(files, func(a, b api.File) int { return strings.Compare(a.FileID, b.FileID) })
	return files
}

func checkUser(user string) error {
	if user == "" {
		return model.Errorf(api.InvalidRequest, "falta el usuario")
	}
	return nil
}
