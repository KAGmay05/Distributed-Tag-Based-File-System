package meta

import (
	"maps"
	"time"
)

const (
	OpIntent            = "intent"
	OpCreate            = "create"
	OpAddTags           = "add-tags"
	OpRemoveTags        = "remove-tags"
	OpRename            = "rename"
	OpDelete            = "delete"
	OpDeleteByQuery     = "delete-by-query"
	OpAddTagsByQuery    = "add-tags-by-query"
	OpRemoveTagsByQuery = "remove-tags-by-query"
	OpRead              = "read"
)

type Command struct {
	Op          string    `json:"op"`
	User        string    `json:"user,omitempty"`
	RequestID   string    `json:"request_id,omitempty"`
	Time        time.Time `json:"time"`
	FileID      string    `json:"file_id,omitempty"`
	Name        string    `json:"name,omitempty"`
	Tags        []string  `json:"tags,omitempty"`
	ContentHash string    `json:"content_hash,omitempty"`
	Query       string    `json:"query,omitempty"`
}

type Result struct {
	FileID  string         `json:"file_id,omitempty"`
	Version int            `json:"version,omitempty"`
	Done    map[string]int `json:"done,omitzero"`
}

func (r Result) clone() Result {
	r.Done = maps.Clone(r.Done)
	return r
}
