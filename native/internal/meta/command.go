package meta

import "time"

const (
	OpIntent     = "intent"
	OpCreate     = "create"
	OpAddTags    = "add-tags"
	OpRemoveTags = "remove-tags"
	OpRename     = "rename"
	OpDelete     = "delete"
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
	FileID  string `json:"file_id,omitempty"`
	Version int    `json:"version,omitempty"`
}
