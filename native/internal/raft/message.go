package raft

type MessageType string

const (
	VoteRequest    MessageType = "vote-request"
	VoteResponse   MessageType = "vote-response"
	AppendRequest  MessageType = "append-request"
	AppendResponse MessageType = "append-response"
)

type Entry struct {
	Index   uint64 `json:"index"`
	Term    uint64 `json:"term"`
	Command []byte `json:"command,omitempty"`
}

type Message struct {
	Type    MessageType `json:"type"`
	From    string      `json:"from"`
	To      string      `json:"to"`
	Term    uint64      `json:"term"`
	Granted bool        `json:"granted,omitempty"`
	Index   uint64      `json:"index,omitempty"`
	LogTerm uint64      `json:"log_term,omitempty"`
	Entries []Entry     `json:"entries,omitempty"`
	Commit  uint64      `json:"commit,omitempty"`
}
