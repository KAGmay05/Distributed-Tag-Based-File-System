package raft

type MessageType string

const (
	VoteRequest    MessageType = "vote-request"
	VoteResponse   MessageType = "vote-response"
	AppendRequest  MessageType = "append-request"
	AppendResponse MessageType = "append-response"
)

type Message struct {
	Type    MessageType `json:"type"`
	From    string      `json:"from"`
	To      string      `json:"to"`
	Term    uint64      `json:"term"`
	Granted bool        `json:"granted,omitempty"`
}
