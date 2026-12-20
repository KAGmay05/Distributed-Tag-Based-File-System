package raft

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
)

type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	}
	return fmt.Sprintf("Role(%d)", int(r))
}

type Config struct {
	ID             string
	Peers          []string
	HeartbeatTicks int
	ElectionTicks  int
	Rand           *rand.Rand
}

func (c Config) validate() error {
	if c.ID == "" {
		return errors.New("falta el ID del nodo")
	}
	seen := make(map[string]bool, len(c.Peers))
	for _, peer := range c.Peers {
		switch {
		case peer == "":
			return errors.New("hay un compañero sin ID")
		case peer == c.ID:
			return fmt.Errorf("el nodo %q no puede ser compañero de sí mismo", c.ID)
		case seen[peer]:
			return fmt.Errorf("el compañero %q está repetido", peer)
		}
		seen[peer] = true
	}
	if c.HeartbeatTicks < 1 {
		return fmt.Errorf("HeartbeatTicks es %d y tiene que ser al menos 1", c.HeartbeatTicks)
	}
	if c.ElectionTicks <= c.HeartbeatTicks {
		return fmt.Errorf("ElectionTicks (%d) tiene que ser mayor que HeartbeatTicks (%d)", c.ElectionTicks, c.HeartbeatTicks)
	}
	if c.Rand == nil {
		return errors.New("falta Rand")
	}
	return nil
}

type Status struct {
	ID     string
	Role   Role
	Term   uint64
	Leader string
}

type Node struct {
	config   Config
	role     Role
	term     uint64
	votedFor string
	leader   string
	elapsed  int
	timeout  int
}

func NewNode(config Config) (*Node, error) {
	if err := config.validate(); err != nil {
		return nil, err
	}
	config.Peers = slices.Clone(config.Peers)
	n := &Node{config: config, role: Follower}
	n.resetTimer()
	return n, nil
}

func (n *Node) Status() Status {
	return Status{ID: n.config.ID, Role: n.role, Term: n.term, Leader: n.leader}
}

func (n *Node) Tick() []Message {
	n.elapsed++
	if n.elapsed < n.timeout {
		return nil
	}
	return n.campaign()
}

func (n *Node) campaign() []Message {
	n.role = Candidate
	n.term++
	n.votedFor = n.config.ID
	n.leader = ""
	n.resetTimer()
	return n.broadcast(VoteRequest)
}

func (n *Node) resetTimer() {
	n.elapsed = 0
	n.timeout = n.config.ElectionTicks + n.config.Rand.IntN(n.config.ElectionTicks)
}

func (n *Node) broadcast(kind MessageType) []Message {
	messages := make([]Message, 0, len(n.config.Peers))
	for _, peer := range n.config.Peers {
		messages = append(messages, Message{Type: kind, From: n.config.ID, To: peer, Term: n.term})
	}
	return messages
}
