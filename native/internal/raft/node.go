package raft

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
)

var (
	ErrNotLeader    = errors.New("este nodo no es el líder")
	ErrEmptyCommand = errors.New("el comando está vacío")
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
	MaxEntries     int
	Rand           *rand.Rand
	Storage        Storage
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
	if c.MaxEntries < 1 {
		return fmt.Errorf("MaxEntries es %d y tiene que ser al menos 1", c.MaxEntries)
	}
	if c.Rand == nil {
		return errors.New("falta Rand")
	}
	if c.Storage == nil {
		return errors.New("falta Storage")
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
	votes    map[string]bool
	elapsed  int
	timeout  int
	log      []Entry
	next     map[string]uint64
	match    map[string]uint64
	commit   uint64
	applied  uint64
	saved    HardState
	stable   uint64
	err      error
}

func NewNode(config Config) (*Node, error) {
	if err := config.validate(); err != nil {
		return nil, err
	}
	config.Peers = slices.Clone(config.Peers)
	state, log, err := config.Storage.Load()
	if err != nil {
		return nil, fmt.Errorf("no se pudo leer lo guardado: %w", err)
	}
	if err := config.validateSaved(state, log); err != nil {
		return nil, fmt.Errorf("lo guardado no vale: %w", err)
	}
	n := &Node{
		config: config, role: Follower, term: state.Term, votedFor: state.Vote, log: log,
		saved: state, stable: uint64(len(log)),
	}
	n.resetTimer()
	return n, nil
}

func (n *Node) Status() Status {
	return Status{ID: n.config.ID, Role: n.role, Term: n.term, Leader: n.leader}
}

func (n *Node) Err() error {
	return n.err
}

func (n *Node) Tick() []Message {
	if n.err != nil {
		return nil
	}
	return n.persist(n.tick())
}

func (n *Node) tick() []Message {
	n.elapsed++
	if n.role == Leader {
		if n.elapsed < n.config.HeartbeatTicks {
			return nil
		}
		n.elapsed = 0
		return n.replicate()
	}
	if n.elapsed < n.timeout {
		return nil
	}
	return n.campaign()
}

func (n *Node) Propose(command []byte) (Entry, []Message, error) {
	if n.err != nil {
		return Entry{}, nil, n.err
	}
	if len(command) == 0 {
		return Entry{}, nil, ErrEmptyCommand
	}
	if n.role != Leader {
		return Entry{}, nil, ErrNotLeader
	}
	entry := Entry{Index: n.lastIndex() + 1, Term: n.term, Command: command}
	n.log = append(n.log, Entry{Index: entry.Index, Term: entry.Term, Command: bytes.Clone(command)})
	n.advanceCommit()
	messages := n.persist(n.replicate())
	if n.err != nil {
		return Entry{}, nil, n.err
	}
	return entry, messages, nil
}

func (n *Node) Committed() []Entry {
	if n.err != nil || n.applied >= n.commit {
		return nil
	}
	entries := slices.Clone(n.log[n.applied:n.commit])
	n.applied = n.commit
	return entries
}

func (n *Node) Step(m Message) []Message {
	if n.err != nil || !n.accepts(m) {
		return nil
	}
	return n.persist(n.step(m))
}

func (n *Node) step(m Message) []Message {
	if m.Term > n.term {
		n.becomeFollower(m.Term)
	}
	switch m.Type {
	case VoteRequest:
		return []Message{n.answerVote(m)}
	case VoteResponse:
		if n.role == Candidate && m.Term == n.term && m.Granted {
			return n.countVote(m.From)
		}
	case AppendRequest:
		if m.Term < n.term {
			return []Message{n.reply(m, AppendResponse, false)}
		}
		n.follow(m.From)
		return []Message{n.appendEntries(m)}
	case AppendResponse:
		if n.role == Leader && m.Term == n.term {
			return n.progress(m)
		}
	}
	return nil
}

func (n *Node) persist(messages []Message) []Message {
	if state := (HardState{Term: n.term, Vote: n.votedFor}); state != n.saved {
		if err := n.config.Storage.SaveState(state); err != nil {
			n.err = fmt.Errorf("no se pudo guardar el mandato y el voto: %w", err)
			return nil
		}
		n.saved = state
	}
	if n.stable < n.lastIndex() {
		if err := n.config.Storage.SaveLog(n.stable, n.log[n.stable:]); err != nil {
			n.err = fmt.Errorf("no se pudo guardar el log: %w", err)
			return nil
		}
		n.stable = n.lastIndex()
	}
	return messages
}

func (n *Node) accepts(m Message) bool {
	switch m.Type {
	case VoteRequest, VoteResponse, AppendRequest, AppendResponse:
	default:
		return false
	}
	return m.Term > 0 && m.To == n.config.ID && slices.Contains(n.config.Peers, m.From) && wellFormed(m)
}

func wellFormed(m Message) bool {
	switch m.Type {
	case VoteRequest:
		return m.LogTerm < m.Term && (m.Index == 0) == (m.LogTerm == 0)
	case AppendRequest:
		return wellFormedAppend(m)
	}
	return true
}

func wellFormedAppend(m Message) bool {
	if m.LogTerm > m.Term || (m.Index == 0 && m.LogTerm != 0) {
		return false
	}
	previous := m.LogTerm
	for i, e := range m.Entries {
		if e.Index != m.Index+1+uint64(i) || e.Term == 0 || e.Term < previous || e.Term > m.Term {
			return false
		}
		previous = e.Term
	}
	return true
}

func (n *Node) appendEntries(m Message) Message {
	if term, ok := n.termAt(m.Index); !ok || term != m.LogTerm {
		return n.answerAppend(m, false, min(m.Index-1, n.lastIndex()))
	}
	for i, e := range m.Entries {
		if term, ok := n.termAt(e.Index); !ok || term != e.Term {
			n.stable = min(n.stable, e.Index-1)
			n.log = append(n.log[:e.Index-1], m.Entries[i:]...)
			break
		}
	}
	verified := m.Index + uint64(len(m.Entries))
	n.commit = max(n.commit, min(m.Commit, verified))
	return n.answerAppend(m, true, verified)
}

func (n *Node) answerAppend(m Message, granted bool, index uint64) Message {
	answer := n.reply(m, AppendResponse, granted)
	answer.Index = index
	return answer
}

func (n *Node) answerVote(m Message) Message {
	granted := m.Term == n.term && (n.votedFor == "" || n.votedFor == m.From) && n.upToDate(m)
	if granted {
		n.votedFor = m.From
		n.resetTimer()
	}
	return n.reply(m, VoteResponse, granted)
}

func (n *Node) upToDate(m Message) bool {
	last := n.lastTerm()
	return m.LogTerm > last || (m.LogTerm == last && m.Index >= n.lastIndex())
}

func (n *Node) countVote(from string) []Message {
	n.votes[from] = true
	if len(n.votes) < n.majority() {
		return nil
	}
	return n.becomeLeader()
}

func (n *Node) follow(leader string) {
	n.role = Follower
	n.leader = leader
	n.resetTimer()
}

func (n *Node) becomeFollower(term uint64) {
	n.role = Follower
	n.term = term
	n.votedFor = ""
	n.leader = ""
}

func (n *Node) campaign() []Message {
	n.role = Candidate
	n.term++
	n.votedFor = n.config.ID
	n.leader = ""
	n.votes = map[string]bool{n.config.ID: true}
	n.resetTimer()
	if len(n.votes) >= n.majority() {
		return n.becomeLeader()
	}
	return n.requestVotes()
}

func (n *Node) becomeLeader() []Message {
	n.role = Leader
	n.leader = n.config.ID
	n.elapsed = 0
	n.next = make(map[string]uint64, len(n.config.Peers))
	n.match = make(map[string]uint64, len(n.config.Peers))
	for _, peer := range n.config.Peers {
		n.next[peer] = n.lastIndex() + 1
	}
	n.log = append(n.log, Entry{Index: n.lastIndex() + 1, Term: n.term})
	n.advanceCommit()
	return n.replicate()
}

func (n *Node) replicate() []Message {
	messages := make([]Message, 0, len(n.config.Peers))
	for _, peer := range n.config.Peers {
		messages = append(messages, n.appendTo(peer))
	}
	return messages
}

func (n *Node) appendTo(peer string) Message {
	next := n.next[peer]
	previous, _ := n.termAt(next - 1)
	var entries []Entry
	if end := min(n.lastIndex(), next-1+uint64(n.config.MaxEntries)); end >= next {
		entries = slices.Clone(n.log[next-1 : end])
	}
	return Message{
		Type: AppendRequest, From: n.config.ID, To: peer, Term: n.term,
		Index: next - 1, LogTerm: previous, Entries: entries, Commit: n.commit,
	}
}

func (n *Node) progress(m Message) []Message {
	peer := m.From
	next, match := n.next[peer], n.match[peer]
	if m.Granted {
		if m.Index > n.lastIndex() {
			return nil
		}
		n.match[peer] = max(match, m.Index)
		n.next[peer] = max(next, m.Index+1)
	} else {
		n.next[peer] = max(match+1, min(next, m.Index+1))
	}
	if n.match[peer] != match {
		n.advanceCommit()
	}
	moved := n.next[peer] != next || n.match[peer] != match
	if !moved || n.next[peer] > n.lastIndex() {
		return nil
	}
	return []Message{n.appendTo(peer)}
}

func (n *Node) advanceCommit() {
	matches := []uint64{n.lastIndex()}
	for _, peer := range n.config.Peers {
		matches = append(matches, n.match[peer])
	}
	slices.Sort(matches)
	candidate := matches[len(matches)-n.majority()]
	if term, _ := n.termAt(candidate); candidate > n.commit && term == n.term {
		n.commit = candidate
	}
}

func (n *Node) lastIndex() uint64 {
	return uint64(len(n.log))
}

func (n *Node) lastTerm() uint64 {
	term, _ := n.termAt(n.lastIndex())
	return term
}

func (n *Node) termAt(index uint64) (uint64, bool) {
	if index == 0 {
		return 0, true
	}
	if index > n.lastIndex() {
		return 0, false
	}
	return n.log[index-1].Term, true
}

func (n *Node) majority() int {
	return (len(n.config.Peers)+1)/2 + 1
}

func (n *Node) resetTimer() {
	n.elapsed = 0
	n.timeout = n.config.ElectionTicks + n.config.Rand.IntN(n.config.ElectionTicks)
}

func (n *Node) requestVotes() []Message {
	messages := make([]Message, 0, len(n.config.Peers))
	for _, peer := range n.config.Peers {
		messages = append(messages, Message{
			Type: VoteRequest, From: n.config.ID, To: peer, Term: n.term,
			Index: n.lastIndex(), LogTerm: n.lastTerm(),
		})
	}
	return messages
}

func (n *Node) reply(m Message, kind MessageType, granted bool) Message {
	return Message{Type: kind, From: n.config.ID, To: m.From, Term: n.term, Granted: granted}
}
