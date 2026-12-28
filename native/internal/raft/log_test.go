package raft

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
)

func entry(index, term uint64, command string) Entry {
	return Entry{Index: index, Term: term, Command: []byte(command)}
}

func noop(index, term uint64) Entry {
	return Entry{Index: index, Term: term}
}

func sameEntries(a, b []Entry) bool {
	return slices.EqualFunc(a, b, func(x, y Entry) bool {
		return x.Index == y.Index && x.Term == y.Term && bytes.Equal(x.Command, y.Command)
	})
}

func describe(entries []Entry) string {
	parts := make([]string, 0, len(entries))
	for _, e := range entries {
		parts = append(parts, fmt.Sprintf("%d/%d %q", e.Index, e.Term, e.Command))
	}
	return "[" + strings.Join(parts, ", ") + "]"
}

func checkLog(t *testing.T, n *Node, want ...Entry) {
	t.Helper()
	if !sameEntries(n.log, want) {
		t.Fatalf("log de %s = %s, quería %s", n.config.ID, describe(n.log), describe(want))
	}
}

func propose(t *testing.T, n *Node, command string) Entry {
	t.Helper()
	e, _, err := n.Propose([]byte(command))
	if err != nil {
		t.Fatalf("Propose(%q): %v", command, err)
	}
	return e
}

func TestOnlyTheLeaderAcceptsCommands(t *testing.T) {
	candidate := newNode(t, "n1", 1)
	becomeCandidate(t, candidate)
	former := newNode(t, "n1", 1)
	becomeLeader(t, former)
	former.Step(heartbeat("n2", "n1", 2))

	for name, n := range map[string]*Node{
		"seguidor":                newNode(t, "n1", 1),
		"candidato":               candidate,
		"líder que dejó de serlo": former,
	} {
		t.Run(name, func(t *testing.T) {
			before := slices.Clone(n.log)
			e, messages, err := n.Propose([]byte("crear"))
			if !errors.Is(err, ErrNotLeader) {
				t.Fatalf("error = %v, quería ErrNotLeader", err)
			}
			if e.Index != 0 || e.Term != 0 || e.Command != nil || len(messages) > 0 {
				t.Fatalf("devolvió %+v y %+v junto con el error", e, messages)
			}
			checkLog(t, n, before...)
		})
	}
}

func TestAnEmptyCommandIsRefusedEvenByTheLeader(t *testing.T) {
	n := newNode(t, "n1", 1)
	becomeLeader(t, n)

	for _, command := range [][]byte{nil, {}} {
		if _, _, err := n.Propose(command); !errors.Is(err, ErrEmptyCommand) {
			t.Fatalf("Propose(%#v): error = %v, quería ErrEmptyCommand", command, err)
		}
	}
	checkLog(t, n, noop(1, 1))
}

func TestTheLeaderAppendsEachCommandAfterTheLastWithItsTerm(t *testing.T) {
	n := newNode(t, "n1", 1)
	becomeLeader(t, n)
	before := n.Status()

	for i, command := range []string{"a", "b"} {
		got := propose(t, n, command)
		if want := entry(uint64(i+2), 1, command); !sameEntries([]Entry{got}, []Entry{want}) {
			t.Fatalf("Propose(%q) = %s, quería %s", command, describe([]Entry{got}), describe([]Entry{want}))
		}
	}
	if got := n.Status(); got != before {
		t.Fatalf("Propose cambió Status() de %+v a %+v", before, got)
	}

	n.Step(heartbeat("n2", "n1", 2))
	checkLog(t, n, noop(1, 1), entry(2, 1, "a"), entry(3, 1, "b"))

	ticksUntilMessages(t, n)
	n.Step(voteFor("n2", "n1", 3))
	n.Step(voteFor("n3", "n1", 3))
	if got := n.Status(); got.Role != Leader || got.Term != 3 {
		t.Fatalf("Status() = %+v, quería líder en el mandato 3", got)
	}
	propose(t, n, "c")
	checkLog(t, n, noop(1, 1), entry(2, 1, "a"), entry(3, 1, "b"), noop(4, 3), entry(5, 3, "c"))
}

func TestChangingACommandAfterProposingItDoesNotChangeTheLog(t *testing.T) {
	n := newNode(t, "n1", 1)
	becomeLeader(t, n)

	command := []byte("crear")
	e, _, err := n.Propose(command)
	if err != nil {
		t.Fatalf("Propose: %v", err)
	}
	command[0] = 'X'
	e.Command[len(e.Command)-1] = 'Z'

	checkLog(t, n, noop(1, 1), entry(2, 1, "crear"))
}

func TestTermAtOnlyKnowsTheEntriesInTheLog(t *testing.T) {
	n := newNode(t, "n1", 1)
	if n.lastIndex() != 0 || n.lastTerm() != 0 {
		t.Fatalf("log vacío: lastIndex() = %d y lastTerm() = %d, quería 0 y 0", n.lastIndex(), n.lastTerm())
	}

	n.log = []Entry{entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 3, "c")}
	for index, want := range map[uint64]struct {
		term uint64
		ok   bool
	}{0: {0, true}, 1: {1, true}, 2: {1, true}, 3: {3, true}, 4: {0, false}, 100: {0, false}} {
		if term, ok := n.termAt(index); term != want.term || ok != want.ok {
			t.Fatalf("termAt(%d) = (%d, %t), quería (%d, %t)", index, term, ok, want.term, want.ok)
		}
	}
	if n.lastIndex() != 3 || n.lastTerm() != 3 {
		t.Fatalf("lastIndex() = %d y lastTerm() = %d, quería 3 y 3", n.lastIndex(), n.lastTerm())
	}
}

func TestMessagesKeepTheirShapeInJSON(t *testing.T) {
	for _, tc := range []struct {
		message Message
		want    string
	}{
		{
			heartbeat("n1", "n2", 1),
			`{"type":"append-request","from":"n1","to":"n2","term":1}`,
		},
		{
			Message{
				Type: AppendRequest, From: "n1", To: "n2", Term: 3, Index: 2, LogTerm: 1,
				Entries: []Entry{entry(3, 3, "crear"), entry(4, 3, "")}, Commit: 2,
			},
			`{"type":"append-request","from":"n1","to":"n2","term":3,"index":2,"log_term":1,` +
				`"entries":[{"index":3,"term":3,"command":"Y3JlYXI="},{"index":4,"term":3}],"commit":2}`,
		},
	} {
		got, err := json.Marshal(tc.message)
		if err != nil {
			t.Fatalf("json.Marshal: %v", err)
		}
		if string(got) != tc.want {
			t.Fatalf("JSON = %s\nquería  %s", got, tc.want)
		}

		var back Message
		if err := json.Unmarshal(got, &back); err != nil {
			t.Fatalf("json.Unmarshal: %v", err)
		}
		m := tc.message
		if back.Type != m.Type || back.From != m.From || back.To != m.To || back.Term != m.Term ||
			back.Granted != m.Granted || back.Index != m.Index || back.LogTerm != m.LogTerm ||
			back.Commit != m.Commit || !sameEntries(back.Entries, m.Entries) {
			t.Fatalf("al volver de JSON quedó %+v, quería %+v", back, m)
		}
	}
}
