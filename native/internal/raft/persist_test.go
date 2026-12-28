package raft

import (
	"errors"
	"fmt"
	"slices"
	"testing"
)

type recordingStorage struct {
	MemoryStorage
	writes    []string
	failState error
	failLog   error
}

func (s *recordingStorage) SaveState(state HardState) error {
	if s.failState != nil {
		return s.failState
	}
	s.writes = append(s.writes, fmt.Sprintf("estado %d %q", state.Term, state.Vote))
	return s.MemoryStorage.SaveState(state)
}

func (s *recordingStorage) SaveLog(keep uint64, entries []Entry) error {
	if s.failLog != nil {
		return s.failLog
	}
	s.writes = append(s.writes, fmt.Sprintf("log %d %s", keep, describe(entries)))
	return s.MemoryStorage.SaveLog(keep, entries)
}

func recording(state HardState, log ...Entry) *recordingStorage {
	return &recordingStorage{MemoryStorage: *savedAs(state, log...)}
}

func checkWrites(t *testing.T, s *recordingStorage, want ...string) {
	t.Helper()
	if !slices.Equal(s.writes, want) {
		t.Fatalf("escrituras = %q, quería %q", s.writes, want)
	}
	s.writes = nil
}

func checkSilent(t *testing.T, n *Node, s *recordingStorage, broken error) {
	t.Helper()
	if !errors.Is(n.Err(), broken) {
		t.Fatalf("Err() = %v, quería uno que envolviera %q", n.Err(), broken)
	}
	s.failState, s.failLog = nil, nil
	for range 3 * electionTicks {
		if messages := n.Tick(); messages != nil {
			t.Fatalf("un nodo que no pudo guardar envió %+v al hacer Tick", messages)
		}
	}
	if replies := n.Step(voteRequest("n2", "n1", 50)); replies != nil {
		t.Fatalf("un nodo que no pudo guardar contestó %+v", replies)
	}
	if _, messages, err := n.Propose([]byte("x")); messages != nil || !errors.Is(err, broken) {
		t.Fatalf("Propose de un nodo que no pudo guardar dio %+v y %v", messages, err)
	}
	checkCommitted(t, n)
	checkWrites(t, s)
}

func TestACandidateSavesItsNewTermAndVoteBeforeAskingForVotes(t *testing.T) {
	s := recording(HardState{})
	n := startFrom(t, s)

	ticksUntilMessages(t, n)
	checkWrites(t, s, `estado 1 "n1"`)
	checkLoad(t, &s.MemoryStorage, HardState{Term: 1, Vote: "n1"})

	ticksUntilMessages(t, n)
	checkWrites(t, s, `estado 2 "n1"`)
}

func TestAGivenVoteIsSavedBeforeAnsweringAndOnlyOnce(t *testing.T) {
	s := recording(HardState{})
	n := startFrom(t, s)

	if !grantedBy(t, n, voteRequest("n2", "n1", 1)) {
		t.Fatalf("no dio el voto a n2")
	}
	checkWrites(t, s, `estado 1 "n2"`)

	grantedBy(t, n, voteRequest("n2", "n1", 1))
	grantedBy(t, n, voteRequest("n3", "n1", 1))
	checkWrites(t, s)
}

func TestAHigherTermIsSavedWithoutAVote(t *testing.T) {
	s := recording(HardState{Term: 2, Vote: "n3"})
	n := startFrom(t, s)

	raiseTerm(t, n, 4)
	checkWrites(t, s, `estado 4 ""`)
}

func TestANodeDoesNotWriteAgainWhatItLoaded(t *testing.T) {
	s := recording(HardState{Term: 3, Vote: "n2"}, entry(1, 1, "a"), entry(2, 3, "b"))
	n := startFrom(t, s)

	checkAnswer(t, n.Step(appendRequest(3, 2, 3)), appendAnswer(3, true, 2))
	for range electionTicks - 1 {
		n.Tick()
	}
	checkWrites(t, s)
}

func TestAcceptedEntriesAreSavedBeforeAnsweringAndOnlyTheNewOnes(t *testing.T) {
	s := recording(HardState{})
	n := startFrom(t, s)

	checkAnswer(t, n.Step(appendRequest(1, 0, 0, entry(1, 1, "a"), entry(2, 1, "b"))), appendAnswer(1, true, 2))
	checkWrites(t, s, `estado 1 ""`, `log 0 [1/1 "a", 2/1 "b"]`)

	n.Step(appendRequest(1, 2, 1, entry(3, 1, "c")))
	checkWrites(t, s, `log 2 [3/1 "c"]`)

	n.Step(appendRequest(1, 0, 0, entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 1, "c")))
	n.Step(appendRequest(1, 3, 1))
	n.Step(appendRequest(1, 7, 1, entry(8, 1, "h")))
	checkWrites(t, s)
	checkLoad(t, &s.MemoryStorage, HardState{Term: 1}, entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 1, "c"))
}

func TestACutInTheLogIsAlsoMadeInTheStorage(t *testing.T) {
	cases := []struct {
		name    string
		entries []Entry
		want    string
	}{
		{"queda más corto", []Entry{entry(2, 2, "x")}, `log 1 [2/2 "x"]`},
		{"queda igual de largo", []Entry{entry(2, 2, "x"), entry(3, 2, "y")}, `log 1 [2/2 "x", 3/2 "y"]`},
		{"queda más largo", []Entry{entry(2, 2, "x"), entry(3, 2, "y"), entry(4, 2, "z")}, `log 1 [2/2 "x", 3/2 "y", 4/2 "z"]`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := recording(HardState{Term: 1}, entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 1, "c"))
			n := startFrom(t, s)

			n.Step(appendRequest(2, 1, 1, tc.entries...))
			checkWrites(t, s, `estado 2 ""`, tc.want)
			checkLoad(t, &s.MemoryStorage, HardState{Term: 2}, append([]Entry{entry(1, 1, "a")}, tc.entries...)...)
		})
	}
}

func TestTheLeaderSavesItsNoopAndEachCommandButNotTheCommit(t *testing.T) {
	s := recording(HardState{})
	n := startFrom(t, s)

	becomeLeader(t, n)
	checkWrites(t, s, `estado 1 "n1"`, `log 0 [1/1 ""]`)

	propose(t, n, "a")
	checkWrites(t, s, `log 1 [2/1 "a"]`)

	for range 3 * heartbeatTicks {
		n.Tick()
	}
	n.Step(answerFrom("n2", 1, true, 2))
	n.Step(answerFrom("n3", 1, true, 2))
	checkCommit(t, n, 2)
	checkWrites(t, s)
}

func TestIfTheTermCannotBeSavedACandidateAsksNobody(t *testing.T) {
	broken := errors.New("disco lleno")
	s := recording(HardState{})
	s.failState = broken
	n := startFrom(t, s)

	for range 2 * electionTicks {
		if messages := n.Tick(); messages != nil {
			t.Fatalf("pidió el voto sin haber guardado su mandato: %+v", messages)
		}
	}
	checkSilent(t, n, s, broken)
}

func TestIfTheLogCannotBeSavedAFollowerDoesNotAcknowledgeIt(t *testing.T) {
	broken := errors.New("disco lleno")
	s := recording(HardState{Term: 1})
	s.failLog = broken
	n := startFrom(t, s)

	if replies := n.Step(appendRequest(2, 0, 0, entry(1, 2, "a"))); replies != nil {
		t.Fatalf("contestó %+v sin haber guardado la entrada", replies)
	}
	checkWrites(t, s, `estado 2 ""`)
	checkSilent(t, n, s, broken)
}

func TestIfAVoteCannotBeSavedItIsNotGiven(t *testing.T) {
	broken := errors.New("disco lleno")
	s := recording(HardState{})
	s.failState = broken
	n := startFrom(t, s)

	if replies := n.Step(voteRequest("n2", "n1", 1)); replies != nil {
		t.Fatalf("contestó %+v sin haber guardado el voto", replies)
	}
	checkSilent(t, n, s, broken)
}

func TestALoneLeaderDoesNotHandOverACommandItCouldNotSave(t *testing.T) {
	broken := errors.New("disco lleno")
	s := recording(HardState{})
	config := configFor("solo", 1)
	config.Peers = nil
	config.Storage = s
	n, err := NewNode(config)
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	for range 2 * electionTicks {
		n.Tick()
	}
	checkCommitted(t, n, noop(1, 1))

	s.failLog = broken
	if e, messages, err := n.Propose([]byte("a")); !errors.Is(err, broken) || messages != nil || e.Index != 0 {
		t.Fatalf("Propose sin poder guardar dio %+v, %+v y %v", e, messages, err)
	}
	checkCommitted(t, n)
	if got := n.Err(); !errors.Is(got, broken) {
		t.Fatalf("Err() = %v, quería uno que envolviera %q", got, broken)
	}
}

func restartFrom(t *testing.T, n *Node, seed uint64) *Node {
	t.Helper()
	config := configFor(n.config.ID, seed)
	config.Storage = n.config.Storage
	restarted, err := NewNode(config)
	if err != nil {
		t.Fatalf("NewNode al reiniciar: %v", err)
	}
	return restarted
}

func TestANodeRestartedFromItsStorageKeepsItsVoteAndItsLog(t *testing.T) {
	n := newNode(t, "n1", 1)
	grantedBy(t, n, voteRequest("n2", "n1", 1))

	n = restartFrom(t, n, 2)
	if grantedBy(t, n, voteRequest("n3", "n1", 1)) {
		t.Fatalf("después de reiniciar votó por n3 en el mandato en que ya votó por n2")
	}

	n.Step(appendRequest(1, 0, 0, entry(1, 1, "a"), entry(2, 1, "b")))
	n = restartFrom(t, n, 3)
	checkLog(t, n, entry(1, 1, "a"), entry(2, 1, "b"))
	if grantedBy(t, n, voteRequestWithLog("n3", "n1", 2, 1, 1)) {
		t.Fatalf("después de reiniciar votó por un candidato al que le falta la entrada 2")
	}
}
