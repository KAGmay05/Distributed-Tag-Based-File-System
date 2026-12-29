package raft

import (
	"errors"
	"strings"
	"testing"
)

func savedAs(state HardState, log ...Entry) *MemoryStorage {
	return &MemoryStorage{state: state, log: log}
}

func nodeFrom(storage Storage) (*Node, error) {
	config := configFor("n1", 1)
	config.Storage = storage
	return NewNode(config)
}

func startFrom(t *testing.T, storage Storage) *Node {
	t.Helper()
	n, err := nodeFrom(storage)
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	return n
}

func checkLoad(t *testing.T, s *MemoryStorage, state HardState, log ...Entry) {
	t.Helper()
	gotState, gotLog, err := s.Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if gotState != state || !sameEntries(gotLog, log) {
		t.Fatalf("Load() = %+v %s, quería %+v %s", gotState, describe(gotLog), state, describe(log))
	}
}

func saveLog(t *testing.T, s *MemoryStorage, keep uint64, entries ...Entry) {
	t.Helper()
	if err := s.SaveLog(keep, entries); err != nil {
		t.Fatalf("SaveLog(%d, %s): %v", keep, describe(entries), err)
	}
}

func TestAnEmptyMemoryStorageLoadsNothing(t *testing.T) {
	checkLoad(t, &MemoryStorage{}, HardState{})
}

func TestTheMemoryStorageGivesBackTheLastSavedState(t *testing.T) {
	s := &MemoryStorage{}
	for _, state := range []HardState{{Term: 1, Vote: "n1"}, {Term: 2}, {Term: 2, Vote: "n3"}} {
		if err := s.SaveState(state); err != nil {
			t.Fatalf("SaveState(%+v): %v", state, err)
		}
		checkLoad(t, s, state)
	}
}

func TestSaveLogKeepsTheFirstEntriesAndAddsTheNewOnesAfter(t *testing.T) {
	s := &MemoryStorage{}
	saveLog(t, s, 0, entry(1, 1, "a"), entry(2, 1, "b"))
	checkLoad(t, s, HardState{}, entry(1, 1, "a"), entry(2, 1, "b"))

	saveLog(t, s, 2, entry(3, 2, "c"))
	checkLoad(t, s, HardState{}, entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 2, "c"))

	saveLog(t, s, 1, entry(2, 3, "x"))
	checkLoad(t, s, HardState{}, entry(1, 1, "a"), entry(2, 3, "x"))

	saveLog(t, s, 2)
	checkLoad(t, s, HardState{}, entry(1, 1, "a"), entry(2, 3, "x"))

	saveLog(t, s, 0)
	checkLoad(t, s, HardState{})
}

func TestSaveLogRefusesToLeaveAHoleAndChangesNothing(t *testing.T) {
	cases := []struct {
		name    string
		keep    uint64
		entries []Entry
	}{
		{"conservar más de las que hay", 3, nil},
		{"conservar más y añadir", 3, []Entry{entry(4, 2, "d")}},
		{"la primera nueva no va justo detrás", 1, []Entry{entry(3, 2, "c")}},
		{"la primera nueva repite la última conservada", 2, []Entry{entry(2, 2, "c")}},
		{"hueco entre las nuevas", 2, []Entry{entry(3, 2, "c"), entry(5, 2, "e")}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := savedAs(HardState{Term: 1}, entry(1, 1, "a"), entry(2, 1, "b"))
			if err := s.SaveLog(tc.keep, tc.entries); err == nil {
				t.Fatalf("SaveLog(%d, %s) no dio error", tc.keep, describe(tc.entries))
			}
			checkLoad(t, s, HardState{Term: 1}, entry(1, 1, "a"), entry(2, 1, "b"))
		})
	}
}

func TestTheMemoryStorageSharesNoMemoryWithWhoUsesIt(t *testing.T) {
	s := &MemoryStorage{}
	saved := []Entry{entry(1, 1, "a"), entry(2, 1, "b")}
	saveLog(t, s, 0, saved...)
	saved[0].Command[0] = 'X'
	saved[1] = entry(2, 9, "Y")

	_, loaded, _ := s.Load()
	loaded[0].Command[0] = 'Z'
	loaded[1].Term = 7

	checkLoad(t, s, HardState{}, entry(1, 1, "a"), entry(2, 1, "b"))
}

func TestANewNodeStartsFromWhatWasSaved(t *testing.T) {
	n := startFrom(t, savedAs(HardState{Term: 3, Vote: "n2"}, entry(1, 1, "a"), entry(2, 3, "b")))

	if got, want := n.Status(), (Status{ID: "n1", Role: Follower, Term: 3}); got != want {
		t.Fatalf("Status() = %+v, quería %+v", got, want)
	}
	if n.votedFor != "n2" {
		t.Fatalf("votedFor = %q, quería n2", n.votedFor)
	}
	checkLog(t, n, entry(1, 1, "a"), entry(2, 3, "b"))
	checkCommitted(t, n)
}

func TestANodeThatRemembersItsVoteDoesNotVoteForAnotherInThatTerm(t *testing.T) {
	n := startFrom(t, savedAs(HardState{Term: 3, Vote: "n2"}))

	if grantedBy(t, n, voteRequest("n3", "n1", 3)) {
		t.Fatalf("votó por n3 en el mandato 3 después de haber votado por n2")
	}
	if !grantedBy(t, n, voteRequest("n2", "n1", 3)) {
		t.Fatalf("no repitió el voto a n2 en el mandato 3")
	}
	if !grantedBy(t, n, voteRequest("n3", "n1", 4)) {
		t.Fatalf("no votó por n3 en el mandato 4")
	}
}

func TestANodeThatRemembersItsLogRefusesACandidateWithAShorterOne(t *testing.T) {
	n := startFrom(t, savedAs(HardState{Term: 2}, entry(1, 1, "a"), entry(2, 2, "b")))

	if grantedBy(t, n, voteRequestWithLog("n2", "n1", 3, 1, 1)) {
		t.Fatalf("votó por un candidato al que le falta la entrada 2")
	}
	if !grantedBy(t, n, voteRequestWithLog("n3", "n1", 3, 2, 2)) {
		t.Fatalf("no votó por un candidato con el mismo log")
	}
}

func TestACandidateCampaignsFromItsSavedTermAndLog(t *testing.T) {
	n := startFrom(t, savedAs(HardState{Term: 4, Vote: "n1"}, entry(1, 1, "a"), entry(2, 3, "b")))

	_, messages := ticksUntilMessages(t, n)
	var want []Message
	for _, peer := range peersOf("n1") {
		want = append(want, voteRequestWithLog("n1", peer, 5, 2, 3))
	}
	checkMessages(t, messages, want)
}

func TestWhatWasSavedIsCheckedBeforeStarting(t *testing.T) {
	cases := []struct {
		name  string
		saved *MemoryStorage
		want  string
	}{
		{"voto para alguien de fuera", savedAs(HardState{Term: 2, Vote: "n9"}), "n9"},
		{"voto en el mandato 0", savedAs(HardState{Vote: "n2"}), "mandato 0"},
		{"el log no empieza en 1", savedAs(HardState{Term: 1}, entry(2, 1, "b")), "lugar de la 1"},
		{"hueco en el log", savedAs(HardState{Term: 1}, entry(1, 1, "a"), entry(3, 1, "c")), "lugar de la 2"},
		{"entrada repetida", savedAs(HardState{Term: 1}, entry(1, 1, "a"), entry(1, 1, "a")), "lugar de la 2"},
		{"entrada del mandato 0", savedAs(HardState{Term: 1}, entry(1, 0, "a")), "mandato 0"},
		{"mandatos que bajan", savedAs(HardState{Term: 3}, entry(1, 3, "a"), entry(2, 2, "b")), "menor"},
		{"entrada de un mandato futuro", savedAs(HardState{Term: 2}, entry(1, 1, "a"), entry(2, 3, "b")), "mayor"},
		{"log sin mandato guardado", savedAs(HardState{}, entry(1, 1, "a")), "mayor"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			n, err := nodeFrom(tc.saved)
			if err == nil {
				t.Fatalf("NewNode aceptó lo guardado")
			}
			if n != nil {
				t.Fatalf("NewNode devolvió un nodo junto con el error %v", err)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q, quería que dijera %q", err, tc.want)
			}
		})
	}
}

func TestValidSavedStatesAreAccepted(t *testing.T) {
	cases := []struct {
		name  string
		saved *MemoryStorage
	}{
		{"nada", savedAs(HardState{})},
		{"mandato sin voto ni log", savedAs(HardState{Term: 5})},
		{"voto por sí mismo", savedAs(HardState{Term: 1, Vote: "n1"})},
		{"voto por un compañero", savedAs(HardState{Term: 1, Vote: "n5"})},
		{"entradas vacías y mandatos repetidos", savedAs(HardState{Term: 2}, noop(1, 1), entry(2, 1, "a"), noop(3, 2))},
		{"log de mandatos anteriores", savedAs(HardState{Term: 7, Vote: "n3"}, entry(1, 2, "a"), entry(2, 4, "b"))},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			startFrom(t, tc.saved)
		})
	}
}

type unreadableStorage struct {
	MemoryStorage
	err error
}

func (s *unreadableStorage) Load() (HardState, []Entry, error) {
	return HardState{}, nil, s.err
}

func TestANodeDoesNotStartIfWhatWasSavedCannotBeRead(t *testing.T) {
	broken := errors.New("disco roto")
	n, err := nodeFrom(&unreadableStorage{err: broken})
	if !errors.Is(err, broken) {
		t.Fatalf("NewNode dio el error %v, quería uno que envolviera %q", err, broken)
	}
	if n != nil {
		t.Fatalf("NewNode devolvió un nodo junto con el error %v", err)
	}
}
