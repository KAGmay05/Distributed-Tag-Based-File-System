package raft

import (
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

func followerWith(t *testing.T, term uint64, log ...Entry) *Node {
	t.Helper()
	return followerNamed(t, "n1", term, log...)
}

func followerNamed(t *testing.T, id string, term uint64, log ...Entry) *Node {
	t.Helper()
	n := newNode(t, id, 1)
	raiseTerm(t, n, term)
	n.log = slices.Clone(log)
	return n
}

func appendRequest(term, index, logTerm uint64, entries ...Entry) Message {
	return Message{Type: AppendRequest, From: "n2", To: "n1", Term: term, Index: index, LogTerm: logTerm, Entries: entries}
}

func appendAnswer(term uint64, granted bool, index uint64) Message {
	return Message{Type: AppendResponse, From: "n1", To: "n2", Term: term, Granted: granted, Index: index}
}

func checkAnswer(t *testing.T, replies []Message, want Message) {
	t.Helper()
	if got := onlyReply(t, replies); !sameMessage(got, want) {
		t.Fatalf("respuesta = %+v, quería %+v", got, want)
	}
}

func TestAnEmptyLogAcceptsEntriesFromTheStart(t *testing.T) {
	n := newNode(t, "n1", 1)

	replies := n.Step(appendRequest(1, 0, 0, entry(1, 1, "a"), entry(2, 1, "b")))
	checkAnswer(t, replies, appendAnswer(1, true, 2))
	checkLog(t, n, entry(1, 1, "a"), entry(2, 1, "b"))
	if got, want := n.Status(), (Status{ID: "n1", Role: Follower, Term: 1, Leader: "n2"}); got != want {
		t.Fatalf("Status() = %+v, quería %+v", got, want)
	}
}

func TestAHeartbeatIsAcceptedUpToTheEntryItPointsAt(t *testing.T) {
	n := followerWith(t, 2, entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 2, "c"))

	checkAnswer(t, n.Step(appendRequest(2, 2, 1)), appendAnswer(2, true, 2))
	checkLog(t, n, entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 2, "c"))
}

func TestAGapIsRefusedWithTheEndOfTheLogAsAHint(t *testing.T) {
	n := followerWith(t, 2, entry(1, 1, "a"), entry(2, 1, "b"))

	checkAnswer(t, n.Step(appendRequest(2, 5, 2, entry(6, 2, "f"))), appendAnswer(2, false, 2))
	checkLog(t, n, entry(1, 1, "a"), entry(2, 1, "b"))
	if got := n.Status(); got.Leader != "n2" {
		t.Fatalf("Status() = %+v, quería seguir a n2 aunque rechazó sus entradas", got)
	}
}

func TestADifferentTermBeforeTheNewEntriesIsRefusedWithTheEntryBeforeAsAHint(t *testing.T) {
	n := followerWith(t, 3, entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 1, "c"))

	checkAnswer(t, n.Step(appendRequest(3, 3, 2, entry(4, 3, "d"))), appendAnswer(3, false, 2))
	checkLog(t, n, entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 1, "c"))
}

func TestRefusedRequestsStillKeepAFollowerFromCampaigning(t *testing.T) {
	n := followerWith(t, 2)
	for tick := 1; tick <= 500; tick++ {
		if tick%(electionTicks-1) == 0 {
			if onlyReply(t, n.Step(appendRequest(2, 9, 2))).Granted {
				t.Fatal("aceptó entradas que no podía tener")
			}
		}
		if messages := n.Tick(); len(messages) > 0 {
			t.Fatalf("tick %d: mientras el líder le arreglaba el log se presentó y envió %+v", tick, messages)
		}
	}
}

func TestAConflictingEndIsReplacedByTheLeaders(t *testing.T) {
	n := followerWith(t, 3, entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 2, "x"), entry(4, 2, "y"))

	checkAnswer(t, n.Step(appendRequest(3, 2, 1, entry(3, 3, "c"))), appendAnswer(3, true, 3))
	checkLog(t, n, entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 3, "c"))
}

func TestEntriesItAlreadyHasAreKeptAndOnlyTheNewOnesAdded(t *testing.T) {
	n := followerWith(t, 1, entry(1, 1, "a"), entry(2, 1, "b"))

	replies := n.Step(appendRequest(1, 0, 0, entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 1, "c")))
	checkAnswer(t, replies, appendAnswer(1, true, 3))
	checkLog(t, n, entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 1, "c"))
}

func TestALateShorterRequestDoesNotCutNewerEntries(t *testing.T) {
	n := newNode(t, "n1", 1)
	late := appendRequest(1, 0, 0, entry(1, 1, "a"))
	n.Step(appendRequest(1, 0, 0, entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 1, "c")))

	checkAnswer(t, n.Step(late), appendAnswer(1, true, 1))
	checkLog(t, n, entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 1, "c"))
}

func TestAnOlderRequestWithEntriesChangesNothing(t *testing.T) {
	n := followerWith(t, 3, entry(1, 1, "a"))
	before := n.Status()

	checkAnswer(t, n.Step(appendRequest(2, 1, 1, entry(2, 2, "x"))), appendAnswer(3, false, 0))
	checkLog(t, n, entry(1, 1, "a"))
	if got := n.Status(); got != before {
		t.Fatalf("Status() = %+v, quería %+v", got, before)
	}
}

func TestBadlyFormedRequestsAreIgnored(t *testing.T) {
	for name, m := range map[string]Message{
		"la primera no va después de la anterior":     appendRequest(5, 2, 1, entry(4, 5, "x")),
		"la primera repite la anterior":               appendRequest(5, 2, 1, entry(2, 5, "x")),
		"un hueco entre entradas":                     appendRequest(5, 2, 1, entry(3, 5, "x"), entry(5, 5, "y")),
		"una entrada de un mandato mayor":             appendRequest(5, 2, 1, entry(3, 6, "x")),
		"una entrada del mandato 0":                   appendRequest(5, 0, 0, entry(1, 0, "x")),
		"mandatos que bajan":                          appendRequest(5, 2, 1, entry(3, 4, "x"), entry(4, 3, "y")),
		"una entrada más vieja que la anterior":       appendRequest(5, 2, 3, entry(3, 2, "x")),
		"la anterior de un mandato mayor":             appendRequest(5, 2, 6),
		"la entrada 0 con un mandato distinto de 0":   appendRequest(5, 0, 1),
		"la entrada 0 con mandato y entradas válidas": appendRequest(5, 0, 1, entry(1, 1, "x")),
	} {
		t.Run(name, func(t *testing.T) {
			n := followerWith(t, 1, entry(1, 1, "a"), entry(2, 1, "b"))
			before := n.Status()

			if replies := n.Step(m); len(replies) > 0 {
				t.Fatalf("contestó %+v", replies)
			}
			checkLog(t, n, entry(1, 1, "a"), entry(2, 1, "b"))
			if got := n.Status(); got != before {
				t.Fatalf("Status() = %+v, quería %+v", got, before)
			}
		})
	}
}

func TestAnIndexFarBeyondTheLogIsRefusedWithoutBreakingAnything(t *testing.T) {
	for name, m := range map[string]Message{
		"sin entradas":                     appendRequest(1, math.MaxUint64, 1),
		"con una entrada que da la vuelta": appendRequest(1, math.MaxUint64, 1, Entry{Index: 0, Term: 1, Command: []byte("x")}),
	} {
		t.Run(name, func(t *testing.T) {
			n := followerWith(t, 1, entry(1, 1, "a"), entry(2, 1, "b"))

			checkAnswer(t, n.Step(m), appendAnswer(1, false, 2))
			checkLog(t, n, entry(1, 1, "a"), entry(2, 1, "b"))
		})
	}
}

func termIn(log []Entry, index uint64) (uint64, bool) {
	if index == 0 {
		return 0, true
	}
	if index > uint64(len(log)) {
		return 0, false
	}
	return log[index-1].Term, true
}

func leaderLog(random *rand.Rand) []Entry {
	var log []Entry
	term := uint64(1)
	length := 1 + random.IntN(12)
	for i := 1; i <= length; i++ {
		if term < 5 && random.IntN(3) == 0 {
			term += 2
		}
		log = append(log, entry(uint64(i), term, fmt.Sprintf("L%d", i)))
	}
	return log
}

func divergentLog(random *rand.Rand, shared []Entry) []Entry {
	log := slices.Clone(shared)
	last, _ := termIn(shared, uint64(len(shared)))
	term := last + 1
	if term%2 == 1 {
		term++
	}
	for range random.IntN(6) {
		index := uint64(len(log) + 1)
		log = append(log, entry(index, term, fmt.Sprintf("F%d", index)))
		if term < 6 && random.IntN(3) == 0 {
			term += 2
		}
	}
	return log
}

func TestRandomRequestsLeaveTheFollowerAgreeingWithTheLeaderUpToTheAnsweredIndex(t *testing.T) {
	const term = 7
	kept, grown, replaced, refused := 0, 0, 0, 0

	for seed := range uint64(300) {
		random := rand.New(rand.NewPCG(seed, 3))
		leader := leaderLog(random)
		n := followerWith(t, term, divergentLog(random, leader[:random.IntN(len(leader)+1)])...)

		for step := range 60 {
			index := uint64(random.IntN(len(leader) + 1))
			end := index + uint64(random.IntN(len(leader)-int(index)+1))
			logTerm, _ := termIn(leader, index)
			before := slices.Clone(n.log)

			got := onlyReply(t, n.Step(appendRequest(term, index, logTerm, leader[index:end]...)))
			has, ok := termIn(before, index)
			if matches := ok && has == logTerm; got.Granted != matches {
				t.Fatalf("semilla %d, paso %d: con el log %s y la anterior %d/%d contestó Granted = %t",
					seed, step, describe(before), index, logTerm, got.Granted)
			}
			if !got.Granted {
				refused++
				if want := min(index-1, uint64(len(before))); got.Index != want {
					t.Fatalf("semilla %d, paso %d: pista %d, quería %d", seed, step, got.Index, want)
				}
				if !sameEntries(n.log, before) {
					t.Fatalf("semilla %d, paso %d: al rechazar cambió el log de %s a %s", seed, step, describe(before), describe(n.log))
				}
				continue
			}

			if got.Index != end {
				t.Fatalf("semilla %d, paso %d: contestó hasta %d, quería %d", seed, step, got.Index, end)
			}
			if uint64(len(n.log)) < end || !sameEntries(n.log[:end], leader[:end]) {
				t.Fatalf("semilla %d, paso %d: el log %s no coincide con el del líder %s hasta %d",
					seed, step, describe(n.log), describe(leader), end)
			}
			switch {
			case uint64(len(before)) >= end && sameEntries(before[:end], leader[:end]):
				kept++
				if !sameEntries(n.log, before) {
					t.Fatalf("semilla %d, paso %d: ya tenía todo y cortó %s a %s", seed, step, describe(before), describe(n.log))
				}
			case uint64(len(before)) <= end && sameEntries(before, leader[:len(before)]):
				grown++
				if !sameEntries(n.log, leader[:end]) {
					t.Fatalf("semilla %d, paso %d: de %s quedó %s, quería %s", seed, step, describe(before), describe(n.log), describe(leader[:end]))
				}
			default:
				replaced++
				if !sameEntries(n.log, leader[:end]) {
					t.Fatalf("semilla %d, paso %d: tras el conflicto quedó %s, quería %s", seed, step, describe(n.log), describe(leader[:end]))
				}
			}
		}

		n.Step(appendRequest(term, 0, 0, leader...))
		if !sameEntries(n.log[:len(leader)], leader) {
			t.Fatalf("semilla %d: con el log entero del líder quedó %s, quería %s", seed, describe(n.log), describe(leader))
		}
	}
	if kept == 0 || grown == 0 || replaced == 0 || refused == 0 {
		t.Fatalf("la prueba no sirve: %d sin cambios, %d alargados, %d corregidos y %d rechazos", kept, grown, replaced, refused)
	}
	t.Logf("%d sin cambios, %d alargados, %d corregidos y %d rechazos", kept, grown, replaced, refused)
}
