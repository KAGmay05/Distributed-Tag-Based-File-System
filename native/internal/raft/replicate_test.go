package raft

import (
	"fmt"
	"slices"
	"testing"
)

func logOf(terms ...uint64) []Entry {
	log := make([]Entry, 0, len(terms))
	for i, term := range terms {
		log = append(log, entry(uint64(i+1), term, fmt.Sprintf("L%d", i+1)))
	}
	return log
}

func leaderAt(t *testing.T, term uint64, log ...Entry) (*Node, []Message) {
	t.Helper()
	n := newNode(t, "n1", 1)
	n.log = slices.Clone(log)
	if term > 1 {
		raiseTerm(t, n, term-1)
	}
	ticksUntilMessages(t, n)
	n.Step(voteFor("n2", "n1", term))
	messages := n.Step(voteFor("n3", "n1", term))
	if got := n.Status(); got.Role != Leader || got.Term != term {
		t.Fatalf("Status() = %+v, quería líder en el mandato %d", got, term)
	}
	return n, messages
}

func appendFrom(to string, term, index, logTerm uint64, entries ...Entry) Message {
	return Message{Type: AppendRequest, From: "n1", To: to, Term: term, Index: index, LogTerm: logTerm, Entries: entries}
}

func appendsToAll(term, index, logTerm uint64, entries ...Entry) []Message {
	var messages []Message
	for _, peer := range peersOf("n1") {
		messages = append(messages, appendFrom(peer, term, index, logTerm, entries...))
	}
	return messages
}

func answerFrom(from string, term uint64, granted bool, index uint64) Message {
	return Message{Type: AppendResponse, From: from, To: "n1", Term: term, Granted: granted, Index: index}
}

func checkMessages(t *testing.T, got, want []Message) {
	t.Helper()
	if !sameMessages(got, want) {
		t.Fatalf("mensajes = %+v\nquería     %+v", got, want)
	}
}

func proposeAll(t *testing.T, n *Node, count int) {
	t.Helper()
	for i := 1; i <= count; i++ {
		propose(t, n, fmt.Sprintf("c%d", i))
	}
}

func checkProgress(t *testing.T, n *Node, peer string, next, match uint64) {
	t.Helper()
	if n.next[peer] != next || n.match[peer] != match {
		t.Fatalf("%s: next = %d y match = %d, quería %d y %d", peer, n.next[peer], n.match[peer], next, match)
	}
}

func TestANewLeaderStartsEveryFollowerRightAfterItsLastEntry(t *testing.T) {
	_, messages := leaderAt(t, 2, logOf(1, 1)...)
	checkMessages(t, messages, appendsToAll(2, 2, 1, noop(3, 2)))
}

func TestProposeSendsEverythingTheFollowerStillLacks(t *testing.T) {
	n, _ := leaderAt(t, 1)

	_, messages, _ := n.Propose([]byte("a"))
	checkMessages(t, messages, appendsToAll(1, 0, 0, noop(1, 1), entry(2, 1, "a")))

	_, messages, _ = n.Propose([]byte("b"))
	checkMessages(t, messages, appendsToAll(1, 0, 0, noop(1, 1), entry(2, 1, "a"), entry(3, 1, "b")))
}

func TestAnAnswerMovesOnlyThatFollowerForward(t *testing.T) {
	n, _ := leaderAt(t, 1)
	propose(t, n, "a")
	propose(t, n, "b")

	if replies := n.Step(answerFrom("n2", 1, true, 3)); len(replies) > 0 {
		t.Fatalf("n2 ya lo tenía todo y le envió %+v", replies)
	}
	checkProgress(t, n, "n2", 4, 3)

	_, messages, _ := n.Propose([]byte("c"))
	want := []Message{appendFrom("n2", 1, 3, 1, entry(4, 1, "c"))}
	for _, peer := range []string{"n3", "n4", "n5"} {
		want = append(want, appendFrom(peer, 1, 0, 0, noop(1, 1), entry(2, 1, "a"), entry(3, 1, "b")))
	}
	checkMessages(t, messages, want)

	_, heartbeats := ticksUntilMessages(t, n)
	checkMessages(t, heartbeats, want)
}

func TestAFollowerFarBehindGetsOneBatchAfterAnother(t *testing.T) {
	n, _ := leaderAt(t, 1)
	proposeAll(t, n, 7)
	log := slices.Clone(n.log)

	checkMessages(t, n.Step(answerFrom("n2", 1, true, 3)), []Message{appendFrom("n2", 1, 3, 1, log[3:6]...)})
	checkMessages(t, n.Step(answerFrom("n2", 1, true, 6)), []Message{appendFrom("n2", 1, 6, 1, log[6:8]...)})
	checkMessages(t, n.Step(answerFrom("n2", 1, true, 8)), nil)
	checkProgress(t, n, "n2", 9, 8)
}

func TestARefusalMovesBackToTheHintAndTriesAgainAtOnce(t *testing.T) {
	n, _ := leaderAt(t, 3, logOf(1, 1, 1, 2, 2, 2)...)
	log := slices.Clone(n.log)

	checkMessages(t, n.Step(answerFrom("n2", 3, false, 2)), []Message{appendFrom("n2", 3, 2, 1, log[2:5]...)})
	checkProgress(t, n, "n2", 3, 0)

	checkMessages(t, n.Step(answerFrom("n3", 3, false, 5)), []Message{appendFrom("n3", 3, 5, 2, log[5:7]...)})
	checkMessages(t, n.Step(answerFrom("n3", 3, false, 4)), []Message{appendFrom("n3", 3, 4, 2, log[4:7]...)})
	checkProgress(t, n, "n3", 5, 0)
}

func TestOldOrRepeatedAnswersNeverMoveAFollowerBack(t *testing.T) {
	n, _ := leaderAt(t, 1)
	proposeAll(t, n, 7)
	log := slices.Clone(n.log)
	n.Step(answerFrom("n2", 1, true, 3))
	n.Step(answerFrom("n2", 1, true, 6))
	checkProgress(t, n, "n2", 7, 6)

	for _, late := range []Message{
		answerFrom("n2", 1, true, 6),
		answerFrom("n2", 1, true, 3),
		answerFrom("n2", 1, true, 0),
		answerFrom("n2", 1, false, 2),
	} {
		if replies := n.Step(late); len(replies) > 0 {
			t.Fatalf("la respuesta vieja %+v le hizo enviar %+v", late, replies)
		}
		checkProgress(t, n, "n2", 7, 6)
	}

	_, heartbeats := ticksUntilMessages(t, n)
	if got, want := heartbeats[0], appendFrom("n2", 1, 6, 1, log[6:8]...); !sameMessage(got, want) {
		t.Fatalf("latido a n2 = %+v, quería %+v", got, want)
	}
}

func TestARepeatedRefusalDoesNotMoveBackTwice(t *testing.T) {
	n, _ := leaderAt(t, 3, logOf(1, 1, 1, 2, 2, 2)...)

	if replies := n.Step(answerFrom("n2", 3, false, 4)); len(replies) != 1 {
		t.Fatalf("tras el primer rechazo envió %+v, quería un mensaje", replies)
	}
	if replies := n.Step(answerFrom("n2", 3, false, 4)); len(replies) > 0 {
		t.Fatalf("el rechazo repetido le hizo enviar %+v", replies)
	}
	checkProgress(t, n, "n2", 5, 0)
}

func TestImpossibleOrForeignAnswersChangeNothing(t *testing.T) {
	n, _ := leaderAt(t, 2, logOf(1, 1)...)

	for _, m := range []Message{
		answerFrom("n2", 2, true, 4),
		answerFrom("n2", 2, true, 99),
		answerFrom("n2", 1, true, 2),
		answerFrom("n2", 1, false, 0),
	} {
		if replies := n.Step(m); len(replies) > 0 {
			t.Fatalf("contestó %+v a %+v", replies, m)
		}
		checkProgress(t, n, "n2", 3, 0)
	}
}

func TestANewTermStartsTheProgressOfEveryFollowerAgain(t *testing.T) {
	n, _ := leaderAt(t, 1)
	proposeAll(t, n, 2)
	n.Step(answerFrom("n2", 1, true, 3))
	checkProgress(t, n, "n2", 4, 3)

	n.Step(heartbeat("n3", "n1", 2))
	ticksUntilMessages(t, n)
	n.Step(voteFor("n3", "n1", 3))
	messages := n.Step(voteFor("n4", "n1", 3))
	if got := n.Status(); got.Role != Leader || got.Term != 3 {
		t.Fatalf("Status() = %+v, quería líder en el mandato 3", got)
	}
	checkMessages(t, messages, appendsToAll(3, 3, 1, noop(4, 3)))
	checkProgress(t, n, "n2", 4, 0)

	log := slices.Clone(n.log)
	checkMessages(t, n.Step(answerFrom("n2", 3, false, 0)), []Message{appendFrom("n2", 3, 0, 0, log[:3]...)})
}

func TestBatchesAreCopiesThatDoNotChangeWithTheLog(t *testing.T) {
	n, _ := leaderAt(t, 1)
	propose(t, n, "a")
	_, messages, _ := n.Propose([]byte("b"))
	sent := messages[0]

	n.Step(appendRequest(2, 2, 1, entry(3, 2, "x")))
	checkLog(t, n, noop(1, 1), entry(2, 1, "a"), entry(3, 2, "x"))
	if want := []Entry{noop(1, 1), entry(2, 1, "a"), entry(3, 1, "b")}; !sameEntries(sent.Entries, want) {
		t.Fatalf("el lote ya enviado cambió a %s, quería %s", describe(sent.Entries), describe(want))
	}
}

func exchange(t *testing.T, leader, follower *Node, messages []Message) int {
	t.Helper()
	delivered := 0
	for len(messages) > 0 {
		if delivered > 1000 {
			t.Fatal("el líder y el seguidor no dejan de enviarse mensajes")
		}
		m := messages[0]
		messages = messages[1:]
		for _, n := range []*Node{leader, follower} {
			if m.To == n.config.ID {
				delivered++
				messages = append(messages, n.Step(m)...)
			}
		}
	}
	return delivered
}

func branchOf(leader []Entry, terms ...uint64) []Entry {
	log := make([]Entry, 0, len(terms))
	shared := true
	for i, term := range terms {
		index := uint64(i + 1)
		shared = shared && i < len(leader) && leader[i].Term == term
		command := fmt.Sprintf("X%d", index)
		if shared {
			command = string(leader[i].Command)
		}
		log = append(log, entry(index, term, command))
	}
	return log
}

func TestALeaderRepairsTheFollowersOfFigure7(t *testing.T) {
	leaderTerms := []uint64{1, 1, 1, 4, 4, 5, 5, 6, 6, 6}
	for name, terms := range map[string][]uint64{
		"a": {1, 1, 1, 4, 4, 5, 5, 6, 6},
		"b": {1, 1, 1, 4},
		"c": {1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 6},
		"d": {1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 7, 7},
		"e": {1, 1, 1, 4, 4, 4, 4},
		"f": {1, 1, 1, 2, 2, 2, 3, 3, 3, 3, 3},
	} {
		t.Run(name, func(t *testing.T) {
			leader, messages := leaderAt(t, 8, logOf(leaderTerms...)...)
			follower := followerNamed(t, "n2", 8, branchOf(leader.log, terms...)...)

			steps := exchange(t, leader, follower, messages)
			checkLog(t, follower, leader.log...)
			if got, want := leader.match["n2"], leader.lastIndex(); got != want {
				t.Fatalf("match = %d, quería %d", got, want)
			}
			t.Logf("se arregló con %d mensajes", steps)
		})
	}
}

func deliver(nodes map[string]*Node, queue []Message, away ...string) {
	for len(queue) > 0 {
		m := queue[0]
		queue = queue[1:]
		if !slices.Contains(away, m.To) && !slices.Contains(away, m.From) {
			queue = append(queue, nodes[m.To].Step(m)...)
		}
	}
}

func tickAll(nodes map[string]*Node, away ...string) {
	for _, id := range ids {
		if !slices.Contains(away, id) {
			deliver(nodes, nodes[id].Tick(), away...)
		}
	}
}

func electWithoutLosses(t *testing.T, nodes map[string]*Node, seed uint64) (string, uint64) {
	t.Helper()
	for tick := 1; tick <= 10*electionTicks; tick++ {
		tickAll(nodes)
		if leader, term := agreedLeader(nodes); leader != "" {
			return leader, term
		}
	}
	t.Fatalf("semilla %d: sin líder tras %d ticks", seed, 10*electionTicks)
	return "", 0
}

func TestWithoutLossesEveryFollowerGetsEachCommandAndOneThatWasAwayCatchesUpAtTheNextHeartbeat(t *testing.T) {
	for seed := range uint64(50) {
		nodes := newCluster(t, seed)
		leader, term := electWithoutLosses(t, nodes, seed)
		away := othersThan(leader)[0]
		proposeAt := func(i int, away ...string) {
			_, messages, err := nodes[leader].Propose([]byte(fmt.Sprintf("c%d", i)))
			if err != nil {
				t.Fatalf("semilla %d: Propose en el líder %s: %v", seed, leader, err)
			}
			deliver(nodes, messages, away...)
		}

		for i := 1; i <= 5; i++ {
			proposeAt(i)
		}
		for _, id := range ids {
			checkLog(t, nodes[id], nodes[leader].log...)
		}
		shared := len(nodes[leader].log)

		for i := 6; i <= 30; i++ {
			proposeAt(i, away)
			tickAll(nodes, away)
		}
		if got := len(nodes[away].log); got != shared {
			t.Fatalf("semilla %d: %s estaba fuera y tiene %d entradas, quería %d", seed, away, got, shared)
		}

		for range heartbeatTicks {
			tickAll(nodes)
		}
		for _, id := range ids {
			checkLog(t, nodes[id], nodes[leader].log...)
		}
		if l, tm := agreedLeader(nodes); l != leader || tm != term {
			t.Fatalf("semilla %d: el líder %s del mandato %d cambió a %q del mandato %d", seed, leader, term, l, tm)
		}
	}
}
