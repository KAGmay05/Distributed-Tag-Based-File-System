package raft

import (
	"slices"
	"testing"
)

func voteRequestWithLog(from, to string, term, index, logTerm uint64) Message {
	return Message{Type: VoteRequest, From: from, To: to, Term: term, Index: index, LogTerm: logTerm}
}

func leaderAmong(nodes map[string]*Node, alive []string) (string, uint64) {
	leader, term := "", uint64(0)
	for _, id := range alive {
		if s := nodes[id].Status(); s.Role == Leader {
			if leader != "" {
				return "", 0
			}
			leader, term = id, s.Term
		}
	}
	for _, id := range alive {
		if s := nodes[id].Status(); leader == "" || s.Term != term || s.Leader != leader {
			return "", 0
		}
	}
	return leader, term
}

func TestAVoteRequestCarriesTheLastEntryOfTheCandidate(t *testing.T) {
	n := followerWith(t, 3, entry(1, 1, "a"), entry(2, 3, "b"))

	_, messages := ticksUntilMessages(t, n)
	var want []Message
	for _, peer := range peersOf("n1") {
		want = append(want, voteRequestWithLog("n1", peer, 4, 2, 3))
	}
	checkMessages(t, messages, want)
}

func TestAVoteGoesOnlyToACandidateWhoseLogIsAtLeastAsUpToDate(t *testing.T) {
	log := []Entry{entry(1, 1, "a"), entry(2, 2, "b"), entry(3, 2, "c")}
	for _, tc := range []struct {
		name           string
		index, logTerm uint64
		granted        bool
	}{
		{"igual", 3, 2, true},
		{"más largo, del mismo mandato", 4, 2, true},
		{"más corto, del mismo mandato", 2, 2, false},
		{"más corto, pero de un mandato mayor", 1, 3, true},
		{"más largo, pero de un mandato menor", 5, 1, false},
		{"vacío", 0, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := followerWith(t, 2, log...)
			got := onlyReply(t, n.Step(voteRequestWithLog("n2", "n1", 5, tc.index, tc.logTerm)))
			if got.Granted != tc.granted || got.Term != 5 {
				t.Fatalf("respuesta = %+v, quería Granted = %t en el mandato 5", got, tc.granted)
			}
		})
	}
}

func TestARefusalBecauseOfTheLogDoesNotSpendTheVote(t *testing.T) {
	n := followerWith(t, 2, entry(1, 1, "a"), entry(2, 2, "b"))

	if grantedBy(t, n, voteRequestWithLog("n2", "n1", 3, 1, 1)) {
		t.Fatal("votó por un candidato con el log atrasado")
	}
	if !grantedBy(t, n, voteRequestWithLog("n3", "n1", 3, 2, 2)) {
		t.Fatal("el rechazo por el log gastó el voto del mandato 3")
	}
}

func TestARefusalBecauseOfTheLogDoesNotRestartTheTimeout(t *testing.T) {
	for seed := range uint64(50) {
		n := newNode(t, "n1", seed)
		raiseTerm(t, n, 2)
		n.log = []Entry{entry(1, 1, "a"), entry(2, 2, "b")}
		for range n.timeout - 1 {
			n.Tick()
		}

		if grantedBy(t, n, voteRequestWithLog("n2", "n1", 3, 1, 1)) {
			t.Fatalf("semilla %d: votó por un candidato con el log atrasado", seed)
		}
		if len(n.Tick()) == 0 {
			t.Fatalf("semilla %d: rechazar el voto reinició el plazo", seed)
		}
	}
}

func TestBadlyFormedVoteRequestsAreIgnored(t *testing.T) {
	for name, m := range map[string]Message{
		"la última entrada es del mandato de la elección": voteRequestWithLog("n2", "n1", 3, 2, 3),
		"la última entrada es de un mandato mayor":        voteRequestWithLog("n2", "n1", 3, 2, 4),
		"la entrada 0 con un mandato":                     voteRequestWithLog("n2", "n1", 3, 0, 1),
		"una entrada del mandato 0":                       voteRequestWithLog("n2", "n1", 3, 2, 0),
	} {
		t.Run(name, func(t *testing.T) {
			n := newNode(t, "n1", 1)
			before := n.Status()

			if replies := n.Step(m); len(replies) > 0 {
				t.Fatalf("contestó %+v", replies)
			}
			if got := n.Status(); got != before {
				t.Fatalf("Status() = %+v, quería %+v", got, before)
			}
			if !grantedBy(t, n, voteRequest("n3", "n1", 3)) {
				t.Fatal("la petición ignorada gastó el voto del mandato 3")
			}
		})
	}
}

func TestACandidateWithAShortLogNeverWins(t *testing.T) {
	for seed := range uint64(100) {
		nodes := newCluster(t, seed)
		for _, id := range ids {
			nodes[id].term = 1
		}
		for _, id := range ids[:4] {
			nodes[id].log = []Entry{entry(1, 1, "a"), entry(2, 1, "b")}
		}
		behind := nodes["n5"]
		behind.elapsed = behind.timeout - 1

		tickAll(nodes)
		if got := behind.Status(); got.Role != Candidate || got.Term != 2 {
			t.Fatalf("semilla %d: n5 no se presentó primero: %+v", seed, got)
		}
		leader, _ := electWithoutLosses(t, nodes, seed)
		if leader == "n5" {
			t.Fatalf("semilla %d: ganó n5 con el log vacío", seed)
		}
		for range heartbeatTicks {
			tickAll(nodes)
		}
		checkLog(t, behind, nodes[leader].log...)
	}
}

func TestACommittedEntrySurvivesWhenItsLeaderFalls(t *testing.T) {
	for seed := range uint64(200) {
		nodes := newCluster(t, seed)
		old, _ := electWithoutLosses(t, nodes, seed)
		alive := othersThan(old)
		without, with := alive[:2], alive[2:]

		_, messages, _ := nodes[old].Propose([]byte("importante"))
		deliver(nodes, messages, without...)
		index := nodes[old].lastIndex()
		if nodes[old].commit != index {
			t.Fatalf("semilla %d: la entrada %d no quedó confirmada", seed, index)
		}

		leader := ""
		for tick := 1; leader == ""; tick++ {
			if tick > 20*electionTicks {
				t.Fatalf("semilla %d: sin líder nuevo tras %d ticks", seed, tick)
			}
			tickAll(nodes, old)
			leader, _ = leaderAmong(nodes, alive)
		}
		if !slices.Contains(with, leader) {
			t.Fatalf("semilla %d: ganó %s, que no tenía la entrada confirmada %d", seed, leader, index)
		}

		for range heartbeatTicks {
			tickAll(nodes, old)
		}
		for _, id := range alive {
			n := nodes[id]
			if n.lastIndex() < index || string(n.log[index-1].Command) != "importante" || n.commit < index {
				t.Fatalf("semilla %d: %s tiene %s con commit %d, quería \"importante\" confirmada en la %d",
					seed, id, describe(n.log), n.commit, index)
			}
		}
	}
}
