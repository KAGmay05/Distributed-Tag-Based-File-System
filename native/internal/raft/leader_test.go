package raft

import (
	"fmt"
	"testing"
)

func voteFor(from, to string, term uint64) Message {
	return Message{Type: VoteResponse, From: from, To: to, Term: term, Granted: true}
}

func heartbeat(from, to string, term uint64) Message {
	return Message{Type: AppendRequest, From: from, To: to, Term: term}
}

func firstHeartbeatsFrom(id string, term uint64) []Message {
	var messages []Message
	for _, peer := range peersOf(id) {
		m := heartbeat(id, peer, term)
		m.Entries = []Entry{noop(1, term)}
		messages = append(messages, m)
	}
	return messages
}

func becomeLeader(t *testing.T, n *Node) {
	t.Helper()
	becomeCandidate(t, n)
	n.Step(voteFor("n2", "n1", 1))
	n.Step(voteFor("n3", "n1", 1))
	if got, want := n.Status(), (Status{ID: "n1", Role: Leader, Term: 1, Leader: "n1"}); got != want {
		t.Fatalf("Status() = %+v, quería %+v", got, want)
	}
}

func TestACandidateLeadsWithThreeVotesAndSendsHeartbeatsAtOnce(t *testing.T) {
	n := newNode(t, "n1", 1)
	becomeCandidate(t, n)

	if replies := n.Step(voteFor("n2", "n1", 1)); len(replies) > 0 {
		t.Fatalf("con 2 votos envió %+v", replies)
	}
	if got := n.Status(); got.Role != Candidate {
		t.Fatalf("con 2 votos Status() = %+v, quería seguir de candidato", got)
	}

	replies := n.Step(voteFor("n3", "n1", 1))
	if want := firstHeartbeatsFrom("n1", 1); !sameMessages(replies, want) {
		t.Fatalf("al ganar envió %+v, quería %+v", replies, want)
	}
	if got, want := n.Status(), (Status{ID: "n1", Role: Leader, Term: 1, Leader: "n1"}); got != want {
		t.Fatalf("Status() = %+v, quería %+v", got, want)
	}
}

func TestRepeatedRefusedOrOldVotesDoNotCount(t *testing.T) {
	n := newNode(t, "n1", 1)
	ticksUntilMessages(t, n)
	ticksUntilMessages(t, n)
	if got := n.Status(); got.Role != Candidate || got.Term != 2 {
		t.Fatalf("Status() = %+v, quería candidato en el mandato 2", got)
	}

	n.Step(voteFor("n2", "n1", 2))
	n.Step(voteFor("n2", "n1", 2))
	n.Step(Message{Type: VoteResponse, From: "n3", To: "n1", Term: 2, Granted: false})
	n.Step(voteFor("n4", "n1", 1))
	if got := n.Status(); got.Role != Candidate {
		t.Fatalf("Status() = %+v, quería seguir de candidato con solo 2 votos válidos", got)
	}

	n.Step(voteFor("n5", "n1", 2))
	if got := n.Status(); got.Role != Leader || got.Term != 2 {
		t.Fatalf("Status() = %+v, quería líder en el mandato 2", got)
	}
}

func TestVotesFromAnEarlierElectionAreForgotten(t *testing.T) {
	n := newNode(t, "n1", 1)
	becomeCandidate(t, n)
	n.Step(voteFor("n2", "n1", 1))
	ticksUntilMessages(t, n)

	n.Step(voteFor("n3", "n1", 2))
	if got := n.Status(); got.Role != Candidate || got.Term != 2 {
		t.Fatalf("Status() = %+v, quería seguir de candidato en el mandato 2", got)
	}
	n.Step(voteFor("n4", "n1", 2))
	if got := n.Status(); got.Role != Leader || got.Term != 2 {
		t.Fatalf("Status() = %+v, quería líder en el mandato 2", got)
	}
}

func TestLateVotesChangeNothingForALeader(t *testing.T) {
	n := newNode(t, "n1", 1)
	becomeLeader(t, n)
	for _, from := range []string{"n4", "n5"} {
		if replies := n.Step(voteFor(from, "n1", 1)); len(replies) > 0 {
			t.Fatalf("un voto tardío de %s le hizo enviar %+v", from, replies)
		}
	}
	if got := n.Status(); got.Role != Leader || got.Term != 1 {
		t.Fatalf("Status() = %+v, quería seguir de líder en el mandato 1", got)
	}
}

func TestALeaderSendsAHeartbeatEveryTwoTicksAndNeverCampaigns(t *testing.T) {
	n := newNode(t, "n1", 1)
	becomeLeader(t, n)

	for tick := 1; tick <= 100; tick++ {
		got := n.Tick()
		var want []Message
		if tick%heartbeatTicks == 0 {
			want = firstHeartbeatsFrom("n1", 1)
		}
		if !sameMessages(got, want) {
			t.Fatalf("tick %d: envió %+v, quería %+v", tick, got, want)
		}
	}
	if got := n.Status(); got.Role != Leader || got.Term != 1 {
		t.Fatalf("Status() = %+v, quería seguir de líder en el mandato 1", got)
	}
}

func TestALeaderRefusesOtherCandidatesOfItsTerm(t *testing.T) {
	n := newNode(t, "n1", 1)
	becomeLeader(t, n)
	if grantedBy(t, n, voteRequest("n4", "n1", 1)) {
		t.Fatal("el líder votó por otro en su mandato")
	}
	if got := n.Status(); got.Role != Leader {
		t.Fatalf("Status() = %+v, quería seguir de líder", got)
	}
}

func TestALeaderThatSeesAHigherTermStepsDown(t *testing.T) {
	for _, kind := range []MessageType{VoteRequest, VoteResponse, AppendRequest, AppendResponse} {
		t.Run(string(kind), func(t *testing.T) {
			n := newNode(t, "n1", 1)
			becomeLeader(t, n)

			n.Step(Message{Type: kind, From: "n2", To: "n1", Term: 3})
			if got := n.Status(); got.Role != Follower || got.Term != 3 {
				t.Fatalf("Status() = %+v, quería seguidor en el mandato 3", got)
			}
			for tick := 1; tick < electionTicks; tick++ {
				if messages := n.Tick(); len(messages) > 0 {
					t.Fatalf("tick %d: ya sin mando envió %+v", tick, messages)
				}
			}
		})
	}
}

func TestACandidateThatHearsTheLeaderOfItsTermFollowsIt(t *testing.T) {
	n := newNode(t, "n1", 1)
	becomeCandidate(t, n)

	got := onlyReply(t, n.Step(heartbeat("n2", "n1", 1)))
	want := Message{Type: AppendResponse, From: "n1", To: "n2", Term: 1, Granted: true}
	if !sameMessage(got, want) {
		t.Fatalf("respuesta = %+v, quería %+v", got, want)
	}
	if got, want := n.Status(), (Status{ID: "n1", Role: Follower, Term: 1, Leader: "n2"}); got != want {
		t.Fatalf("Status() = %+v, quería %+v", got, want)
	}
	if grantedBy(t, n, voteRequest("n3", "n1", 1)) {
		t.Fatal("al pasar a seguidor recuperó el voto que ya se había dado a sí mismo")
	}
}

func TestAFollowerFollowsTheLeaderOfAHigherTerm(t *testing.T) {
	n := newNode(t, "n1", 1)

	got := onlyReply(t, n.Step(heartbeat("n2", "n1", 2)))
	want := Message{Type: AppendResponse, From: "n1", To: "n2", Term: 2, Granted: true}
	if !sameMessage(got, want) {
		t.Fatalf("respuesta = %+v, quería %+v", got, want)
	}
	if got, want := n.Status(), (Status{ID: "n1", Role: Follower, Term: 2, Leader: "n2"}); got != want {
		t.Fatalf("Status() = %+v, quería %+v", got, want)
	}
}

func TestHeartbeatsKeepAFollowerFromCampaigning(t *testing.T) {
	n := newNode(t, "n1", 1)
	for tick := 1; tick <= 500; tick++ {
		if tick%(electionTicks-1) == 0 {
			n.Step(heartbeat("n2", "n1", 1))
		}
		if messages := n.Tick(); len(messages) > 0 {
			t.Fatalf("tick %d: con latidos se presentó y envió %+v", tick, messages)
		}
	}

	n.Step(heartbeat("n2", "n1", 1))
	ticks, _ := ticksUntilMessages(t, n)
	if ticks < electionTicks || ticks >= 2*electionTicks {
		t.Fatalf("sin latidos se presentó a los %d ticks del último, fuera de [%d, %d]", ticks, electionTicks, 2*electionTicks-1)
	}
	if got := n.Status(); got.Role != Candidate || got.Term != 2 {
		t.Fatalf("Status() = %+v, quería candidato en el mandato 2", got)
	}
}

func TestGivingAVoteRestartsTheTimeout(t *testing.T) {
	for seed := range uint64(50) {
		n := newNode(t, "n1", seed)
		for range electionTicks - 1 {
			n.Tick()
		}
		if !grantedBy(t, n, voteRequest("n2", "n1", 1)) {
			t.Fatalf("semilla %d: no dio el voto", seed)
		}
		if ticks, _ := ticksUntilMessages(t, n); ticks < electionTicks {
			t.Fatalf("semilla %d: se presentó %d ticks después de votar, antes de un plazo entero", seed, ticks)
		}
	}
}

func TestNothingElseRestartsTheTimeout(t *testing.T) {
	for seed := range uint64(20) {
		quiet, noisy := newNode(t, "n1", seed), newNode(t, "n1", seed)
		raiseTerm(t, quiet, 3)
		raiseTerm(t, noisy, 3)
		noise := []Message{
			voteRequest("n2", "n1", 2),
			heartbeat("n3", "n1", 2),
			voteFor("n4", "n1", 3),
			{Type: AppendResponse, From: "n5", To: "n1", Term: 3},
			heartbeat("n9", "n1", 3),
			heartbeat("n2", "n3", 3),
		}

		for tick := 1; ; tick++ {
			if tick == 5 {
				noisy.Step(Message{Type: AppendResponse, From: "n2", To: "n1", Term: 4})
			}
			for _, m := range noise {
				noisy.Step(m)
			}
			a, b := len(quiet.Tick()) > 0, len(noisy.Tick()) > 0
			if a != b {
				t.Fatalf("semilla %d, tick %d: el ruido cambió el plazo", seed, tick)
			}
			if a {
				break
			}
		}
	}
}

func TestTheMajorityIsMoreThanHalfOfTheCluster(t *testing.T) {
	for size, want := range map[int]int{1: 1, 2: 2, 3: 2, 4: 3, 5: 3, 6: 4, 7: 4} {
		config := configFor("a", 1)
		config.Peers = nil
		for i := 1; i < size; i++ {
			config.Peers = append(config.Peers, fmt.Sprint("b", i))
		}
		n, err := NewNode(config)
		if err != nil {
			t.Fatalf("NewNode: %v", err)
		}
		if got := n.majority(); got != want {
			t.Fatalf("con %d nodos la mayoría es %d, quería %d", size, got, want)
		}
	}
}

func newCluster(t *testing.T, seed uint64) map[string]*Node {
	t.Helper()
	nodes := make(map[string]*Node)
	for i, id := range ids {
		nodes[id] = newNode(t, id, seed*uint64(len(ids))+uint64(i))
	}
	return nodes
}

func tickWithoutLosses(nodes map[string]*Node) {
	var queue []Message
	for _, id := range ids {
		queue = append(queue, nodes[id].Tick()...)
	}
	for len(queue) > 0 {
		m := queue[0]
		queue = append(queue[1:], nodes[m.To].Step(m)...)
	}
}

func agreedLeader(nodes map[string]*Node) (string, uint64) {
	leader, term := "", uint64(0)
	for _, id := range ids {
		if s := nodes[id].Status(); s.Role == Leader {
			if leader != "" {
				return "", 0
			}
			leader, term = id, s.Term
		}
	}
	for _, id := range ids {
		if s := nodes[id].Status(); leader == "" || s.Term != term || s.Leader != leader {
			return "", 0
		}
	}
	return leader, term
}

func TestFiveNodesWithoutLossesAgreeOnOneLeaderThatLasts(t *testing.T) {
	for seed := range uint64(200) {
		nodes := newCluster(t, seed)
		leader, term := "", uint64(0)
		for tick := 1; leader == ""; tick++ {
			if tick > 10*electionTicks {
				t.Fatalf("semilla %d: sin líder tras %d ticks", seed, tick)
			}
			tickWithoutLosses(nodes)
			leader, term = agreedLeader(nodes)
		}

		for tick := 1; tick <= 500; tick++ {
			tickWithoutLosses(nodes)
			if l, tm := agreedLeader(nodes); l != leader || tm != term {
				t.Fatalf("semilla %d, tick %d: el líder %s del mandato %d cambió a %q del mandato %d sin fallos", seed, tick, leader, term, l, tm)
			}
		}
	}
}
