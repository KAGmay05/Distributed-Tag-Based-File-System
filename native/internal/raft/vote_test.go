package raft

import (
	"math/rand/v2"
	"testing"
)

func voteRequest(from, to string, term uint64) Message {
	return Message{Type: VoteRequest, From: from, To: to, Term: term}
}

func onlyReply(t *testing.T, replies []Message) Message {
	t.Helper()
	if len(replies) != 1 {
		t.Fatalf("contestó %d mensajes, quería uno: %+v", len(replies), replies)
	}
	return replies[0]
}

func grantedBy(t *testing.T, n *Node, m Message) bool {
	t.Helper()
	return onlyReply(t, n.Step(m)).Granted
}

func raiseTerm(t *testing.T, n *Node, term uint64) {
	t.Helper()
	n.Step(Message{Type: AppendResponse, From: n.config.Peers[0], To: n.config.ID, Term: term})
	if got := n.Status(); got.Role != Follower || got.Term != term {
		t.Fatalf("Status() = %+v, quería seguidor en el mandato %d", got, term)
	}
}

func becomeCandidate(t *testing.T, n *Node) {
	t.Helper()
	ticksUntilMessages(t, n)
	if got := n.Status(); got.Role != Candidate || got.Term != 1 {
		t.Fatalf("Status() = %+v, quería candidato en el mandato 1", got)
	}
}

func TestAFollowerVotesForTheFirstCandidateOfATerm(t *testing.T) {
	n := newNode(t, "n1", 1)
	got := onlyReply(t, n.Step(voteRequest("n2", "n1", 1)))

	want := Message{Type: VoteResponse, From: "n1", To: "n2", Term: 1, Granted: true}
	if !sameMessage(got, want) {
		t.Fatalf("respuesta = %+v, quería %+v", got, want)
	}
	if got, want := n.Status(), (Status{ID: "n1", Role: Follower, Term: 1}); got != want {
		t.Fatalf("Status() = %+v, quería %+v", got, want)
	}
}

func TestASecondCandidateOfTheSameTermIsRefused(t *testing.T) {
	n := newNode(t, "n1", 1)
	grantedBy(t, n, voteRequest("n2", "n1", 1))

	got := onlyReply(t, n.Step(voteRequest("n3", "n1", 1)))
	want := Message{Type: VoteResponse, From: "n1", To: "n3", Term: 1, Granted: false}
	if !sameMessage(got, want) {
		t.Fatalf("respuesta = %+v, quería %+v", got, want)
	}
}

func TestARepeatedRequestGetsTheSameAnswer(t *testing.T) {
	n := newNode(t, "n1", 1)
	grantedBy(t, n, voteRequest("n2", "n1", 1))
	grantedBy(t, n, voteRequest("n3", "n1", 1))

	if !grantedBy(t, n, voteRequest("n2", "n1", 1)) {
		t.Fatal("n2 repitió la petición y esta vez no recibió el voto")
	}
	if grantedBy(t, n, voteRequest("n3", "n1", 1)) {
		t.Fatal("n3 repitió la petición y esta vez sí recibió el voto")
	}
}

func TestACandidateDoesNotVoteForAnotherCandidateOfItsTerm(t *testing.T) {
	n := newNode(t, "n1", 1)
	becomeCandidate(t, n)

	if grantedBy(t, n, voteRequest("n2", "n1", 1)) {
		t.Fatal("el candidato votó por otro en su propio mandato")
	}
	if got := n.Status(); got.Role != Candidate || got.Term != 1 {
		t.Fatalf("Status() = %+v, quería seguir de candidato en el mandato 1", got)
	}
}

func TestAHigherTermTurnsACandidateIntoAFollowerThatCanVoteAgain(t *testing.T) {
	n := newNode(t, "n1", 1)
	becomeCandidate(t, n)

	if !grantedBy(t, n, voteRequest("n2", "n1", 2)) {
		t.Fatal("no votó por el candidato del mandato 2")
	}
	if got, want := n.Status(), (Status{ID: "n1", Role: Follower, Term: 2}); got != want {
		t.Fatalf("Status() = %+v, quería %+v", got, want)
	}
}

func TestAnyMessageWithAHigherTermIsAdopted(t *testing.T) {
	for _, kind := range []MessageType{VoteResponse, AppendRequest, AppendResponse} {
		t.Run(string(kind), func(t *testing.T) {
			n := newNode(t, "n1", 1)
			becomeCandidate(t, n)

			n.Step(Message{Type: kind, From: "n2", To: "n1", Term: 5})
			if got := n.Status(); got.Role != Follower || got.Term != 5 {
				t.Fatalf("Status() = %+v, quería seguidor en el mandato 5", got)
			}
			if !grantedBy(t, n, voteRequest("n4", "n1", 5)) {
				t.Fatal("en el mandato nuevo no le quedaba el voto")
			}
		})
	}
}

func TestAnOlderVoteRequestIsRefusedWithTheCurrentTerm(t *testing.T) {
	n := newNode(t, "n1", 1)
	raiseTerm(t, n, 3)

	got := onlyReply(t, n.Step(voteRequest("n2", "n1", 2)))
	want := Message{Type: VoteResponse, From: "n1", To: "n2", Term: 3, Granted: false}
	if !sameMessage(got, want) {
		t.Fatalf("respuesta = %+v, quería %+v", got, want)
	}
	if !grantedBy(t, n, voteRequest("n3", "n1", 3)) {
		t.Fatal("la petición vieja gastó el voto del mandato 3")
	}
}

func TestAnOlderHeartbeatIsAnsweredWithTheCurrentTerm(t *testing.T) {
	n := newNode(t, "n1", 1)
	raiseTerm(t, n, 3)

	got := onlyReply(t, n.Step(Message{Type: AppendRequest, From: "n2", To: "n1", Term: 2}))
	want := Message{Type: AppendResponse, From: "n1", To: "n2", Term: 3}
	if !sameMessage(got, want) {
		t.Fatalf("respuesta = %+v, quería %+v", got, want)
	}
	if got, want := n.Status(), (Status{ID: "n1", Role: Follower, Term: 3}); got != want {
		t.Fatalf("Status() = %+v, quería %+v", got, want)
	}
}

func TestOlderResponsesChangeNothing(t *testing.T) {
	n := newNode(t, "n1", 1)
	raiseTerm(t, n, 3)
	before := n.Status()

	for _, m := range []Message{
		{Type: VoteResponse, From: "n2", To: "n1", Term: 2, Granted: true},
		{Type: AppendResponse, From: "n2", To: "n1", Term: 1},
	} {
		if replies := n.Step(m); len(replies) > 0 {
			t.Fatalf("contestó %+v a %+v", replies, m)
		}
	}
	if got := n.Status(); got != before {
		t.Fatalf("Status() = %+v, quería %+v", got, before)
	}
}

func TestMessagesThatAreNotForThisNodeAreIgnored(t *testing.T) {
	cases := []struct {
		name string
		m    Message
	}{
		{"de un nodo desconocido", voteRequest("n9", "n1", 1)},
		{"de sí mismo", voteRequest("n1", "n1", 1)},
		{"para otro nodo", voteRequest("n2", "n3", 1)},
		{"del mandato 0", voteRequest("n2", "n1", 0)},
		{"de un tipo desconocido", Message{Type: "hello", From: "n2", To: "n1", Term: 7}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			n := newNode(t, "n1", 1)
			if replies := n.Step(tc.m); len(replies) > 0 {
				t.Fatalf("contestó %+v", replies)
			}
			if got, want := n.Status(), (Status{ID: "n1", Role: Follower}); got != want {
				t.Fatalf("Status() = %+v, quería %+v", got, want)
			}
			if !grantedBy(t, n, voteRequest("n2", "n1", 1)) {
				t.Fatal("el mensaje ignorado gastó el voto del mandato 1")
			}
		})
	}
}

func TestANodeNeverGivesTwoVotesInATerm(t *testing.T) {
	kinds := []MessageType{VoteRequest, VoteRequest, VoteResponse, AppendRequest, AppendResponse}
	senders := []string{"n2", "n3", "n4", "n5", "n9"}
	granted, refused := 0, 0

	for seed := range uint64(300) {
		n := newNode(t, "n1", seed)
		random := rand.New(rand.NewPCG(seed, 1))
		votes := make(map[uint64]string)
		vote := func(term uint64, candidate string) {
			if other, ok := votes[term]; ok && other != candidate {
				t.Fatalf("semilla %d: en el mandato %d votó por %s y por %s", seed, term, other, candidate)
			}
			votes[term] = candidate
		}

		for range 2000 {
			before := n.Status().Term
			if random.IntN(4) == 0 {
				if len(n.Tick()) > 0 {
					vote(n.Status().Term, "n1")
				}
			} else {
				term := max(0, int(before)+random.IntN(5)-2)
				m := Message{
					Type:    kinds[random.IntN(len(kinds))],
					From:    senders[random.IntN(len(senders))],
					To:      "n1",
					Term:    uint64(term),
					Granted: random.IntN(2) == 0,
				}
				for _, r := range n.Step(m) {
					if r.Type != VoteResponse {
						continue
					}
					if !r.Granted {
						refused++
						continue
					}
					if r.Term != m.Term {
						t.Fatalf("semilla %d: dio el voto en el mandato %d a una petición del %d", seed, r.Term, m.Term)
					}
					granted++
					vote(r.Term, r.To)
				}
			}
			if after := n.Status().Term; after < before {
				t.Fatalf("semilla %d: el mandato bajó de %d a %d", seed, before, after)
			}
		}
	}
	if granted == 0 || refused == 0 {
		t.Fatalf("la prueba no sirve: %d votos dados y %d negados", granted, refused)
	}
	t.Logf("%d votos dados y %d negados", granted, refused)
}
