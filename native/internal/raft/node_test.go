package raft

import (
	"bytes"
	"encoding/json"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
)

var ids = []string{"n1", "n2", "n3", "n4", "n5"}

const (
	heartbeatTicks = 2
	electionTicks  = 10
	maxEntries     = 3
)

func peersOf(id string) []string {
	return slices.DeleteFunc(slices.Clone(ids), func(p string) bool { return p == id })
}

func configFor(id string, seed uint64) Config {
	return Config{
		ID:             id,
		Peers:          peersOf(id),
		HeartbeatTicks: heartbeatTicks,
		ElectionTicks:  electionTicks,
		MaxEntries:     maxEntries,
		Rand:           rand.New(rand.NewPCG(seed, 0)),
		Storage:        &MemoryStorage{},
	}
}

func newNode(t *testing.T, id string, seed uint64) *Node {
	t.Helper()
	n, err := NewNode(configFor(id, seed))
	if err != nil {
		t.Fatalf("NewNode(%s): %v", id, err)
	}
	return n
}

func ticksUntilMessages(t *testing.T, n *Node) (int, []Message) {
	t.Helper()
	for tick := 1; tick <= 1000; tick++ {
		if messages := n.Tick(); len(messages) > 0 {
			return tick, messages
		}
	}
	t.Fatalf("%s no envió nada en 1000 ticks", n.Status().ID)
	return 0, nil
}

func sameMessage(a, b Message) bool {
	x, errX := json.Marshal(a)
	y, errY := json.Marshal(b)
	return errX == nil && errY == nil && bytes.Equal(x, y)
}

func sameMessages(a, b []Message) bool {
	return slices.EqualFunc(a, b, sameMessage)
}

func TestANewNodeIsAFollowerInTermZeroWithoutLeader(t *testing.T) {
	got := newNode(t, "n1", 1).Status()
	want := Status{ID: "n1", Role: Follower, Term: 0, Leader: ""}
	if got != want {
		t.Fatalf("Status() = %+v, quería %+v", got, want)
	}
}

func TestWithoutHeartbeatsAFollowerBecomesACandidateAndAsksEveryPeerForItsVote(t *testing.T) {
	n := newNode(t, "n3", 7)
	_, messages := ticksUntilMessages(t, n)

	if got, want := n.Status(), (Status{ID: "n3", Role: Candidate, Term: 1}); got != want {
		t.Fatalf("Status() = %+v, quería %+v", got, want)
	}
	var want []Message
	for _, peer := range peersOf("n3") {
		want = append(want, Message{Type: VoteRequest, From: "n3", To: peer, Term: 1})
	}
	if !sameMessages(messages, want) {
		t.Fatalf("mensajes = %+v, quería %+v", messages, want)
	}
}

func TestBeforeTheTimeoutAFollowerSendsNothing(t *testing.T) {
	n := newNode(t, "n1", 3)
	for range electionTicks - 1 {
		if messages := n.Tick(); len(messages) > 0 {
			t.Fatalf("envió %+v antes de %d ticks", messages, electionTicks)
		}
	}
	if got := n.Status(); got.Role != Follower || got.Term != 0 {
		t.Fatalf("Status() = %+v, quería seguir de seguidor en el mandato 0", got)
	}
}

func TestTheTimeoutIsRandomBetweenOneAndTwoElectionPeriods(t *testing.T) {
	seen := make(map[int]bool)
	for seed := range uint64(500) {
		ticks, _ := ticksUntilMessages(t, newNode(t, "n1", seed))
		if ticks < electionTicks || ticks >= 2*electionTicks {
			t.Fatalf("semilla %d: se presentó a los %d ticks, fuera de [%d, %d]", seed, ticks, electionTicks, 2*electionTicks-1)
		}
		seen[ticks] = true
	}
	if len(seen) != electionTicks {
		t.Fatalf("salieron %d plazos distintos, quería los %d posibles", len(seen), electionTicks)
	}
}

func TestTheSameSeedGivesTheSameTimeouts(t *testing.T) {
	a, b := newNode(t, "n1", 42), newNode(t, "n1", 42)
	for tick := range 200 {
		if got, want := len(a.Tick()), len(b.Tick()); got != want {
			t.Fatalf("tick %d: un nodo envió %d mensajes y el otro %d", tick, got, want)
		}
	}
	if a.Status() != b.Status() {
		t.Fatalf("terminaron distintos: %+v y %+v", a.Status(), b.Status())
	}
}

func TestACandidateWithoutAWinnerTriesAgainWithAHigherTerm(t *testing.T) {
	n := newNode(t, "n2", 5)
	ticksUntilMessages(t, n)
	ticks, messages := ticksUntilMessages(t, n)

	if ticks < electionTicks || ticks >= 2*electionTicks {
		t.Fatalf("volvió a presentarse a los %d ticks, fuera de [%d, %d]", ticks, electionTicks, 2*electionTicks-1)
	}
	if got := n.Status(); got.Role != Candidate || got.Term != 2 {
		t.Fatalf("Status() = %+v, quería candidato en el mandato 2", got)
	}
	for _, m := range messages {
		if m.Type != VoteRequest || m.Term != 2 {
			t.Fatalf("mensaje %+v, quería una petición de voto del mandato 2", m)
		}
	}
}

func TestANodeWithoutPeersWinsWithItsOwnVoteAndKeepsLeading(t *testing.T) {
	config := configFor("solo", 1)
	config.Peers = nil
	n, err := NewNode(config)
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	for range 10 * electionTicks {
		if messages := n.Tick(); len(messages) > 0 {
			t.Fatalf("sin compañeros envió %+v", messages)
		}
	}
	if got, want := n.Status(), (Status{ID: "solo", Role: Leader, Term: 1, Leader: "solo"}); got != want {
		t.Fatalf("Status() = %+v, quería %+v", got, want)
	}
}

func TestChangingThePeersAfterwardsDoesNotChangeTheNode(t *testing.T) {
	config := configFor("n1", 1)
	n, err := NewNode(config)
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	config.Peers[0] = "otro"
	_, messages := ticksUntilMessages(t, n)
	if messages[0].To != "n2" {
		t.Fatalf("el primer mensaje va a %q, quería n2", messages[0].To)
	}
}

func TestABadConfigIsRejected(t *testing.T) {
	cases := []struct {
		name   string
		change func(*Config)
		want   string
	}{
		{"sin ID", func(c *Config) { c.ID = "" }, "falta el ID"},
		{"compañero sin ID", func(c *Config) { c.Peers = append(c.Peers, "") }, "sin ID"},
		{"él mismo entre sus compañeros", func(c *Config) { c.Peers = append(c.Peers, c.ID) }, "sí mismo"},
		{"compañero repetido", func(c *Config) { c.Peers = append(c.Peers, c.Peers[0]) }, "repetido"},
		{"latido de 0 ticks", func(c *Config) { c.HeartbeatTicks = 0 }, "HeartbeatTicks"},
		{"plazo igual al latido", func(c *Config) { c.ElectionTicks = c.HeartbeatTicks }, "ElectionTicks"},
		{"lotes de 0 entradas", func(c *Config) { c.MaxEntries = 0 }, "MaxEntries"},
		{"sin azar", func(c *Config) { c.Rand = nil }, "Rand"},
		{"sin almacenamiento", func(c *Config) { c.Storage = nil }, "Storage"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			config := configFor("n1", 1)
			tc.change(&config)
			n, err := NewNode(config)
			if err == nil {
				t.Fatalf("NewNode aceptó %+v", config)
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

func TestRolesHaveReadableNames(t *testing.T) {
	for role, want := range map[Role]string{Follower: "follower", Candidate: "candidate", Leader: "leader", Role(7): "Role(7)"} {
		if got := role.String(); got != want {
			t.Fatalf("%d.String() = %q, quería %q", int(role), got, want)
		}
	}
}
