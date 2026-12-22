package raft

import (
	"math/rand/v2"
	"slices"
	"testing"
)

type faults struct {
	loss      float64
	duplicate float64
	maxDelay  int
}

type envelope struct {
	message Message
	arrival int
}

type network struct {
	t        *testing.T
	seed     uint64
	nodes    map[string]*Node
	random   *rand.Rand
	faults   faults
	now      int
	inFlight []envelope
	down     map[string]bool
	side     map[string]int
	broken   map[[2]string]bool
	leaders  map[uint64]string

	tolerant   bool
	violations int

	delivered, lost, duplicated, delayed, cut int
}

func newNetwork(t *testing.T, seed uint64, f faults) *network {
	t.Helper()
	return &network{
		t:       t,
		seed:    seed,
		nodes:   newCluster(t, seed),
		random:  rand.New(rand.NewPCG(seed, 2)),
		faults:  f,
		down:    make(map[string]bool),
		side:    make(map[string]int),
		broken:  make(map[[2]string]bool),
		leaders: make(map[uint64]string),
	}
}

func (net *network) send(messages []Message) {
	for _, m := range messages {
		if net.random.Float64() < net.faults.loss {
			net.lost++
			continue
		}
		copies := 1
		if net.random.Float64() < net.faults.duplicate {
			copies = 2
			net.duplicated++
		}
		for range copies {
			delay := 1 + net.random.IntN(max(1, net.faults.maxDelay))
			if delay > 1 {
				net.delayed++
			}
			net.inFlight = append(net.inFlight, envelope{message: m, arrival: net.now + delay})
		}
	}
}

func (net *network) connected(a, b string) bool {
	return !net.down[a] && !net.down[b] && net.side[a] == net.side[b] && !net.broken[[2]string{a, b}]
}

func (net *network) tick() {
	net.t.Helper()
	net.now++
	pending := net.inFlight
	net.inFlight = nil
	for _, e := range pending {
		if e.arrival > net.now {
			net.inFlight = append(net.inFlight, e)
			continue
		}
		if !net.connected(e.message.From, e.message.To) {
			net.cut++
			continue
		}
		net.delivered++
		net.send(net.nodes[e.message.To].Step(e.message))
		net.check()
	}
	for _, id := range ids {
		if !net.down[id] {
			net.send(net.nodes[id].Tick())
			net.check()
		}
	}
}

func (net *network) run(ticks int) {
	net.t.Helper()
	for range ticks {
		net.tick()
	}
}

func (net *network) check() {
	net.t.Helper()
	for _, id := range ids {
		s := net.nodes[id].Status()
		if s.Role != Leader {
			continue
		}
		other, ok := net.leaders[s.Term]
		if !ok {
			net.leaders[s.Term] = id
			continue
		}
		if other == id {
			continue
		}
		if !net.tolerant {
			net.t.Fatalf("semilla %d, tick %d: dos líderes en el mandato %d: %s y %s", net.seed, net.now, s.Term, other, id)
		}
		net.violations++
	}
}

func (net *network) restart(id string, keepTerm, keepVote bool) {
	net.t.Helper()
	old := net.nodes[id]
	n := newNode(net.t, id, net.random.Uint64())
	if keepTerm {
		n.term = old.term
	}
	if keepVote {
		n.votedFor = old.votedFor
	}
	net.nodes[id] = n
}

func (net *network) leader() (string, uint64) {
	for _, id := range ids {
		s := net.nodes[id].Status()
		if net.down[id] || s.Role != Leader {
			continue
		}
		followers, agreed := 0, true
		for _, other := range ids {
			if !net.connected(id, other) {
				continue
			}
			if o := net.nodes[other].Status(); o.Term == s.Term && o.Leader == id {
				followers++
			} else {
				agreed = false
			}
		}
		if agreed && followers >= len(ids)/2+1 {
			return id, s.Term
		}
	}
	return "", 0
}

func (net *network) waitForLeader(limit int) (string, uint64, int) {
	net.t.Helper()
	for ticks := 0; ticks <= limit; ticks++ {
		if id, term := net.leader(); id != "" {
			return id, term, ticks
		}
		net.tick()
	}
	net.t.Fatalf("semilla %d, tick %d: sin líder en %d ticks; caídos %v, lados %v", net.seed, net.now, limit, net.down, net.side)
	return "", 0, 0
}

func (net *network) newestLeaderTerm() uint64 {
	var newest uint64
	for term := range net.leaders {
		newest = max(newest, term)
	}
	return newest
}

func (net *network) crash(ids ...string) {
	for _, id := range ids {
		net.down[id] = true
	}
}

func (net *network) revive(ids ...string) {
	for _, id := range ids {
		delete(net.down, id)
	}
}

func (net *network) partition(sides ...[]string) {
	clear(net.side)
	for i, side := range sides {
		for _, id := range side {
			net.side[id] = i + 1
		}
	}
}

func (net *network) breakLink(a, b string) {
	net.broken[[2]string{a, b}] = true
	net.broken[[2]string{b, a}] = true
}

func (net *network) heal() {
	clear(net.side)
	clear(net.broken)
}

func othersThan(except ...string) []string {
	return slices.DeleteFunc(slices.Clone(ids), func(id string) bool { return slices.Contains(except, id) })
}

func median(values []int) int {
	sorted := slices.Sorted(slices.Values(values))
	return sorted[len(sorted)/2]
}

func percentile99(values []int) int {
	sorted := slices.Sorted(slices.Values(values))
	return sorted[len(sorted)*99/100]
}

func TestTheSimulatedNetworkLosesDelaysDuplicatesAndCuts(t *testing.T) {
	net := newNetwork(t, 1, faults{loss: 0.2, duplicate: 0.2, maxDelay: 3})
	net.run(200)
	net.partition([]string{"n1", "n2"}, []string{"n3", "n4", "n5"})
	net.crash("n5")
	net.run(200)

	for name, count := range map[string]int{
		"entregados": net.delivered, "perdidos": net.lost, "duplicados": net.duplicated,
		"retrasados": net.delayed, "cortados": net.cut,
	} {
		if count == 0 {
			t.Fatalf("no hubo mensajes %s", name)
		}
	}
	total := net.delivered + net.lost + net.cut
	if share := float64(net.lost) / float64(total); share < 0.1 || share > 0.3 {
		t.Fatalf("se perdió el %.0f %% de los mensajes, quería cerca del 20 %%", share*100)
	}
}

func TestTheSimulatedNetworkRepeatsItselfWithTheSameSeed(t *testing.T) {
	a := newNetwork(t, 9, faults{loss: 0.2, duplicate: 0.2, maxDelay: 3})
	b := newNetwork(t, 9, faults{loss: 0.2, duplicate: 0.2, maxDelay: 3})
	for tick := 1; tick <= 500; tick++ {
		a.tick()
		b.tick()
		for _, id := range ids {
			if a.nodes[id].Status() != b.nodes[id].Status() {
				t.Fatalf("tick %d: %s quedó %+v en una y %+v en la otra", tick, id, a.nodes[id].Status(), b.nodes[id].Status())
			}
		}
	}
}

func TestABrokenLinkOnlyCutsThoseTwoNodes(t *testing.T) {
	net := newNetwork(t, 1, faults{maxDelay: 1})
	net.breakLink("n1", "n2")
	for _, pair := range [][2]string{{"n1", "n2"}, {"n2", "n1"}} {
		if net.connected(pair[0], pair[1]) {
			t.Fatalf("%s y %s siguen conectados", pair[0], pair[1])
		}
	}
	for _, pair := range [][2]string{{"n1", "n3"}, {"n2", "n3"}, {"n4", "n5"}} {
		if !net.connected(pair[0], pair[1]) {
			t.Fatalf("%s y %s quedaron cortados", pair[0], pair[1])
		}
	}
	net.heal()
	if !net.connected("n1", "n2") {
		t.Fatal("heal no arregló el enlace")
	}
}
