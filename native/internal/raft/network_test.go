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

	committed []Entry
	handed    map[string]uint64

	tolerant   bool
	violations int

	tearing               map[string]bool
	tornWrites, tornTails int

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
		handed:  make(map[string]uint64),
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
		to := e.message.To
		if net.tearing[to] {
			net.stepTearing(to, e.message)
		} else {
			net.send(net.nodes[to].Step(e.message))
		}
		net.checkSaved(to)
		net.check()
	}
	for _, id := range ids {
		if net.down[id] {
			continue
		}
		if net.tearing[id] {
			net.tearDuring(id, net.nodes[id].Tick)
		} else {
			net.send(net.nodes[id].Tick())
		}
		net.checkSaved(id)
		net.check()
	}
	if net.now%25 == 0 {
		net.checkLogs()
	}
}

func (net *network) run(ticks int) {
	net.t.Helper()
	for range ticks {
		net.tick()
	}
}

func (net *network) fail(format string, args ...any) {
	net.t.Helper()
	if net.tolerant {
		net.violations++
		return
	}
	net.t.Fatalf("semilla %d, tick %d: "+format, append([]any{net.seed, net.now}, args...)...)
}

func (net *network) check() {
	for _, id := range ids {
		net.collect(id)
	}
	for _, id := range ids {
		s := net.nodes[id].Status()
		if s.Role != Leader {
			continue
		}
		other, ok := net.leaders[s.Term]
		if !ok {
			net.leaders[s.Term] = id
			net.checkCompleteness(id)
			continue
		}
		if other != id {
			net.fail("dos líderes en el mandato %d: %s y %s", s.Term, other, id)
		}
	}
}

func (net *network) collect(id string) {
	for _, e := range net.nodes[id].Committed() {
		if e.Index != net.handed[id]+1 {
			net.fail("%s entregó la entrada %d justo después de la %d", id, e.Index, net.handed[id])
		}
		net.handed[id] = e.Index
		switch known := uint64(len(net.committed)); {
		case e.Index == known+1:
			net.committed = append(net.committed, e)
		case e.Index > known+1:
			net.fail("%s entregó la entrada %d y solo se conocían %d", id, e.Index, known)
		case !sameEntries([]Entry{e}, net.committed[e.Index-1:e.Index]):
			net.fail("%s entregó %s y antes se entregó %s", id, describe([]Entry{e}), describe(net.committed[e.Index-1:e.Index]))
		}
	}
}

func (net *network) checkCompleteness(id string) {
	log := net.nodes[id].log
	if len(log) < len(net.committed) || !sameEntries(log[:len(net.committed)], net.committed) {
		net.fail("%s es líder sin todas las entradas confirmadas: tiene %s", id, describe(log))
	}
}

func (net *network) checkLogs() {
	for i, a := range ids {
		n := net.nodes[a]
		if n.commit > n.lastIndex() {
			net.fail("%s tiene commit %d con solo %d entradas", a, n.commit, n.lastIndex())
			continue
		}
		upTo := min(n.commit, uint64(len(net.committed)))
		if !sameEntries(n.log[:upTo], net.committed[:upTo]) {
			net.fail("%s cambió entradas ya confirmadas", a)
		}
		net.checkStorage(a)
		for _, b := range ids[i+1:] {
			net.checkMatching(a, b)
		}
	}
}

func (net *network) checkStorage(id string) {
	n := net.nodes[id]
	var state HardState
	var saved []Entry
	switch s := n.config.Storage.(type) {
	case *MemoryStorage:
		state, saved = s.state, s.log
	case *DiskStorage:
		if net.down[id] {
			return
		}
		if err := n.Err(); err != nil {
			net.t.Fatalf("semilla %d, tick %d: %s dejó de guardar: %v", net.seed, net.now, id, err)
		}
		state, saved = onDisk(net.t, s.dir)
	default:
		return
	}
	if state != (HardState{Term: n.term, Vote: n.votedFor}) || !sameEntries(saved, n.log) {
		net.fail("%s tiene guardado %+v %s y en memoria mandato %d, voto %q y %s",
			id, state, describe(saved), n.term, n.votedFor, describe(n.log))
	}
}

func (net *network) checkMatching(a, b string) {
	x, y := net.nodes[a].log, net.nodes[b].log
	for i := min(len(x), len(y)); i > 0; i-- {
		if x[i-1].Term == y[i-1].Term {
			if !sameEntries(x[:i], y[:i]) {
				net.fail("%s y %s comparten la entrada %d/%d pero no lo anterior", a, b, i, x[i-1].Term)
			}
			return
		}
	}
}

func (net *network) useBatches(size int) {
	for _, n := range net.nodes {
		n.config.MaxEntries = size
	}
}

type memory struct {
	term, vote, log bool
}

var everything = memory{term: true, vote: true, log: true}

func (net *network) restart(id string, keep memory) {
	net.t.Helper()
	old := net.nodes[id]
	config := configFor(id, net.random.Uint64())
	config.MaxEntries = old.config.MaxEntries
	if disk, ok := old.config.Storage.(*DiskStorage); ok {
		if keep != everything {
			net.t.Fatalf("un nodo en disco no puede olvidar parte de lo guardado")
		}
		disk.Close()
		config.Storage = openDisk(net.t, disk.dir)
	} else {
		config.Storage = forgetting(net.t, old.config.Storage, keep)
	}
	n, err := NewNode(config)
	if err != nil {
		net.t.Fatalf("NewNode(%s) al reiniciar: %v", id, err)
	}
	net.nodes[id] = n
	net.handed[id] = 0
}

func forgetting(t *testing.T, s Storage, keep memory) *MemoryStorage {
	t.Helper()
	state, log, err := s.Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if !keep.log {
		log = nil
	}
	if !keep.term {
		state.Term = 0
		if len(log) > 0 {
			state.Term = log[len(log)-1].Term
		}
	}
	if !keep.vote || state.Term == 0 {
		state.Vote = ""
	}
	return savedAs(state, log...)
}

func (net *network) checkSaved(id string) {
	n := net.nodes[id]
	s, ok := n.config.Storage.(*MemoryStorage)
	if !ok {
		return
	}
	last := len(n.log) - 1
	if s.state != (HardState{Term: n.term, Vote: n.votedFor}) || len(s.log) != len(n.log) ||
		(last >= 0 && !sameEntries(s.log[last:], n.log[last:])) {
		net.fail("%s habló sin guardar lo que sabe: guardado %+v con %d entradas, en memoria mandato %d, voto %q y %d entradas",
			id, s.state, len(s.log), n.term, n.votedFor, len(n.log))
	}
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
