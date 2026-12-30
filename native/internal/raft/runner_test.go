package raft

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

const runnerTick = 10 * time.Millisecond

type localNetwork struct {
	mu      sync.Mutex
	inboxes map[string]chan Message
}

func (n *localNetwork) Send(messages []Message) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, m := range messages {
		if n.inboxes[m.From] == nil {
			continue
		}
		select {
		case n.inboxes[m.To] <- m:
		default:
		}
	}
}

func (n *localNetwork) connect(id string) chan Message {
	n.mu.Lock()
	defer n.mu.Unlock()
	inbox := make(chan Message, 1024)
	n.inboxes[id] = inbox
	return inbox
}

func (n *localNetwork) disconnect(id string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.inboxes, id)
}

type wiring interface {
	transportFor(id string) Transport
	attach(id string, r *Runner, t Transport) (detach func())
}

func newLocalNetwork(*testing.T) wiring {
	return &localNetwork{inboxes: make(map[string]chan Message)}
}

func (n *localNetwork) transportFor(string) Transport {
	return n
}

func (n *localNetwork) attach(id string, r *Runner, _ Transport) func() {
	inbox := n.connect(id)
	ctx, cancel := context.WithCancel(context.Background())
	listening := make(chan struct{})
	go func() {
		defer close(listening)
		for {
			select {
			case <-ctx.Done():
				return
			case m := <-inbox:
				r.Step([]Message{m})
			}
		}
	}()
	return func() {
		n.disconnect(id)
		cancel()
		<-listening
	}
}

var wirings = []struct {
	name string
	make func(*testing.T) wiring
}{
	{"en memoria", newLocalNetwork},
	{"por HTTP", newHTTPNetwork},
}

type runningNode struct {
	runner *Runner
	cancel func()
	done   chan error
	detach func()
}

type testCluster struct {
	t        *testing.T
	wires    wiring
	mu       sync.Mutex
	storages map[string]Storage
	running  map[string]*runningNode
	applied  map[string][]Entry
	seed     uint64
}

func newTestCluster(t *testing.T, onDisk bool, wires wiring) *testCluster {
	t.Helper()
	c := &testCluster{
		t:        t,
		wires:    wires,
		storages: make(map[string]Storage),
		running:  make(map[string]*runningNode),
		applied:  make(map[string][]Entry),
	}
	root := t.TempDir()
	for _, id := range ids {
		if onDisk {
			c.storages[id] = openDisk(t, root+"/"+id)
		} else {
			c.storages[id] = &MemoryStorage{}
		}
	}
	t.Cleanup(func() {
		for _, id := range ids {
			if c.running[id] != nil {
				c.stop(id)
			}
		}
	})
	return c
}

func (c *testCluster) start(id string) {
	c.t.Helper()
	if disk, ok := c.storages[id].(*DiskStorage); ok {
		c.storages[id] = reopen(c.t, disk)
	}
	c.seed++
	config := configFor(id, c.seed)
	config.Storage = c.storages[id]
	node, err := NewNode(config)
	if err != nil {
		c.t.Fatalf("NewNode(%s): %v", id, err)
	}
	c.run(id, node, runnerTick)
}

func (c *testCluster) run(id string, node *Node, tick time.Duration) {
	c.t.Helper()
	c.mu.Lock()
	c.applied[id] = nil
	c.mu.Unlock()
	transport := c.wires.transportFor(id)
	runner, err := NewRunner(node, transport, func(e Entry) {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.applied[id] = append(c.applied[id], e)
	}, tick)
	if err != nil {
		c.t.Fatalf("NewRunner(%s): %v", id, err)
	}
	detach := c.wires.attach(id, runner, transport)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	c.running[id] = &runningNode{runner: runner, cancel: cancel, done: done, detach: detach}
}

func (c *testCluster) startAll() {
	for _, id := range ids {
		c.start(id)
	}
}

func (c *testCluster) stop(id string) {
	c.t.Helper()
	n := c.running[id]
	n.detach()
	n.cancel()
	select {
	case err := <-n.done:
		if err != nil {
			c.t.Errorf("Run de %s acabó con %v", id, err)
		}
	case <-time.After(5 * time.Second):
		c.t.Fatalf("Run de %s no acabó al cancelarlo", id)
	}
	delete(c.running, id)
}

func (c *testCluster) leader() string {
	for id, n := range c.running {
		if s := n.runner.Status(); s.Role == Leader {
			agree := 0
			for _, other := range c.running {
				if o := other.runner.Status(); o.Term == s.Term && o.Leader == id {
					agree++
				}
			}
			if agree >= len(ids)/2+1 {
				return id
			}
		}
	}
	return ""
}

func waitFor(t *testing.T, limit time.Duration, what string, done func() bool) {
	t.Helper()
	deadline := time.Now().Add(limit)
	for !done() {
		if time.Now().After(deadline) {
			t.Fatalf("pasaron %v sin %s", limit, what)
		}
		time.Sleep(runnerTick / 2)
	}
}

func (c *testCluster) waitForLeader() string {
	c.t.Helper()
	var leader string
	waitFor(c.t, 10*time.Second, "un líder", func() bool {
		leader = c.leader()
		return leader != ""
	})
	return leader
}

func (c *testCluster) appliedCommands(id string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var commands []string
	for _, e := range c.applied[id] {
		if len(e.Command) > 0 {
			commands = append(commands, string(e.Command))
		}
	}
	return commands
}

func (c *testCluster) commit(command string) {
	c.t.Helper()
	waitFor(c.t, 10*time.Second, "confirmar "+command, func() bool {
		leader := c.waitForLeader()
		if _, err := c.running[leader].runner.Propose([]byte(command)); err != nil {
			return false
		}
		deadline := time.Now().Add(20 * runnerTick)
		for time.Now().Before(deadline) {
			if slices.Contains(c.appliedCommands(leader), command) {
				return true
			}
			time.Sleep(runnerTick / 2)
		}
		return false
	})
}

func (c *testCluster) waitUntilApplied(id string, commands ...string) {
	c.t.Helper()
	waitFor(c.t, 10*time.Second, id+" aplicara "+strings.Join(commands, ","), func() bool {
		applied := c.appliedCommands(id)
		for _, command := range commands {
			if !slices.Contains(applied, command) {
				return false
			}
		}
		return true
	})
}

func (c *testCluster) checkSameApplied(reference string, others ...string) {
	c.t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	want := c.applied[reference]
	for _, id := range append([]string{reference}, others...) {
		for i, e := range c.applied[id] {
			if e.Index != uint64(i)+1 {
				c.t.Fatalf("%s aplicó la entrada %d en el lugar de la %d", id, e.Index, i+1)
			}
		}
	}
	for _, id := range others {
		got := c.applied[id]
		n := min(len(got), len(want))
		if !sameEntries(got[:n], want[:n]) {
			c.t.Fatalf("%s aplicó %s y %s aplicó %s", reference, describe(want[:n]), id, describe(got[:n]))
		}
	}
}

func commandsFrom(prefix string, from, to int) []string {
	var commands []string
	for i := from; i < to; i++ {
		commands = append(commands, fmt.Sprint(prefix, i))
	}
	return commands
}

func TestEachChangeOfLeaderIsLoggedOnce(t *testing.T) {
	var out bytes.Buffer
	previous := slog.Default()
	t.Cleanup(func() { slog.SetDefault(previous) })
	slog.SetDefault(slog.New(slog.NewTextHandler(&out, &slog.HandlerOptions{
		ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
			if a.Key == slog.TimeKey {
				return slog.Attr{}
			}
			return a
		},
	})))

	node := newNode(t, "n1", 1)
	r, err := NewRunner(node, &localNetwork{}, func(Entry) {}, runnerTick)
	if err != nil {
		t.Fatal(err)
	}
	expect := func(step string, want string) {
		t.Helper()
		if got := out.String(); got != want {
			t.Fatalf("%s: el log dice %q y se esperaba %q", step, got, want)
		}
		out.Reset()
	}

	r.Step(nil)
	expect("al arrancar", "")
	r.Step([]Message{heartbeat("n2", "n1", 1)})
	expect("primer líder", "level=INFO msg=\"raft: nuevo líder\" node=n1 leader=n2 term=1\n")
	r.Step([]Message{heartbeat("n2", "n1", 1)})
	expect("otra señal del mismo", "")
	r.Step([]Message{heartbeat("n2", "n1", 3)})
	expect("el mismo en otro mandato", "level=INFO msg=\"raft: nuevo líder\" node=n1 leader=n2 term=3\n")

	ticksUntilMessages(t, node)
	r.Step(nil)
	expect("se pierde el líder", "level=WARN msg=\"raft: sin líder\" node=n1 term=4 previous=n2\n")
	ticksUntilMessages(t, node)
	r.Step(nil)
	expect("otra elección sin ganador", "")
	r.Step([]Message{voteFor("n3", "n1", 5), voteFor("n4", "n1", 5)})
	expect("gana él", "level=INFO msg=\"raft: nuevo líder\" node=n1 leader=n1 term=5\n")
}

func TestNewRunnerNeedsEveryPart(t *testing.T) {
	node := newNode(t, "n1", 1)
	apply := func(Entry) {}
	net := &localNetwork{}
	cases := []struct {
		name      string
		node      *Node
		transport Transport
		apply     func(Entry)
		tick      time.Duration
		want      string
	}{
		{"sin nodo", nil, net, apply, runnerTick, "nodo"},
		{"sin transporte", node, nil, apply, runnerTick, "transporte"},
		{"sin aplicar", node, net, nil, runnerTick, "aplica"},
		{"tick de 0", node, net, apply, 0, "tick"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r, err := NewRunner(tc.node, tc.transport, tc.apply, tc.tick)
			if err == nil || r != nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("NewRunner dio %v y %v, quería un error que dijera %q", r, err, tc.want)
			}
		})
	}
}

func TestFiveRunnersApplyTheSameCommandsInTheSameOrder(t *testing.T) {
	for _, w := range wirings {
		t.Run(w.name, func(t *testing.T) {
			c := newTestCluster(t, false, w.make(t))
			c.startAll()
			commands := commandsFrom("c", 0, 30)
			for _, command := range commands {
				c.commit(command)
			}
			for _, id := range ids {
				c.waitUntilApplied(id, commands...)
			}
			c.checkSameApplied(ids[0], ids[1:]...)
		})
	}
}

func TestACommandIsAppliedWithoutWaitingForATick(t *testing.T) {
	for _, w := range wirings {
		t.Run(w.name, func(t *testing.T) {
			nodes := newCluster(t, 1)
			leader, _ := electWithoutLosses(t, nodes, 1)
			c := newTestCluster(t, false, w.make(t))
			for _, id := range ids {
				c.run(id, nodes[id], time.Hour)
			}

			if _, err := c.running[leader].runner.Propose([]byte("a")); err != nil {
				t.Fatalf("Propose(a): %v", err)
			}
			c.waitUntilApplied(leader, "a")
			if _, err := c.running[leader].runner.Propose([]byte("b")); err != nil {
				t.Fatalf("Propose(b): %v", err)
			}
			for _, id := range ids {
				c.waitUntilApplied(id, "a")
			}
			c.checkSameApplied(leader, ids...)
		})
	}
}

func TestApplyRunsOutsideTheLockSoTheNodeKeepsWorking(t *testing.T) {
	config := configFor("solo", 1)
	config.Peers = nil
	node, err := NewNode(config)
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var mu sync.Mutex
	var applied []Entry
	runner, err := NewRunner(node, &localNetwork{}, func(e Entry) {
		if e.Index == 1 {
			close(entered)
			<-release
		}
		mu.Lock()
		applied = append(applied, e)
		mu.Unlock()
	}, runnerTick)
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	defer func() {
		cancel()
		<-done
	}()

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatalf("no se aplicó el no-op del líder")
	}
	answered := make(chan error, 1)
	go func() {
		runner.Status()
		_, err := runner.Propose([]byte("a"))
		answered <- err
	}()
	select {
	case err := <-answered:
		if err != nil {
			t.Fatalf("Propose mientras se aplicaba: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("Status y Propose esperaron a que terminara de aplicar")
	}
	close(release)
	waitFor(t, 5*time.Second, "aplicar a", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(applied) == 2
	})
	mu.Lock()
	defer mu.Unlock()
	if !sameEntries(applied, []Entry{noop(1, 1), entry(2, 1, "a")}) {
		t.Fatalf("aplicó %s, quería el no-op y luego a", describe(applied))
	}
}

func TestWithTwoRunnersDownTheOtherThreeKeepCommittingAndTheTwoCatchUp(t *testing.T) {
	for _, w := range wirings {
		t.Run(w.name, func(t *testing.T) {
			c := newTestCluster(t, true, w.make(t))
			c.startAll()
			c.commit("antes")

			leader := c.waitForLeader()
			other := ids[0]
			if other == leader {
				other = ids[1]
			}
			c.stop(leader)
			c.stop(other)
			commands := commandsFrom("sin-dos-", 0, 10)
			for _, command := range commands {
				c.commit(command)
			}

			c.start(leader)
			c.start(other)
			for _, id := range []string{leader, other} {
				c.waitUntilApplied(id, append([]string{"antes"}, commands...)...)
			}
			c.checkSameApplied(c.waitForLeader(), ids...)
		})
	}
}

func TestARestartedRunnerAppliesItsWholeLogAgainFromTheStart(t *testing.T) {
	c := newTestCluster(t, true, newLocalNetwork(t))
	c.startAll()
	commands := commandsFrom("c", 0, 5)
	for _, command := range commands {
		c.commit(command)
	}
	for _, id := range ids {
		c.waitUntilApplied(id, commands...)
	}

	c.stop("n3")
	c.start("n3")
	c.waitUntilApplied("n3", commands...)
	c.mu.Lock()
	first := c.applied["n3"][0].Index
	c.mu.Unlock()
	if first != 1 {
		t.Fatalf("después de reiniciar empezó a aplicar en la entrada %d, quería la 1", first)
	}
	c.checkSameApplied("n3", ids...)
}

func TestARunnerThatCannotSaveStopsAndSaysWhy(t *testing.T) {
	broken := errors.New("disco lleno")
	s := recording(HardState{})
	s.failState = broken
	config := configFor("solo", 1)
	config.Peers = nil
	config.Storage = s
	node, err := NewNode(config)
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	runner, err := NewRunner(node, &localNetwork{}, func(Entry) {}, runnerTick)
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}

	done := make(chan error, 1)
	go func() { done <- runner.Run(context.Background()) }()
	select {
	case err := <-done:
		if !errors.Is(err, broken) {
			t.Fatalf("Run acabó con %v, quería uno que envolviera %q", err, broken)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("Run siguió aunque el nodo no podía guardar")
	}
	select {
	case <-runner.Failed():
	default:
		t.Fatalf("Failed() no se cerró")
	}
	if !errors.Is(runner.Err(), broken) {
		t.Fatalf("Err() = %v", runner.Err())
	}
	if _, err := runner.Propose([]byte("a")); !errors.Is(err, broken) {
		t.Fatalf("Propose dio %v, quería el error del disco", err)
	}
}

func TestRunStopsWhenItsContextEnds(t *testing.T) {
	runner, err := NewRunner(newNode(t, "n1", 1), &localNetwork{inboxes: map[string]chan Message{}}, func(Entry) {}, runnerTick)
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	time.Sleep(3 * runnerTick)
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run acabó con %v, quería nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("Run no acabó al cancelar su contexto")
	}
	term := runner.Status().Term
	time.Sleep(30 * runnerTick)
	if got := runner.Status().Term; got != term {
		t.Fatalf("después de acabar Run el mandato siguió subiendo: de %d a %d", term, got)
	}
}
