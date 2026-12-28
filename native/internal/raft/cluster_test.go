package raft

import (
	"fmt"
	"slices"
	"strings"
	"testing"
)

type proposal struct {
	entry  Entry
	leader string
}

func (net *network) liveLeader() string {
	leader, term := "", uint64(0)
	for _, id := range ids {
		if s := net.nodes[id].Status(); !net.down[id] && s.Role == Leader && s.Term > term {
			leader, term = id, s.Term
		}
	}
	return leader
}

func (net *network) propose(command string) (proposal, bool) {
	net.t.Helper()
	id := net.liveLeader()
	if id == "" {
		return proposal{}, false
	}
	var e Entry
	action := func() []Message {
		var messages []Message
		var err error
		e, messages, err = net.nodes[id].Propose([]byte(command))
		if err != nil {
			net.t.Fatalf("semilla %d, tick %d: Propose en %s: %v", net.seed, net.now, id, err)
		}
		return messages
	}
	if net.tearing[id] {
		net.tearDuring(id, action)
	} else {
		net.send(action())
	}
	net.check()
	return proposal{entry: e, leader: id}, true
}

func (net *network) outcome(e Entry) (committed, lost bool) {
	if uint64(len(net.committed)) < e.Index {
		return false, false
	}
	same := net.committed[e.Index-1].Term == e.Term
	return same, !same
}

func (net *network) abandoned(p proposal) bool {
	s := net.nodes[p.leader].Status()
	return net.down[p.leader] || s.Role != Leader || s.Term != p.entry.Term
}

func (net *network) commit(command string, limit int) int {
	net.t.Helper()
	start := net.now
	for net.now-start <= limit {
		p, ok := net.propose(command)
		if !ok {
			net.tick()
			continue
		}
		for net.now-start <= limit {
			committed, lost := net.outcome(p.entry)
			if committed {
				return net.now - start
			}
			if lost || net.abandoned(p) {
				break
			}
			net.tick()
		}
	}
	net.t.Fatalf("semilla %d, tick %d: %q no se confirmó en %d ticks", net.seed, net.now, command, limit)
	return 0
}

func (net *network) caughtUp() bool {
	for _, id := range ids {
		if !net.down[id] && net.handed[id] != uint64(len(net.committed)) {
			return false
		}
	}
	return true
}

func (net *network) catchUp(limit int) int {
	net.t.Helper()
	start := net.now
	net.commit("fin", limit)
	for net.now-start <= limit {
		if net.caughtUp() {
			net.checkLogs()
			return net.now - start
		}
		net.tick()
	}
	net.t.Fatalf("semilla %d, tick %d: no todos entregaron las %d entradas en %d ticks; entregadas %v",
		net.seed, net.now, len(net.committed), limit, net.handed)
	return 0
}

func (net *network) checkCommandsInOrder(count int) {
	net.t.Helper()
	seen := make(map[string]bool)
	next := 1
	for _, e := range net.committed {
		command := string(e.Command)
		if !strings.HasPrefix(command, "c") || seen[command] {
			continue
		}
		seen[command] = true
		if want := fmt.Sprintf("c%d", next); command != want {
			net.t.Fatalf("semilla %d: se confirmó %q donde tocaba %q", net.seed, command, want)
		}
		next++
	}
	if next != count+1 {
		net.t.Fatalf("semilla %d: se confirmaron %d comandos de %d", net.seed, next-1, count)
	}
}

func (net *network) hasCommand(prefix string) bool {
	return slices.ContainsFunc(net.committed, func(e Entry) bool { return strings.HasPrefix(string(e.Command), prefix) })
}

func TestEveryNodeAppliesTheSameCommandsDespiteLostDelayedAndDuplicatedMessages(t *testing.T) {
	for _, tc := range networks {
		t.Run(tc.name, func(t *testing.T) {
			var waits []int
			for seed := range uint64(seeds / 2) {
				net := newNetwork(t, seed, tc.faults)
				net.waitForLeader(1000)
				for i := 1; i <= 30; i++ {
					waits = append(waits, net.commit(fmt.Sprintf("c%d", i), 2000))
				}
				net.catchUp(2000)
				net.checkCommandsInOrder(30)
			}
			t.Logf("confirmar un comando: mediana %d ticks, p99 %d, máximo %d", median(waits), percentile99(waits), slices.Max(waits))
		})
	}
}

func TestWithUpToTwoNodesDownCommandsAreStillCommittedAndTheOthersCatchUp(t *testing.T) {
	for _, tc := range networks {
		t.Run(tc.name, func(t *testing.T) {
			var waits, catchUps []int
			for seed := range uint64(seeds / 5) {
				net := newNetwork(t, seed, tc.faults)
				net.waitForLeader(1000)
				for change := 1; change <= 20; change++ {
					id := ids[net.random.IntN(len(ids))]
					switch down := net.downNodes(); {
					case net.down[id]:
						net.revive(id)
					case len(down) < 2:
						net.crash(id)
					default:
						net.revive(down[net.random.IntN(len(down))])
						net.crash(id)
					}
					waits = append(waits, net.commit(fmt.Sprintf("c%d", change), 3000))
					net.run(net.random.IntN(50))
				}
				net.revive(ids...)
				catchUps = append(catchUps, net.catchUp(3000))
				net.checkCommandsInOrder(20)
			}
			t.Logf("con hasta 2 caídos, confirmar un comando: mediana %d ticks, p99 %d, máximo %d; al volver todos, al día en %d de mediana, p99 %d",
				median(waits), percentile99(waits), slices.Max(waits), median(catchUps), percentile99(catchUps))
		})
	}
}

func TestWithThreeNodesDownNothingIsCommittedUntilOneComesBack(t *testing.T) {
	for _, tc := range networks {
		t.Run(tc.name, func(t *testing.T) {
			for seed := range uint64(seeds / 4) {
				net := newNetwork(t, seed, tc.faults)
				leader, _, _ := net.waitForLeader(1000)
				others := othersThan(leader)
				net.crash(others[:3]...)

				p, ok := net.propose("espera")
				if !ok {
					t.Fatalf("semilla %d: el líder %s no aceptó el comando", seed, leader)
				}
				net.run(300)
				if uint64(len(net.committed)) >= p.entry.Index {
					t.Fatalf("semilla %d: con tres caídos se confirmó hasta la entrada %d, y \"espera\" es la %d",
						seed, len(net.committed), p.entry.Index)
				}

				net.revive(others[0])
				net.commit("después", 3000)
				if committed, _ := net.outcome(p.entry); tc.faults.loss == 0 && !committed {
					t.Fatalf("semilla %d: sin pérdidas, \"espera\" no se confirmó al volver un nodo", seed)
				}
			}
		})
	}
}

func TestAnOldLeaderCutOffWithUncommittedCommandsLosesThemAndGetsTheNewOnes(t *testing.T) {
	for _, tc := range networks {
		t.Run(tc.name, func(t *testing.T) {
			for seed := range uint64(seeds / 4) {
				net := newNetwork(t, seed, tc.faults)
				old, _, _ := net.waitForLeader(1000)
				minority := []string{old, othersThan(old)[0]}
				net.partition(minority, othersThan(minority...))
				for i := 1; i <= 3; i++ {
					if _, ok := net.propose(fmt.Sprintf("viejo%d", i)); !ok {
						t.Fatalf("semilla %d: el líder viejo no aceptó el comando", seed)
					}
				}

				net.waitForLeader(1000)
				net.commit("c1", 3000)
				net.commit("c2", 3000)
				net.heal()
				net.catchUp(3000)

				if net.hasCommand("viejo") {
					t.Fatalf("semilla %d: se confirmó un comando del líder aislado: %s", seed, describe(net.committed))
				}
				for _, id := range minority {
					if slices.ContainsFunc(net.nodes[id].log, func(e Entry) bool { return strings.HasPrefix(string(e.Command), "viejo") }) {
						t.Fatalf("semilla %d: %s conserva comandos del líder aislado: %s", seed, id, describe(net.nodes[id].log))
					}
				}
				net.checkCommandsInOrder(2)
			}
		})
	}
}

func TestANodeThatWasDownForALongTimeCatchesUp(t *testing.T) {
	for _, tc := range networks {
		t.Run(tc.name, func(t *testing.T) {
			var behind, waits []int
			for seed := range uint64(seeds / 4) {
				net := newNetwork(t, seed, tc.faults)
				leader, _, _ := net.waitForLeader(1000)
				away := othersThan(leader)[0]
				net.crash(away)
				for i := range 500 {
					if net.random.IntN(5) == 0 {
						net.propose(fmt.Sprintf("c%d", i))
					}
					net.tick()
				}

				net.revive(away)
				behind = append(behind, len(net.committed)-int(net.handed[away]))
				waits = append(waits, net.catchUp(5000))
			}
			t.Logf("le faltaban %d entradas de mediana; se puso al día en %d ticks de mediana, p99 %d (lotes de %d)",
				median(behind), median(waits), percentile99(waits), maxEntries)
		})
	}
}

func TestARestartedNodeMustRememberItsLog(t *testing.T) {
	if testing.Short() {
		t.Skip("simulación larga")
	}
	for _, tc := range []struct {
		name string
		keep memory
	}{
		{"recuerda mandato, voto y log", memory{term: true, vote: true, log: true}},
		{"olvida el log", memory{term: true, vote: true, log: false}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			safe := tc.keep.log
			broken, restarts := 0, 0
			for seed := range uint64(simulations) {
				net := newNetwork(t, seed, faults{loss: 0.1, duplicate: 0.1, maxDelay: 8})
				net.tolerant = !safe
				for range 1000 {
					if net.random.IntN(5) == 0 {
						net.restart(ids[net.random.IntN(len(ids))], tc.keep)
						restarts++
					}
					if net.random.IntN(3) == 0 {
						net.propose(fmt.Sprintf("c%d", net.now))
					}
					net.tick()
					if net.violations > 0 {
						break
					}
				}
				if net.violations > 0 {
					broken++
					continue
				}
				net.faults = faults{maxDelay: 1}
				net.catchUp(3000)
			}
			t.Logf("%d reinicios; alguna regla de seguridad rota en %d de %d simulaciones", restarts, broken, simulations)
			if !safe && broken == 0 {
				t.Fatal("ninguna simulación rompió una regla de seguridad: la prueba no ve el daño de olvidar el log")
			}
		})
	}
}

func TestUnderRandomFaultsWithCommandsEveryNodeAppliesTheSameAndAllCatchUp(t *testing.T) {
	if testing.Short() {
		t.Skip("simulación larga")
	}
	for _, batch := range []int{maxEntries, 1} {
		t.Run(fmt.Sprintf("lotes de %d", batch), func(t *testing.T) {
			var waits []int
			proposed, committed := 0, 0
			for seed := range uint64(simulations) {
				net := newNetwork(t, seed, faults{})
				net.useBatches(batch)
				net.faults = randomFaults(net.random)
				var proposals []proposal
				for range 2000 {
					if net.random.IntN(25) == 0 {
						net.randomFault()
					}
					if net.random.IntN(4) == 0 {
						if p, ok := net.propose(fmt.Sprintf("c%d", net.now)); ok {
							proposals = append(proposals, p)
						}
					}
					net.tick()
				}

				net.heal()
				net.revive(ids...)
				net.faults = faults{maxDelay: 1}
				waits = append(waits, net.catchUp(3000))
				for _, p := range proposals {
					if ok, _ := net.outcome(p.entry); ok {
						committed++
					}
				}
				proposed += len(proposals)
			}
			t.Logf("%d simulaciones; %d comandos aceptados por un líder, %d confirmados (%.0f %%); al arreglar la red, todos al día en %d ticks de mediana, p99 %d",
				simulations, proposed, committed, 100*float64(committed)/float64(proposed), median(waits), percentile99(waits))
		})
	}
}
