package raft

import (
	"math/rand/v2"
	"slices"
	"testing"
)

const simulations = 500

func randomFaults(random *rand.Rand) faults {
	return faults{
		loss:      random.Float64() * 0.4,
		duplicate: random.Float64() * 0.3,
		maxDelay:  1 + random.IntN(8),
	}
}

func randomPair(random *rand.Rand) (string, string) {
	a := random.IntN(len(ids))
	b := (a + 1 + random.IntN(len(ids)-1)) % len(ids)
	return ids[a], ids[b]
}

func (net *network) randomFault() {
	r := net.random
	switch r.IntN(6) {
	case 0:
		net.crash(ids[r.IntN(len(ids))])
	case 1:
		net.revive(ids[r.IntN(len(ids))])
	case 2:
		var a, b []string
		for _, id := range ids {
			if r.IntN(2) == 0 {
				a = append(a, id)
			} else {
				b = append(b, id)
			}
		}
		net.partition(a, b)
	case 3:
		net.breakLink(randomPair(r))
	case 4:
		net.heal()
	case 5:
		net.faults = randomFaults(r)
	}
}

func (net *network) downNodes() []string {
	var down []string
	for _, id := range ids {
		if net.down[id] {
			down = append(down, id)
		}
	}
	return down
}

func (net *network) leadersNow() int {
	count := 0
	for _, id := range ids {
		if !net.down[id] && net.nodes[id].Status().Role == Leader {
			count++
		}
	}
	return count
}

func TestUnderRandomFaultsThereAreNeverTwoLeadersInATermAndALeaderStaysWhenTheyStop(t *testing.T) {
	if testing.Short() {
		t.Skip("simulación larga")
	}
	var waits []int
	changes, overlapping, ticks := 0, 0, 0
	for seed := range uint64(simulations) {
		net := newNetwork(t, seed, faults{})
		net.faults = randomFaults(net.random)
		terms := make(map[string]uint64)

		for range 2000 {
			if net.random.IntN(25) == 0 {
				net.randomFault()
				changes++
			}
			net.tick()
			ticks++
			if net.leadersNow() > 1 {
				overlapping++
			}
			for _, id := range ids {
				term := net.nodes[id].Status().Term
				if term < terms[id] {
					t.Fatalf("semilla %d, tick %d: el mandato de %s bajó de %d a %d", seed, net.now, id, terms[id], term)
				}
				terms[id] = term
			}
		}

		net.heal()
		net.revive(ids...)
		net.faults = faults{maxDelay: 1}
		_, _, wait := net.waitForLeader(1000)
		waits = append(waits, wait)
		net.run(2 * electionTicks)
		leader, term, _ := net.waitForLeader(1000)
		net.run(300)
		if l, tm := net.leader(); l != leader || tm != term {
			t.Fatalf("semilla %d: con la red arreglada el líder %s del mandato %d cambió a %q del mandato %d", seed, leader, term, l, tm)
		}
	}
	t.Logf("%d simulaciones, %d cambios en la red; al arreglarla hubo líder en %d ticks de mediana, p99 %d",
		simulations, changes, median(waits), percentile99(waits))
	t.Logf("dos líderes vivos a la vez, de mandatos distintos, en %d de %d ticks", overlapping, ticks)
}

func TestWithUpToTwoNodesDownInAnyOrderThereIsAlwaysALeaderAgain(t *testing.T) {
	if testing.Short() {
		t.Skip("simulación larga")
	}
	for _, tc := range networks {
		t.Run(tc.name, func(t *testing.T) {
			var waits []int
			changes := 0
			for seed := range uint64(simulations / 5) {
				net := newNetwork(t, seed, tc.faults)
				net.waitForLeader(1000)

				for range 20 {
					leader, _ := net.leader()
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
					changes++

					_, _, wait := net.waitForLeader(1000)
					if net.down[leader] {
						waits = append(waits, wait)
					}
					net.run(net.random.IntN(200))
				}
			}
			t.Logf("%d cambios; cuando cayó el líder hubo otro en %d ticks de mediana, p99 %d, máximo %d",
				changes, median(waits), percentile99(waits), slices.Max(waits))
		})
	}
}

func TestARestartedNodeMustRememberItsTermAndItsVote(t *testing.T) {
	if testing.Short() {
		t.Skip("simulación larga")
	}
	cases := []struct {
		name     string
		keepTerm bool
		keepVote bool
	}{
		{"recuerda mandato y voto", true, true},
		{"olvida el voto", true, false},
		{"olvida el mandato", false, true},
		{"olvida los dos", false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			safe := tc.keepTerm && tc.keepVote
			broken, restarts := 0, 0
			for seed := range uint64(simulations) {
				net := newNetwork(t, seed, faults{loss: 0.1, duplicate: 0.1, maxDelay: 8})
				net.tolerant = !safe
				for range 1000 {
					if net.random.IntN(5) == 0 {
						net.restart(ids[net.random.IntN(len(ids))], memory{term: tc.keepTerm, vote: tc.keepVote, log: true})
						restarts++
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
				net.waitForLeader(1000)
			}

			t.Logf("%d reinicios; alguna regla de seguridad rota en %d de %d simulaciones", restarts, broken, simulations)
			if !safe && broken == 0 {
				t.Fatalf("ninguna simulación rompió una regla de seguridad: la prueba no ve el daño de olvidar")
			}
		})
	}
}
