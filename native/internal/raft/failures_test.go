package raft

import (
	"slices"
	"testing"
)

const seeds = 200

var networks = []struct {
	name   string
	faults faults
}{
	{"sin fallos", faults{maxDelay: 1}},
	{"10% perdidos, 10% duplicados, hasta 2 ticks", faults{loss: 0.1, duplicate: 0.1, maxDelay: 2}},
	{"30% perdidos, 20% duplicados, hasta 3 ticks", faults{loss: 0.3, duplicate: 0.2, maxDelay: 3}},
	{"10% perdidos, 10% duplicados, hasta 8 ticks", faults{loss: 0.1, duplicate: 0.1, maxDelay: 8}},
}

func TestALeaderIsElectedDespiteLostDelayedAndDuplicatedMessages(t *testing.T) {
	for _, tc := range networks {
		t.Run(tc.name, func(t *testing.T) {
			var waits []int
			for seed := range uint64(seeds) {
				net := newNetwork(t, seed, tc.faults)
				_, _, ticks := net.waitForLeader(1000)
				waits = append(waits, ticks)
				net.run(500)
				net.waitForLeader(1000)
			}
			t.Logf("primer líder: mediana %d ticks, p99 %d", median(waits), percentile99(waits))
		})
	}
}

func TestWhenTheLeaderFallsAnotherIsElectedAndAgainWithTwoDown(t *testing.T) {
	for _, tc := range networks {
		t.Run(tc.name, func(t *testing.T) {
			var waits []int
			for seed := range uint64(seeds) {
				net := newNetwork(t, seed, tc.faults)
				first, firstTerm, _ := net.waitForLeader(1000)

				net.crash(first)
				second, secondTerm, ticks := net.waitForLeader(1000)
				waits = append(waits, ticks)
				if second == first || secondTerm <= firstTerm {
					t.Fatalf("semilla %d: tras caer %s (mandato %d) quedó %s en el mandato %d", seed, first, firstTerm, second, secondTerm)
				}

				net.crash(second)
				third, thirdTerm, _ := net.waitForLeader(1000)
				if third == first || third == second || thirdTerm <= secondTerm {
					t.Fatalf("semilla %d: con %s y %s caídos quedó %s en el mandato %d", seed, first, second, third, thirdTerm)
				}
				net.run(500)
				net.waitForLeader(1000)
			}
			t.Logf("tras caer el líder: mediana %d ticks, p99 %d", median(waits), percentile99(waits))
		})
	}
}

func TestWithThreeNodesDownThereIsNoNewLeaderUntilOneComesBack(t *testing.T) {
	for _, tc := range networks {
		t.Run(tc.name, func(t *testing.T) {
			for seed := range uint64(seeds) {
				net := newNetwork(t, seed, tc.faults)
				leader, term, _ := net.waitForLeader(1000)
				alive := othersThan(leader)[:2]
				net.crash(othersThan(alive...)...)

				net.run(1000)
				if newest := net.newestLeaderTerm(); newest != term {
					t.Fatalf("semilla %d: con 3 caídos %s ganó el mandato %d", seed, net.leaders[newest], newest)
				}
				for _, id := range alive {
					if got := net.nodes[id].Status().Term; got <= term {
						t.Fatalf("semilla %d: %s sigue en el mandato %d y no intentó presentarse", seed, id, got)
					}
				}

				net.revive(othersThan(leader, alive[0], alive[1])[0])
				if _, newTerm, _ := net.waitForLeader(1000); newTerm <= term {
					t.Fatalf("semilla %d: al volver uno ganó el mandato %d, que no es nuevo", seed, newTerm)
				}
			}
		})
	}
}

func TestAnOldLeaderThatComesBackFollowsTheNewOne(t *testing.T) {
	for seed := range uint64(seeds) {
		net := newNetwork(t, seed, faults{maxDelay: 1})
		old, oldTerm, _ := net.waitForLeader(1000)
		net.crash(old)
		current, term, _ := net.waitForLeader(1000)

		net.revive(old)
		if got := net.nodes[old].Status(); got.Role != Leader || got.Term != oldTerm {
			t.Fatalf("semilla %d: al volver %s debería creerse aún líder del mandato %d, y es %+v", seed, old, oldTerm, got)
		}
		net.run(50)
		if l, tm := net.leader(); l != current || tm != term {
			t.Fatalf("semilla %d: el líder %s del mandato %d cambió a %q del mandato %d al volver %s", seed, current, term, l, tm, old)
		}
		if got, want := net.nodes[old].Status(), (Status{ID: old, Role: Follower, Term: term, Leader: current}); got != want {
			t.Fatalf("semilla %d: Status() = %+v, quería %+v", seed, got, want)
		}
	}
}

func TestALeaderCutOffWithOneNodeIsReplacedAndFollowsAfterTheCutHeals(t *testing.T) {
	for seed := range uint64(seeds) {
		net := newNetwork(t, seed, faults{maxDelay: 1})
		old, oldTerm, _ := net.waitForLeader(1000)
		minority := []string{old, othersThan(old)[0]}
		majority := othersThan(minority...)

		net.partition(minority, majority)
		current, term, _ := net.waitForLeader(1000)
		if !slices.Contains(majority, current) || term <= oldTerm {
			t.Fatalf("semilla %d: el lado de 3 eligió a %s en el mandato %d", seed, current, term)
		}
		net.run(500)
		if got := net.nodes[old].Status(); got.Role != Leader || got.Term != oldTerm {
			t.Fatalf("semilla %d: aislado, %s debería creerse aún líder del mandato %d, y es %+v", seed, old, oldTerm, got)
		}
		for newer, id := range net.leaders {
			if newer > oldTerm && !slices.Contains(majority, id) {
				t.Fatalf("semilla %d: %s ganó el mandato %d desde el lado de 2", seed, id, newer)
			}
		}

		net.heal()
		net.run(50)
		if l, tm := net.leader(); l != current || tm != term {
			t.Fatalf("semilla %d: al juntarse el líder %s del mandato %d cambió a %q del mandato %d", seed, current, term, l, tm)
		}
	}
}

func TestTwoNodesCutOffKeepCampaigningAndTheLeaderAfterTheCutReachesTheirTerm(t *testing.T) {
	for seed := range uint64(seeds) {
		net := newNetwork(t, seed, faults{maxDelay: 1})
		leader, term, _ := net.waitForLeader(1000)
		minority := othersThan(leader)[:2]
		majority := othersThan(minority...)

		net.partition(minority, majority)
		net.run(500)
		if l, tm := net.leader(); l != leader || tm != term {
			t.Fatalf("semilla %d: con 3 de su lado el líder %s del mandato %d cambió a %q del mandato %d", seed, leader, term, l, tm)
		}
		if newest := net.newestLeaderTerm(); newest != term {
			t.Fatalf("semilla %d: %s ganó el mandato %d desde el lado de 2", seed, net.leaders[newest], newest)
		}
		highest := max(net.nodes[minority[0]].Status().Term, net.nodes[minority[1]].Status().Term)
		if highest <= term {
			t.Fatalf("semilla %d: los aislados no se presentaron", seed)
		}

		net.heal()
		if _, newTerm, _ := net.waitForLeader(1000); newTerm < highest {
			t.Fatalf("semilla %d: el líder final es del mandato %d, menor que el %d de los aislados", seed, newTerm, highest)
		}
	}
}

func TestALeaderThatLosesTheLinkToOneNodeStepsDownAndThereIsAlwaysALeaderAgain(t *testing.T) {
	var changes []int
	for seed := range uint64(seeds) {
		net := newNetwork(t, seed, faults{maxDelay: 1})
		leader, term, _ := net.waitForLeader(1000)
		net.breakLink(leader, othersThan(leader)[0])

		net.run(100)
		if got := net.nodes[leader].Status(); got.Term <= term {
			t.Fatalf("semilla %d: %s no se enteró del mandato nuevo y sigue en %+v", seed, leader, got)
		}
		before := len(net.leaders)
		for range 10 {
			net.run(100)
			net.waitForLeader(1000)
		}
		changes = append(changes, len(net.leaders)-before)

		net.heal()
		current, currentTerm, _ := net.waitForLeader(1000)
		net.run(500)
		if l, tm := net.leader(); l != current || tm != currentTerm {
			t.Fatalf("semilla %d: con el enlace arreglado el líder %s del mandato %d cambió a %q del mandato %d", seed, current, currentTerm, l, tm)
		}
	}
	t.Logf("con el enlace roto: %d líderes nuevos por cada 1000 ticks de mediana, p99 %d", median(changes), percentile99(changes))
}
