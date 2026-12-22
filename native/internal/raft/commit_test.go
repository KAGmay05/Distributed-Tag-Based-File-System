package raft

import (
	"testing"
)

func withCommit(m Message, commit uint64) Message {
	m.Commit = commit
	return m
}

func checkCommitted(t *testing.T, n *Node, want ...Entry) {
	t.Helper()
	if got := n.Committed(); !sameEntries(got, want) {
		t.Fatalf("Committed() de %s = %s, quería %s", n.config.ID, describe(got), describe(want))
	}
}

func checkCommit(t *testing.T, n *Node, want uint64) {
	t.Helper()
	if n.commit != want {
		t.Fatalf("commit de %s = %d, quería %d", n.config.ID, n.commit, want)
	}
}

func loneLeader(t *testing.T) *Node {
	t.Helper()
	config := configFor("solo", 1)
	config.Peers = nil
	n, err := NewNode(config)
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	for range 2 * electionTicks {
		n.Tick()
	}
	if got := n.Status(); got.Role != Leader {
		t.Fatalf("Status() = %+v, quería líder", got)
	}
	return n
}

func TestANewLeaderWritesAnEmptyEntryOfItsTermAndSendsIt(t *testing.T) {
	n, messages := leaderAt(t, 2, logOf(1, 1)...)

	checkLog(t, n, append(logOf(1, 1), noop(3, 2))...)
	checkMessages(t, messages, appendsToAll(2, 2, 1, noop(3, 2)))
	checkCommitted(t, n)
}

func TestAnEntryIsCommittedOnceThreeOfFiveHaveIt(t *testing.T) {
	n, _ := leaderAt(t, 1)
	propose(t, n, "a")

	n.Step(answerFrom("n2", 1, true, 2))
	checkCommit(t, n, 0)
	checkCommitted(t, n)

	n.Step(answerFrom("n3", 1, true, 2))
	checkCommit(t, n, 2)
	checkCommitted(t, n, noop(1, 1), entry(2, 1, "a"))
	checkCommitted(t, n)
}

func TestTheCommitIsTheHighestIndexThatAMajorityHas(t *testing.T) {
	n, _ := leaderAt(t, 1)
	proposeAll(t, n, 4)

	for _, step := range []struct {
		from   string
		index  uint64
		commit uint64
	}{{"n2", 5, 0}, {"n3", 3, 3}, {"n4", 4, 4}, {"n5", 1, 4}} {
		n.Step(answerFrom(step.from, 1, true, step.index))
		checkCommit(t, n, step.commit)
	}
	checkCommitted(t, n, n.log[:4]...)
}

func TestEntriesOfAnEarlierTermAreOnlyCommittedWithOneOfTheCurrentTerm(t *testing.T) {
	n, _ := leaderAt(t, 3, entry(1, 1, "a"), entry(2, 2, "b"))

	n.Step(answerFrom("n2", 3, true, 2))
	n.Step(answerFrom("n3", 3, true, 2))
	if n.commit != 0 {
		t.Fatalf("confirmó hasta %d contando copias de una entrada del mandato 2", n.commit)
	}
	n.Step(answerFrom("n2", 3, true, 3))
	checkCommit(t, n, 0)

	n.Step(answerFrom("n3", 3, true, 3))
	checkCommit(t, n, 3)
	checkCommitted(t, n, entry(1, 1, "a"), entry(2, 2, "b"), noop(3, 3))
}

func TestALoneNodeCommitsAtOnce(t *testing.T) {
	n := loneLeader(t)
	checkCommitted(t, n, noop(1, 1))

	propose(t, n, "a")
	propose(t, n, "b")
	checkCommitted(t, n, entry(2, 1, "a"), entry(3, 1, "b"))
}

func TestTheLeaderSendsItsCommitAndAFollowerLearnsIt(t *testing.T) {
	leader, _ := leaderAt(t, 1)
	propose(t, leader, "a")
	leader.Step(answerFrom("n2", 1, true, 2))
	leader.Step(answerFrom("n3", 1, true, 2))
	follower := followerNamed(t, "n4", 1)

	_, heartbeats := ticksUntilMessages(t, leader)
	for _, m := range heartbeats {
		if m.Commit != 2 {
			t.Fatalf("el latido %+v no lleva el commit 2", m)
		}
	}
	exchange(t, leader, follower, heartbeats)
	checkCommitted(t, follower, noop(1, 1), entry(2, 1, "a"))
}

func TestAFollowerDoesNotCommitBeyondWhatItChecked(t *testing.T) {
	n := followerWith(t, 2, entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 1, "x"))

	checkAnswer(t, n.Step(withCommit(appendRequest(2, 2, 1), 3)), appendAnswer(2, true, 2))
	checkCommitted(t, n, entry(1, 1, "a"), entry(2, 1, "b"))

	n.Step(withCommit(appendRequest(2, 2, 1, entry(3, 2, "c")), 3))
	checkCommitted(t, n, entry(3, 2, "c"))
}

func TestARefusedOrOlderRequestDoesNotMoveTheCommit(t *testing.T) {
	n := followerWith(t, 2, entry(1, 1, "a"))

	n.Step(withCommit(appendRequest(2, 5, 2), 5))
	n.Step(withCommit(appendRequest(1, 1, 1), 1))
	checkCommit(t, n, 0)
	checkCommitted(t, n)
}

func TestTheCommitNeverGoesBack(t *testing.T) {
	n := followerWith(t, 1, entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 1, "c"))
	n.Step(withCommit(appendRequest(1, 3, 1), 3))
	checkCommitted(t, n, entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 1, "c"))

	n.Step(withCommit(appendRequest(1, 1, 1), 1))
	checkCommit(t, n, 3)
	checkCommitted(t, n)
}

func TestChangingWhatCommittedReturnsDoesNotTouchTheLog(t *testing.T) {
	n, _ := leaderAt(t, 1)
	proposeAll(t, n, 2)
	n.Step(answerFrom("n2", 1, true, 2))
	n.Step(answerFrom("n3", 1, true, 2))
	before := append([]Entry(nil), n.log...)

	got := n.Committed()
	got[0].Index = 99
	_ = append(got, entry(9, 9, "z"))

	checkLog(t, n, before...)
}

func TestWithTwoNodesAwayCommandsAreStillCommittedButWithThreeTheyWait(t *testing.T) {
	for seed := range uint64(50) {
		nodes := newCluster(t, seed)
		id, _ := electWithoutLosses(t, nodes, seed)
		leader, others := nodes[id], othersThan(id)
		handed := make(map[string][]Entry)
		collect := func() {
			for _, id := range ids {
				handed[id] = append(handed[id], nodes[id].Committed()...)
			}
		}
		proposeAt := func(command string, away ...string) {
			_, messages, err := leader.Propose([]byte(command))
			if err != nil {
				t.Fatalf("semilla %d: Propose: %v", seed, err)
			}
			deliver(nodes, messages, away...)
			collect()
		}

		proposeAt("dos fuera", others[:2]...)
		if leader.commit != leader.lastIndex() {
			t.Fatalf("semilla %d: con dos fuera confirmó hasta %d de %d", seed, leader.commit, leader.lastIndex())
		}

		proposeAt("tres fuera", others[:3]...)
		for range 5 * heartbeatTicks {
			tickAll(nodes, others[:3]...)
			collect()
		}
		if leader.commit == leader.lastIndex() {
			t.Fatalf("semilla %d: con tres fuera confirmó la entrada %d", seed, leader.commit)
		}

		for range heartbeatTicks {
			tickAll(nodes, others[:2]...)
			collect()
		}
		if leader.commit != leader.lastIndex() {
			t.Fatalf("semilla %d: al volver uno confirmó hasta %d de %d", seed, leader.commit, leader.lastIndex())
		}

		for range 2 * heartbeatTicks {
			tickAll(nodes)
			collect()
		}
		for _, id := range ids {
			if !sameEntries(handed[id], leader.log) {
				t.Fatalf("semilla %d: %s entregó %s, quería %s", seed, id, describe(handed[id]), describe(leader.log))
			}
		}
	}
}
