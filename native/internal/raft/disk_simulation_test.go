package raft

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func newDiskNetwork(t *testing.T, seed uint64, f faults) *network {
	t.Helper()
	net := newNetwork(t, seed, f)
	root := t.TempDir()
	for i, id := range ids {
		config := configFor(id, seed*uint64(len(ids))+uint64(i))
		config.Storage = openDisk(t, filepath.Join(root, id))
		n, err := NewNode(config)
		if err != nil {
			t.Fatalf("NewNode(%s): %v", id, err)
		}
		net.nodes[id] = n
	}
	return net
}

func readOrNil(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	return data
}

func writeOrRemove(t *testing.T, path string, data []byte) {
	t.Helper()
	if data == nil {
		if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("Remove: %v", err)
		}
		return
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
}

func sharedEnd(t *testing.T, before, after []byte) int {
	t.Helper()
	old, _, err := parseLog(before)
	if err != nil {
		t.Fatalf("parseLog: %v", err)
	}
	current, ends, err := parseLog(after)
	if err != nil {
		t.Fatalf("parseLog: %v", err)
	}
	same := 0
	for same < len(old) && same < len(current) && sameEntries(old[same:same+1], current[same:same+1]) {
		same++
	}
	if same == 0 {
		return 0
	}
	return int(ends[same-1])
}

func (net *network) stepTearing(id string, m Message) {
	net.tearDuring(id, func() []Message { return net.nodes[id].Step(m) })
}

func (net *network) tearDuring(id string, action func() []Message) {
	net.t.Helper()
	disk := net.nodes[id].config.Storage.(*DiskStorage)
	statePath, logPath := filepath.Join(disk.dir, stateFileName), filepath.Join(disk.dir, logFileName)
	oldState, oldLog := readOrNil(net.t, statePath), readOrNil(net.t, logPath)
	messages := action()
	newState, newLog := readOrNil(net.t, statePath), readOrNil(net.t, logPath)
	if bytes.Equal(oldState, newState) && bytes.Equal(oldLog, newLog) {
		net.send(messages)
		return
	}

	delete(net.tearing, id)
	net.crash(id)
	disk.Close()
	net.tornWrites++
	state, log := newState, newLog
	switch r := net.random.IntN(4); {
	case r == 0:
		state, log = oldState, oldLog
	case r == 1:
		log = oldLog
	default:
		from := sharedEnd(net.t, oldLog, newLog)
		log = newLog[:from+net.random.IntN(len(newLog)-from+1)]
		if net.random.IntN(4) == 0 {
			log = append(slices.Clone(log), make([]byte, 1+net.random.IntN(600))...)
		}
	}
	writeOrRemove(net.t, statePath, state)
	writeOrRemove(net.t, logPath, log)
	if _, ends, err := parseLog(log); err != nil || len(ends) == 0 && len(log) > 0 || len(ends) > 0 && int(ends[len(ends)-1]) < len(log) {
		net.tornTails++
	}
}

func (net *network) randomTear() {
	down := net.downNodes()
	if len(down) > 0 && net.random.IntN(2) == 0 {
		id := down[net.random.IntN(len(down))]
		net.restart(id, everything)
		net.revive(id)
		return
	}
	if len(down)+len(net.tearing) >= 2 {
		return
	}
	if id := ids[net.random.IntN(len(ids))]; !net.down[id] {
		net.tearing[id] = true
	}
}

func sameClusters(t *testing.T, a, b *network) {
	t.Helper()
	for _, id := range ids {
		x, y := a.nodes[id], b.nodes[id]
		if err := y.Err(); err != nil {
			t.Fatalf("semilla %d, tick %d: %s en disco dejó de guardar: %v", a.seed, a.now, id, err)
		}
		if x.Status() != y.Status() || x.votedFor != y.votedFor || x.commit != y.commit || !sameEntries(x.log, y.log) {
			t.Fatalf("semilla %d, tick %d: %s en memoria es %+v (voto %q, commit %d, %d entradas) y en disco %+v (voto %q, commit %d, %d entradas)",
				a.seed, a.now, id, x.Status(), x.votedFor, x.commit, len(x.log), y.Status(), y.votedFor, y.commit, len(y.log))
		}
	}
	if len(a.committed) != len(b.committed) || a.now != b.now {
		t.Fatalf("semilla %d: en memoria %d confirmadas en el tick %d y en disco %d en el tick %d",
			a.seed, len(a.committed), a.now, len(b.committed), b.now)
	}
}

func TestOnDiskTheClusterDoesExactlyWhatItDoesInMemory(t *testing.T) {
	count := 20
	if testing.Short() {
		count = 1
	}
	var took [2]time.Duration
	restarts, committed := 0, 0
	for seed := range uint64(count) {
		f := faults{loss: 0.1, duplicate: 0.1, maxDelay: 8}
		nets := [2]*network{newNetwork(t, seed, f), newDiskNetwork(t, seed, f)}
		for range 1000 {
			for i, net := range nets {
				start := time.Now()
				if net.random.IntN(5) == 0 {
					net.restart(ids[net.random.IntN(len(ids))], everything)
					restarts += 1 - i
				}
				if net.random.IntN(3) == 0 {
					net.propose(fmt.Sprintf("c%d", net.now))
				}
				net.tick()
				took[i] += time.Since(start)
			}
			sameClusters(t, nets[0], nets[1])
		}
		for _, net := range nets {
			net.faults = faults{maxDelay: 1}
			net.catchUp(3000)
		}
		sameClusters(t, nets[0], nets[1])
		committed += len(nets[0].committed)
	}
	t.Logf("%d simulaciones de 1000 ticks, %d reinicios, %d entradas confirmadas; en memoria %v y en disco %v",
		count, restarts, committed, took[0].Round(time.Millisecond), took[1].Round(time.Millisecond))
}

func TestCrashesInTheMiddleOfAWriteNeverBreakSafety(t *testing.T) {
	count := 40
	if testing.Short() {
		count = 1
	}
	torn, tails := 0, 0
	for seed := range uint64(count) {
		net := newDiskNetwork(t, seed, faults{loss: 0.1, duplicate: 0.1, maxDelay: 8})
		net.tearing = make(map[string]bool)
		for range 1000 {
			if net.random.IntN(8) == 0 {
				net.randomTear()
			}
			if net.random.IntN(3) == 0 {
				net.propose(fmt.Sprintf("c%d", net.now))
			}
			net.tick()
		}
		for _, id := range net.downNodes() {
			net.restart(id, everything)
			net.revive(id)
		}
		clear(net.tearing)
		net.faults = faults{maxDelay: 1}
		net.catchUp(3000)
		torn += net.tornWrites
		tails += net.tornTails
	}
	t.Logf("%d caídas a mitad de escritura; en %d el log quedó con un registro a medias o ceros al final", torn, tails)
	if tails == 0 {
		t.Fatalf("ninguna caída dejó el log a medias: la prueba no ve el arreglo del final")
	}
}
