package raft

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func openDisk(t *testing.T, dir string) *DiskStorage {
	t.Helper()
	s, err := OpenDiskStorage(dir)
	if err != nil {
		t.Fatalf("OpenDiskStorage: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func reopen(t *testing.T, s *DiskStorage) *DiskStorage {
	t.Helper()
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	return openDisk(t, s.dir)
}

func checkDisk(t *testing.T, s Storage, state HardState, log ...Entry) {
	t.Helper()
	gotState, gotLog, err := s.Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if gotState != state || !sameEntries(gotLog, log) {
		t.Fatalf("Load() = %+v %s, quería %+v %s", gotState, describe(gotLog), state, describe(log))
	}
}

func saveDiskLog(t *testing.T, s Storage, keep uint64, entries ...Entry) {
	t.Helper()
	if err := s.SaveLog(keep, entries); err != nil {
		t.Fatalf("SaveLog(%d, %s): %v", keep, describe(entries), err)
	}
}

func logBytes(t *testing.T, dir string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, logFileName))
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	return data
}

func rawRecord(payload string) []byte {
	record := binary.BigEndian.AppendUint32(nil, uint32(len(payload)))
	record = binary.BigEndian.AppendUint32(record, crc32.Checksum([]byte(payload), castagnoli))
	return append(record, payload...)
}

func threeEntries() []Entry {
	return []Entry{entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 2, "c")}
}

func diskWithThree(t *testing.T) (dir string, full []byte, endOfTwo int) {
	t.Helper()
	dir = t.TempDir()
	s := openDisk(t, dir)
	saveDiskLog(t, s, 0, threeEntries()...)
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	full = logBytes(t, dir)
	return dir, full, int(s.ends[1])
}

func TestAFreshFolderIsCreatedWithAnEmptyLog(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "raft", "n1")
	s := openDisk(t, dir)

	checkDisk(t, s, HardState{})
	checkNames(t, dir, logFileName)
}

func TestStateAndLogSurviveReopening(t *testing.T) {
	dir := t.TempDir()
	s := openDisk(t, dir)
	if err := s.SaveState(HardState{Term: 3, Vote: "n2"}); err != nil {
		t.Fatalf("SaveState: %v", err)
	}
	raw := Entry{Index: 3, Term: 3, Command: []byte{0, 255, '\n', '"'}}
	saveDiskLog(t, s, 0, noop(1, 1), entry(2, 1, "a"), raw)

	s = reopen(t, s)
	checkDisk(t, s, HardState{Term: 3, Vote: "n2"}, noop(1, 1), entry(2, 1, "a"), raw)

	saveDiskLog(t, s, 3, entry(4, 3, "d"))
	s = reopen(t, s)
	checkDisk(t, s, HardState{Term: 3, Vote: "n2"}, noop(1, 1), entry(2, 1, "a"), raw, entry(4, 3, "d"))
	checkNames(t, dir, logFileName, stateFileName)
}

func TestTheLogFileHoldsLengthChecksumAndJSONForEachEntry(t *testing.T) {
	dir := t.TempDir()
	s := openDisk(t, dir)
	saveDiskLog(t, s, 0, entry(1, 2, "a"), noop(2, 2))

	want := append(rawRecord(`{"index":1,"term":2,"command":"YQ=="}`), rawRecord(`{"index":2,"term":2}`)...)
	if got := logBytes(t, dir); !bytes.Equal(got, want) {
		t.Fatalf("el log tiene\n%q\nquería\n%q", got, want)
	}
}

func onDisk(t *testing.T, dir string) (HardState, []Entry) {
	t.Helper()
	state, err := loadState(dir)
	if err != nil {
		t.Fatalf("loadState: %v", err)
	}
	data := logBytes(t, dir)
	entries, ends, err := parseLog(data)
	if err != nil {
		t.Fatalf("parseLog: %v", err)
	}
	end := int64(0)
	if len(ends) > 0 {
		end = ends[len(ends)-1]
	}
	if end != int64(len(data)) {
		t.Fatalf("el log tiene %d bytes y sus entradas acaban en el %d", len(data), end)
	}
	return state, entries
}

func TestTheDiskStorageBehavesLikeTheMemoryStorage(t *testing.T) {
	random := rand.New(rand.NewPCG(7, 0))
	memory := &MemoryStorage{}
	dir := t.TempDir()
	disk := openDisk(t, dir)
	reopened := 0
	for step := range 400 {
		count := uint64(len(memory.log))
		keep := count
		if random.IntN(3) == 0 {
			keep = uint64(random.IntN(int(count) + 1))
		}
		var entries []Entry
		for i := range random.IntN(4) {
			command := make([]byte, random.IntN(12))
			for j := range command {
				command[j] = byte(random.IntN(256))
			}
			entries = append(entries, Entry{Index: keep + 1 + uint64(i), Term: uint64(step + 1), Command: command})
		}
		if random.IntN(10) == 0 {
			if len(entries) == 0 {
				keep = count + 1 + uint64(random.IntN(3))
			} else {
				entries[0].Index = keep + 2
			}
			errMemory, errDisk := memory.SaveLog(keep, entries), disk.SaveLog(keep, entries)
			if errMemory == nil || errDisk == nil {
				t.Fatalf("paso %d: SaveLog(%d, %s) dio %v en memoria y %v en disco", step, keep, describe(entries), errMemory, errDisk)
			}
		} else {
			saveDiskLog(t, memory, keep, entries...)
			saveDiskLog(t, disk, keep, entries...)
		}
		if random.IntN(8) == 0 {
			state := HardState{Term: uint64(step), Vote: fmt.Sprint("n", random.IntN(6))}
			if err := memory.SaveState(state); err != nil {
				t.Fatalf("SaveState: %v", err)
			}
			if err := disk.SaveState(state); err != nil {
				t.Fatalf("SaveState: %v", err)
			}
		}
		if random.IntN(15) == 0 {
			disk = reopen(t, disk)
			reopened++
		}
		state, log, _ := memory.Load()
		if gotState, gotLog := onDisk(t, dir); gotState != state || !sameEntries(gotLog, log) {
			t.Fatalf("paso %d: en disco hay %+v %s, quería %+v %s", step, gotState, describe(gotLog), state, describe(log))
		}
	}
	checkDisk(t, disk, memory.state, memory.log...)
	if reopened == 0 {
		t.Fatalf("la prueba nunca volvió a abrir el disco")
	}
}

func TestSaveLogRefusesHolesWithoutTouchingTheFile(t *testing.T) {
	cases := []struct {
		name    string
		keep    uint64
		entries []Entry
	}{
		{"conservar más de las que hay", 4, nil},
		{"la primera nueva no va justo detrás", 1, []Entry{entry(3, 2, "x")}},
		{"hueco entre las nuevas", 3, []Entry{entry(4, 2, "d"), entry(6, 2, "f")}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			s := openDisk(t, dir)
			saveDiskLog(t, s, 0, threeEntries()...)
			before := logBytes(t, dir)

			if err := s.SaveLog(tc.keep, tc.entries); err == nil {
				t.Fatalf("SaveLog(%d, %s) no dio error", tc.keep, describe(tc.entries))
			}
			if !bytes.Equal(logBytes(t, dir), before) {
				t.Fatalf("un SaveLog rechazado cambió el archivo")
			}
			saveDiskLog(t, s, 3, entry(4, 2, "d"))
			checkDisk(t, reopen(t, s), HardState{}, append(threeEntries(), entry(4, 2, "d"))...)
		})
	}
}

func TestATornLastRecordIsCutOffWhereverTheWriteStopped(t *testing.T) {
	dir, full, endOfTwo := diskWithThree(t)
	endOfOne := int(binary.BigEndian.Uint32(full)) + recordHeader
	for cut := 1; cut < len(full); cut++ {
		if cut == endOfOne || cut == endOfTwo {
			continue
		}
		writeRaw(t, dir, logFileName, string(full[:cut]))
		s := openDisk(t, dir)

		kept, keptBytes := threeEntries()[:2], full[:endOfTwo]
		if cut < endOfOne {
			kept, keptBytes = nil, nil
		} else if cut < endOfTwo {
			kept, keptBytes = threeEntries()[:1], full[:endOfOne]
		}
		checkDisk(t, s, HardState{}, kept...)
		if got := logBytes(t, dir); !bytes.Equal(got, keptBytes) {
			t.Fatalf("cortado en el byte %d: quedaron %d bytes, quería %d", cut, len(got), len(keptBytes))
		}
		next := entry(uint64(len(kept))+1, 3, "nueva")
		saveDiskLog(t, s, uint64(len(kept)), next)
		s = reopen(t, s)
		checkDisk(t, s, HardState{}, append(kept, next)...)
		s.Close()
	}
}

func TestZerosOrABadChecksumAtTheEndAreCutOff(t *testing.T) {
	cases := []struct {
		name   string
		change func(full []byte, endOfTwo int) []byte
		kept   int
	}{
		{"ceros detrás de todas", func(full []byte, _ int) []byte { return append(full, make([]byte, 4096)...) }, 3},
		{"ceros en lugar de la última", func(full []byte, endOfTwo int) []byte {
			return append(full[:endOfTwo], make([]byte, len(full)-endOfTwo)...)
		}, 2},
		{"la última no coincide con su suma", func(full []byte, _ int) []byte {
			full[len(full)-3] ^= 0x01
			return full
		}, 2},
		{"la última no coincide y hay ceros detrás", func(full []byte, _ int) []byte {
			full[len(full)-3] ^= 0x01
			return append(full, make([]byte, 512)...)
		}, 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir, full, endOfTwo := diskWithThree(t)
			keptBytes := slices.Clone(full[:endOfTwo])
			if tc.kept == 3 {
				keptBytes = slices.Clone(full)
			}
			writeRaw(t, dir, logFileName, string(tc.change(full, endOfTwo)))
			s := openDisk(t, dir)

			checkDisk(t, s, HardState{}, threeEntries()[:tc.kept]...)
			if got := logBytes(t, dir); !bytes.Equal(got, keptBytes) {
				t.Fatalf("quedaron %d bytes, quería %d", len(got), len(keptBytes))
			}
		})
	}
}

func TestDamageThatIsNotATornEndIsAnErrorAndNothingIsCut(t *testing.T) {
	good := func(index uint64) []byte {
		records, _ := encodeRecords([]Entry{entry(index, 1, "x")})
		return records
	}
	cases := []struct {
		name    string
		content func(full []byte, endOfTwo int) []byte
		want    string
	}{
		{"la segunda no coincide con su suma", func(full []byte, endOfTwo int) []byte {
			full[endOfTwo-3] ^= 0x01
			return full
		}, "suma de control"},
		{"suma buena y JSON roto en medio", func([]byte, int) []byte {
			return bytes.Join([][]byte{good(1), rawRecord("hola"), good(3)}, nil)
		}, "no se entiende"},
		{"suma buena y JSON roto al final", func([]byte, int) []byte {
			return bytes.Join([][]byte{good(1), rawRecord(`{"index":2,`)}, nil)
		}, "no se entiende"},
		{"entradas que no van seguidas", func([]byte, int) []byte {
			return bytes.Join([][]byte{good(1), good(3)}, nil)
		}, "lugar de la 2"},
		{"la primera no es la 1", func([]byte, int) []byte { return good(2) }, "lugar de la 1"},
		{"registro vacío con más detrás", func([]byte, int) []byte {
			return bytes.Join([][]byte{good(1), make([]byte, recordHeader), good(2)}, nil)
		}, "no se entiende"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir, full, endOfTwo := diskWithThree(t)
			content := tc.content(full, endOfTwo)
			writeRaw(t, dir, logFileName, string(content))

			s, err := OpenDiskStorage(dir)
			if err == nil {
				s.Close()
				t.Fatalf("OpenDiskStorage aceptó un log dañado")
			}
			if !strings.Contains(err.Error(), logFileName) || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q, quería que nombrara el archivo y dijera %q", err, tc.want)
			}
			if !bytes.Equal(logBytes(t, dir), content) {
				t.Fatalf("cortó un log dañado en vez de dejarlo como estaba")
			}
		})
	}
}

func TestATemporaryLeftByACrashIsRemovedWhenOpening(t *testing.T) {
	dir := t.TempDir()
	s := openDisk(t, dir)
	if err := s.SaveState(HardState{Term: 2}); err != nil {
		t.Fatalf("SaveState: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	writeRaw(t, dir, tempPrefix+"99", `{"term":3`)

	checkDisk(t, openDisk(t, dir), HardState{Term: 2})
	checkNames(t, dir, logFileName, stateFileName)
}

func TestAfterAFailedWriteTheStorageRefusesToWriteAndReopeningRecovers(t *testing.T) {
	dir := t.TempDir()
	s := openDisk(t, dir)
	saveDiskLog(t, s, 0, entry(1, 1, "a"))
	s.file.Close()

	if err := s.SaveLog(1, []Entry{entry(2, 1, "b")}); err == nil {
		t.Fatalf("SaveLog no dio error con el archivo cerrado")
	}
	if err := s.SaveState(HardState{Term: 2}); err == nil {
		t.Fatalf("después de fallar el log, SaveState siguió escribiendo")
	}
	checkDisk(t, openDisk(t, dir), HardState{}, entry(1, 1, "a"))
}

func restartOnDisk(t *testing.T, n *Node, seed uint64) *Node {
	t.Helper()
	config := configFor(n.config.ID, seed)
	config.Storage = reopen(t, n.config.Storage.(*DiskStorage))
	restarted, err := NewNode(config)
	if err != nil {
		t.Fatalf("NewNode al reiniciar: %v", err)
	}
	return restarted
}

func TestANodeOnDiskRemembersItsVoteAndItsLogAfterRestarting(t *testing.T) {
	config := configFor("n1", 1)
	config.Storage = openDisk(t, t.TempDir())
	n, err := NewNode(config)
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	grantedBy(t, n, voteRequest("n2", "n1", 1))

	n = restartOnDisk(t, n, 2)
	if grantedBy(t, n, voteRequest("n3", "n1", 1)) {
		t.Fatalf("después de reiniciar votó por n3 en el mandato en que ya votó por n2")
	}

	n.Step(appendRequest(1, 0, 0, entry(1, 1, "a"), entry(2, 1, "b")))
	n.Step(appendRequest(2, 1, 1, entry(2, 2, "x")))
	n = restartOnDisk(t, n, 3)
	checkLog(t, n, entry(1, 1, "a"), entry(2, 2, "x"))
	if got := n.Status(); got.Term != 2 {
		t.Fatalf("después de reiniciar está en el mandato %d, quería 2", got.Term)
	}
}

func TestADamagedStateFileKeepsTheNodeFromStarting(t *testing.T) {
	dir := t.TempDir()
	writeRaw(t, dir, stateFileName, `{"term":`)
	config := configFor("n1", 1)
	config.Storage = openDisk(t, dir)

	if _, err := NewNode(config); err == nil || !strings.Contains(err.Error(), stateFileName) {
		t.Fatalf("NewNode dio %v, quería un error que nombrara %s", err, stateFileName)
	}
}
