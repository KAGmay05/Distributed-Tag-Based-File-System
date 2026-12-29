package raft

import (
	"bytes"
	"testing"
)

func benchmarkSaveLog(b *testing.B, s Storage, batch int) {
	command := bytes.Repeat([]byte("x"), 200)
	next := uint64(1)
	for b.Loop() {
		entries := make([]Entry, batch)
		for i := range entries {
			entries[i] = Entry{Index: next, Term: 1, Command: command}
			next++
		}
		if err := s.SaveLog(next-uint64(batch)-1, entries); err != nil {
			b.Fatalf("SaveLog: %v", err)
		}
	}
}

func openBenchDisk(b *testing.B) *DiskStorage {
	s, err := OpenDiskStorage(b.TempDir())
	if err != nil {
		b.Fatalf("OpenDiskStorage: %v", err)
	}
	b.Cleanup(func() { s.Close() })
	return s
}

func BenchmarkMemorySaveLogOneEntry(b *testing.B) {
	benchmarkSaveLog(b, &MemoryStorage{}, 1)
}

func BenchmarkDiskSaveLogOneEntry(b *testing.B) {
	benchmarkSaveLog(b, openBenchDisk(b), 1)
}

func BenchmarkDiskSaveLogTenEntries(b *testing.B) {
	benchmarkSaveLog(b, openBenchDisk(b), 10)
}

func BenchmarkDiskSaveState(b *testing.B) {
	s := openBenchDisk(b)
	term := uint64(0)
	for b.Loop() {
		term++
		if err := s.SaveState(HardState{Term: term, Vote: "n2"}); err != nil {
			b.Fatalf("SaveState: %v", err)
		}
	}
}
