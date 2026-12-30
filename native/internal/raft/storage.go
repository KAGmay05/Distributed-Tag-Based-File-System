package raft

import (
	"bytes"
	"fmt"
	"slices"
)

type HardState struct {
	Term uint64
	Vote string
}

type Storage interface {
	Load() (HardState, []Entry, error)
	SaveState(HardState) error
	SaveLog(keep uint64, entries []Entry) error
}

type MemoryStorage struct {
	state HardState
	log   []Entry
}

func (s *MemoryStorage) Load() (HardState, []Entry, error) {
	return s.state, cloneEntries(s.log), nil
}

func (s *MemoryStorage) SaveState(state HardState) error {
	s.state = state
	return nil
}

func (s *MemoryStorage) SaveLog(keep uint64, entries []Entry) error {
	if err := checkAppend(keep, uint64(len(s.log)), entries); err != nil {
		return err
	}
	s.log = append(s.log[:keep], cloneEntries(entries)...)
	return nil
}

func checkAppend(keep, count uint64, entries []Entry) error {
	if keep > count {
		return fmt.Errorf("no se pueden conservar %d entradas: solo hay %d", keep, count)
	}
	for i, e := range entries {
		if want := keep + 1 + uint64(i); e.Index != want {
			return fmt.Errorf("la entrada %d llega en el lugar de la %d", e.Index, want)
		}
	}
	return nil
}

func cloneEntries(entries []Entry) []Entry {
	if len(entries) == 0 {
		return nil
	}
	clone := make([]Entry, len(entries))
	for i, e := range entries {
		clone[i] = Entry{Index: e.Index, Term: e.Term, Command: bytes.Clone(e.Command)}
	}
	return clone
}

func (c Config) validateSaved(state HardState, log []Entry) error {
	if state.Vote != "" && state.Vote != c.ID && !slices.Contains(c.Peers, state.Vote) {
		return fmt.Errorf("el voto es para %q, que no está en el grupo", state.Vote)
	}
	if state.Vote != "" && state.Term == 0 {
		return fmt.Errorf("hay un voto para %q en el mandato 0", state.Vote)
	}
	previous := uint64(0)
	for i, e := range log {
		switch {
		case e.Index != uint64(i)+1:
			return fmt.Errorf("la entrada %d está en el lugar de la %d", e.Index, i+1)
		case e.Term == 0:
			return fmt.Errorf("la entrada %d tiene el mandato 0", e.Index)
		case e.Term < previous:
			return fmt.Errorf("la entrada %d tiene el mandato %d, menor que el %d de la anterior", e.Index, e.Term, previous)
		}
		previous = e.Term
	}
	if previous > state.Term {
		return fmt.Errorf("la última entrada tiene el mandato %d, mayor que el mandato guardado %d", previous, state.Term)
	}
	return nil
}
