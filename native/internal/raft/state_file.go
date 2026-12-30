package raft

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

const (
	stateFileName = "state.json"
	tempPrefix    = ".tmp-"
)

type stateJSON struct {
	Term *uint64 `json:"term"`
	Vote string  `json:"vote,omitempty"`
}

func loadState(dir string) (HardState, error) {
	path := filepath.Join(dir, stateFileName)
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return HardState{}, nil
	}
	if err != nil {
		return HardState{}, err
	}
	state, err := decodeState(data)
	if err != nil {
		return HardState{}, fmt.Errorf("%s está dañado: %w", path, err)
	}
	return state, nil
}

func decodeState(data []byte) (HardState, error) {
	var saved stateJSON
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&saved); err != nil {
		return HardState{}, err
	}
	if _, err := decoder.Token(); err != io.EOF {
		return HardState{}, errors.New("hay algo más después del estado")
	}
	if saved.Term == nil {
		return HardState{}, errors.New("falta el mandato")
	}
	return HardState{Term: *saved.Term, Vote: saved.Vote}, nil
}

func saveState(dir string, state HardState) error {
	data, err := json.Marshal(stateJSON{Term: &state.Term, Vote: state.Vote})
	if err != nil {
		return err
	}
	return replaceFile(dir, stateFileName, append(data, '\n'))
}

func replaceFile(dir, name string, data []byte) (err error) {
	tmp, err := os.CreateTemp(dir, tempPrefix+"*")
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			tmp.Close()
			os.Remove(tmp.Name())
		}
	}()
	if _, err = tmp.Write(data); err != nil {
		return err
	}
	if err = tmp.Sync(); err != nil {
		return err
	}
	if err = tmp.Close(); err != nil {
		return err
	}
	if err = os.Rename(tmp.Name(), filepath.Join(dir, name)); err != nil {
		return err
	}
	return syncDir(dir)
}

func removeTemps(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.Type().IsRegular() && strings.HasPrefix(entry.Name(), tempPrefix) {
			if err := os.Remove(filepath.Join(dir, entry.Name())); err != nil {
				return err
			}
		}
	}
	return nil
}

func syncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
