package raft

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"os"
	"path/filepath"
)

const (
	logFileName  = "log"
	recordHeader = 8
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

type DiskStorage struct {
	dir  string
	file *os.File
	ends []int64
	err  error
}

func OpenDiskStorage(dir string) (*DiskStorage, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	if err := removeTemps(dir); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, logFileName)
	_, err := os.Lstat(path)
	created := errors.Is(err, fs.ErrNotExist)
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	s := &DiskStorage{dir: dir, file: file}
	if created {
		if err := syncDir(dir); err != nil {
			file.Close()
			return nil, err
		}
	}
	if _, err := s.readLog(); err != nil {
		file.Close()
		return nil, err
	}
	return s, nil
}

func (s *DiskStorage) Close() error {
	return s.file.Close()
}

func (s *DiskStorage) Load() (HardState, []Entry, error) {
	state, err := loadState(s.dir)
	if err != nil {
		return HardState{}, nil, err
	}
	entries, err := s.readLog()
	if err != nil {
		return HardState{}, nil, err
	}
	return state, entries, nil
}

func (s *DiskStorage) SaveState(state HardState) error {
	if s.err != nil {
		return s.err
	}
	return saveState(s.dir, state)
}

func (s *DiskStorage) SaveLog(keep uint64, entries []Entry) error {
	if s.err != nil {
		return s.err
	}
	count := uint64(len(s.ends))
	if err := checkAppend(keep, count, entries); err != nil {
		return err
	}
	if keep == count && len(entries) == 0 {
		return nil
	}
	records, err := encodeRecords(entries)
	if err != nil {
		return err
	}
	start := s.endOf(keep)
	if keep < count {
		if err := s.file.Truncate(start); err != nil {
			return s.fail(err)
		}
		s.ends = s.ends[:keep]
	}
	if _, err := s.file.WriteAt(records, start); err != nil {
		return s.fail(err)
	}
	if err := s.file.Sync(); err != nil {
		return s.fail(err)
	}
	s.ends = appendEnds(s.ends, start, records)
	return nil
}

func (s *DiskStorage) fail(err error) error {
	s.err = fmt.Errorf("el log quedó a medio escribir: %w", err)
	return s.err
}

func (s *DiskStorage) endOf(count uint64) int64 {
	if count == 0 {
		return 0
	}
	return s.ends[count-1]
}

func (s *DiskStorage) readLog() ([]Entry, error) {
	path := filepath.Join(s.dir, logFileName)
	info, err := s.file.Stat()
	if err != nil {
		return nil, err
	}
	data := make([]byte, info.Size())
	if _, err := io.ReadFull(io.NewSectionReader(s.file, 0, info.Size()), data); err != nil {
		return nil, err
	}
	entries, ends, err := parseLog(data)
	if err != nil {
		return nil, fmt.Errorf("%s está dañado: %w", path, err)
	}
	s.ends = ends
	if end := s.endOf(uint64(len(ends))); end < int64(len(data)) {
		if err := s.file.Truncate(end); err != nil {
			return nil, err
		}
		if err := s.file.Sync(); err != nil {
			return nil, err
		}
	}
	return entries, nil
}

func encodeRecords(entries []Entry) ([]byte, error) {
	var records []byte
	for _, e := range entries {
		payload, err := json.Marshal(e)
		if err != nil {
			return nil, err
		}
		records = binary.BigEndian.AppendUint32(records, uint32(len(payload)))
		records = binary.BigEndian.AppendUint32(records, crc32.Checksum(payload, castagnoli))
		records = append(records, payload...)
	}
	return records, nil
}

func appendEnds(ends []int64, start int64, records []byte) []int64 {
	for pos := 0; pos < len(records); {
		pos += recordHeader + int(binary.BigEndian.Uint32(records[pos:]))
		ends = append(ends, start+int64(pos))
	}
	return ends
}

func parseLog(data []byte) ([]Entry, []int64, error) {
	var entries []Entry
	var ends []int64
	for pos := 0; pos < len(data); {
		rest := data[pos:]
		if allZero(rest) || len(rest) < recordHeader {
			break
		}
		length := binary.BigEndian.Uint32(rest)
		if uint64(length) > uint64(len(rest)-recordHeader) {
			break
		}
		size := recordHeader + int(length)
		payload := rest[recordHeader:size]
		if crc32.Checksum(payload, castagnoli) != binary.BigEndian.Uint32(rest[4:]) {
			if allZero(rest[size:]) {
				break
			}
			return nil, nil, fmt.Errorf("la entrada %d no coincide con su suma de control y hay más detrás", len(entries)+1)
		}
		var e Entry
		if err := json.Unmarshal(payload, &e); err != nil {
			return nil, nil, fmt.Errorf("la entrada %d no se entiende: %w", len(entries)+1, err)
		}
		if want := uint64(len(entries)) + 1; e.Index != want {
			return nil, nil, fmt.Errorf("la entrada %d está en el lugar de la %d", e.Index, want)
		}
		entries = append(entries, e)
		pos += size
		ends = append(ends, int64(pos))
	}
	return entries, ends, nil
}

func allZero(data []byte) bool {
	for _, b := range data {
		if b != 0 {
			return false
		}
	}
	return true
}
