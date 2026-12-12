package store

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

var (
	data = []byte("hola")
	key  = Hash(data)
)

func openStore(t *testing.T, dir string) *Store {
	t.Helper()
	s, err := Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return s
}

func mustPut(t *testing.T, s *Store, hash string, b []byte) {
	t.Helper()
	if err := s.Put(hash, b); err != nil {
		t.Fatalf("Put: %v", err)
	}
}

func mustHas(t *testing.T, s *Store, hash string) bool {
	t.Helper()
	ok, err := s.Has(hash)
	if err != nil {
		t.Fatalf("Has: %v", err)
	}
	return ok
}

// files devuelve los nombres de todo lo que hay en la carpeta.
func files(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

// --- Casos de tests/unit/test_storage_node.py ---

func TestGetReturnsWhatPutStored(t *testing.T) {
	s := openStore(t, t.TempDir())
	mustPut(t, s, key, data)

	got, err := s.Get(key)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("Get = %q, quería %q", got, data)
	}
}

func TestPutRejectsBytesThatDoNotMatchTheKey(t *testing.T) {
	s := openStore(t, t.TempDir())

	err := s.Put(key, []byte("datos danados"))
	if !errors.Is(err, ErrCorrupted) {
		t.Fatalf("Put = %v, quería ErrCorrupted", err)
	}
	if mustHas(t, s, key) {
		t.Fatal("guardó bytes que no coinciden con el hash")
	}
}

func TestRepeatedPutKeepsASingleCopy(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir)
	mustPut(t, s, key, data)
	mustPut(t, s, key, data)

	if got := files(t, dir); len(got) != 1 || got[0] != key {
		t.Fatalf("la carpeta tiene %v, quería solo [%s]", got, key)
	}
}

func TestGetOfUnknownKeyFails(t *testing.T) {
	s := openStore(t, t.TempDir())

	if _, err := s.Get(key); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get = %v, quería ErrNotFound", err)
	}
	if mustHas(t, s, key) {
		t.Fatal("Has dice que tiene un contenido que nunca se guardó")
	}
}

// --- Casos nuevos de la Fase 2 ---

func TestHashMatchesPhase1(t *testing.T) {
	// Valor de hashlib.sha256(b"hola").hexdigest() en Python.
	const want = "b221d9dbb083a7f33428d7c2a3c3198ae925614d70210e28716ccaa7cd4ddb79"
	if key != want {
		t.Fatalf("Hash = %s, quería %s", key, want)
	}
}

func TestDataSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	mustPut(t, openStore(t, dir), key, data)

	// Un Store nuevo sobre la misma carpeta hace de proceso reiniciado.
	got, err := openStore(t, dir).Get(key)
	if err != nil {
		t.Fatalf("Get tras reiniciar: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("Get tras reiniciar = %q, quería %q", got, data)
	}
}

func TestCorruptedCopyIsDetectedAndRepaired(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir)
	mustPut(t, s, key, data)

	// Simula que el disco dañó el archivo.
	if err := os.WriteFile(filepath.Join(dir, key), []byte("hoxa"), 0o644); err != nil {
		t.Fatal(err)
	}

	if _, err := s.Get(key); !errors.Is(err, ErrCorrupted) {
		t.Fatalf("Get = %v, quería ErrCorrupted", err)
	}
	if mustHas(t, s, key) {
		t.Fatal("Has cuenta como sana una copia dañada")
	}

	mustPut(t, s, key, data)
	if got, err := s.Get(key); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("tras reparar, Get = %q, %v", got, err)
	}
}

func TestOpenRemovesLeftoverTemps(t *testing.T) {
	dir := t.TempDir()
	mustPut(t, openStore(t, dir), key, data)

	// Simula un proceso que murió a mitad de un Put.
	leftover := filepath.Join(dir, tempPrefix+"123")
	if err := os.WriteFile(leftover, []byte("medio video"), 0o644); err != nil {
		t.Fatal(err)
	}

	openStore(t, dir)
	if got := files(t, dir); len(got) != 1 || got[0] != key {
		t.Fatalf("tras abrir, la carpeta tiene %v, quería solo [%s]", got, key)
	}
}

func TestBadHashesAreRejected(t *testing.T) {
	s := openStore(t, t.TempDir())
	bad := []string{
		"",
		"abc",
		"../../config",
		key[:63] + "G", // letra fuera de 0-9 a-f
		key[:63] + "/", // separador de carpetas
		"B" + key[1:],  // mayúscula
	}
	for _, h := range bad {
		if err := s.Put(h, data); !errors.Is(err, ErrBadHash) {
			t.Errorf("Put(%q) = %v, quería ErrBadHash", h, err)
		}
		if _, err := s.Get(h); !errors.Is(err, ErrBadHash) {
			t.Errorf("Get(%q) = %v, quería ErrBadHash", h, err)
		}
	}
}

func TestConcurrentPutsOfTheSameContent(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir)

	var wg sync.WaitGroup
	errs := make(chan error, 20)
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- s.Put(key, data)
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("Put concurrente: %v", err)
		}
	}

	if got := files(t, dir); len(got) != 1 || got[0] != key {
		t.Fatalf("la carpeta tiene %v, quería solo [%s]", got, key)
	}
}
