package store

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"tagfs/internal/api"
)

func mustList(t *testing.T, s *Store) []string {
	t.Helper()
	hashes, err := s.List()
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	return hashes
}

// three devuelve tres contenidos y sus hashes, ordenados por hash.
func three() ([][]byte, []string) {
	contents := [][]byte{[]byte("uno"), []byte("dos"), []byte("tres")}
	hashes := []string{Hash(contents[0]), Hash(contents[1]), Hash(contents[2])}
	slices.Sort(hashes)
	return contents, hashes
}

func TestListOfAnEmptyStoreIsAnEmptyList(t *testing.T) {
	s := openStore(t, t.TempDir())

	hashes := mustList(t, s)

	if hashes == nil || len(hashes) != 0 {
		t.Fatalf("List = %#v; se esperaba una lista vacía (no nil)", hashes)
	}
}

func TestListGivesEveryStoredHashInOrder(t *testing.T) {
	s := openStore(t, t.TempDir())
	contents, want := three()
	for _, content := range contents {
		mustPut(t, s, Hash(content), content)
	}
	mustPut(t, s, Hash(contents[0]), contents[0]) // repetido: sigue siendo uno

	if got := mustList(t, s); !slices.Equal(got, want) {
		t.Fatalf("List = %v; se esperaba %v", got, want)
	}
}

func TestListSkipsHalfWrittenAndForeignFiles(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir)
	mustPut(t, s, key, data)
	// Cosas que pueden aparecer en la carpeta y no son contenidos.
	os.WriteFile(filepath.Join(dir, tempPrefix+"123"), []byte("a medias"), 0o644)
	os.WriteFile(filepath.Join(dir, "notas.txt"), []byte("no es un hash"), 0o644)
	os.Mkdir(filepath.Join(dir, Hash([]byte("una carpeta"))), 0o755)

	if got := mustList(t, s); !slices.Equal(got, []string{key}) {
		t.Fatalf("List = %v; se esperaba solo %v", got, key)
	}
}

func TestListShowsADamagedCopyThatGetThenRefuses(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir)
	mustPut(t, s, key, data)
	os.WriteFile(filepath.Join(dir, key), []byte("dañado"), 0o644)

	if got := mustList(t, s); !slices.Equal(got, []string{key}) {
		t.Fatalf("List = %v; la copia dañada debía aparecer", got)
	}
	if _, err := s.Get(key); err != ErrCorrupted {
		t.Fatalf("Get de la copia dañada = %v; se esperaba ErrCorrupted", err)
	}
}

func TestListOverHTTP(t *testing.T) {
	dir := t.TempDir()
	url := startServer(t, dir)
	contents, want := three()
	s := openStore(t, dir)
	for _, content := range contents {
		mustPut(t, s, Hash(content), content)
	}

	var resp api.ContentListResponse
	status := post(t, url, api.PathStoreList, struct{}{}, &resp)

	if status != http.StatusOK || !slices.Equal(resp.Hashes, want) {
		t.Fatalf("POST %s = %d %v; se esperaba 200 %v", api.PathStoreList, status, resp.Hashes, want)
	}
}

func TestListRefusesABigBody(t *testing.T) {
	url := startServer(t, t.TempDir())

	var resp api.ErrorResponse
	status := post(t, url, api.PathStoreList, map[string]string{"relleno": string(make([]byte, 4096))}, &resp)

	wantError(t, status, resp, api.InvalidRequest)
}

func TestClientList(t *testing.T) {
	ctx := context.Background()
	c := NewClient(startServer(t, t.TempDir()))
	if hashes, err := c.List(ctx); err != nil || hashes == nil || len(hashes) != 0 {
		t.Fatalf("List de un store vacío = %#v, %v; se esperaba [] y nil", hashes, err)
	}
	contents, want := three()
	for _, content := range contents {
		if err := c.Put(ctx, Hash(content), content); err != nil {
			t.Fatal(err)
		}
	}

	hashes, err := c.List(ctx)

	if err != nil || !slices.Equal(hashes, want) {
		t.Fatalf("List = %v, %v; se esperaba %v", hashes, err, want)
	}
}

func TestClientListOfAStoreThatDoesNotAnswerIsStorageUnavailable(t *testing.T) {
	// Un store que no existe: el puerto 1 nunca tiene a nadie escuchando.
	c := NewClient("http://127.0.0.1:1")

	_, err := c.List(context.Background())

	wantName(t, err, api.StorageUnavailable)
}
