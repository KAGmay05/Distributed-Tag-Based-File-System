package store

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"tagfs/internal/api"
)

func TestDeleteRemovesTheContent(t *testing.T) {
	s := openStore(t, t.TempDir())
	mustPut(t, s, key, data)

	deleted, err := s.Delete(key)

	if err != nil || !deleted {
		t.Fatalf("Delete = %v, %v; se esperaba true y nil", deleted, err)
	}
	if _, err := s.Get(key); err != ErrNotFound {
		t.Fatalf("Get tras borrar = %v; se esperaba ErrNotFound", err)
	}
	if got := mustList(t, s); len(got) != 0 {
		t.Fatalf("List tras borrar = %v; se esperaba vacía", got)
	}
}

func TestDeleteOnlyRemovesThatContent(t *testing.T) {
	s := openStore(t, t.TempDir())
	contents, hashes := three()
	for _, content := range contents {
		mustPut(t, s, Hash(content), content)
	}

	if _, err := s.Delete(hashes[1]); err != nil {
		t.Fatal(err)
	}

	want := []string{hashes[0], hashes[2]}
	if got := mustList(t, s); !slices.Equal(got, want) {
		t.Fatalf("List = %v; se esperaba %v", got, want)
	}
}

func TestDeletingTwiceIsNotAnError(t *testing.T) {
	s := openStore(t, t.TempDir())
	mustPut(t, s, key, data)
	if _, err := s.Delete(key); err != nil {
		t.Fatal(err)
	}

	deleted, err := s.Delete(key)

	if err != nil || deleted {
		t.Fatalf("segundo Delete = %v, %v; se esperaba false y nil", deleted, err)
	}
}

func TestDeleteRemovesADamagedCopyToo(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir)
	mustPut(t, s, key, data)
	os.WriteFile(filepath.Join(dir, key), []byte("dañado"), 0o644)

	if deleted, err := s.Delete(key); err != nil || !deleted {
		t.Fatalf("Delete de una copia dañada = %v, %v; se esperaba true y nil", deleted, err)
	}
}

func TestDeleteRefusesABadHash(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir)
	// Un archivo fuera de la carpeta que un "hash" malicioso intentaría borrar.
	outside := filepath.Join(filepath.Dir(dir), "fuera.txt")
	os.WriteFile(outside, []byte("no tocar"), 0o644)
	t.Cleanup(func() { os.Remove(outside) })

	for _, bad := range []string{"", "abc", "../fuera.txt", string(make([]byte, 64))} {
		if _, err := s.Delete(bad); !errors.Is(err, ErrBadHash) {
			t.Errorf("Delete(%q) = %v; se esperaba ErrBadHash", bad, err)
		}
	}
	if _, err := os.Stat(outside); err != nil {
		t.Fatalf("el archivo de fuera desapareció: %v", err)
	}
}

func TestDeleteLeavesFoldersAndHalfWrittenFilesAlone(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir)
	folder := Hash([]byte("una carpeta"))
	os.Mkdir(filepath.Join(dir, folder), 0o755)

	deleted, err := s.Delete(folder)

	if err != nil || deleted {
		t.Fatalf("Delete de una carpeta = %v, %v; se esperaba false y nil", deleted, err)
	}
	if _, err := os.Stat(filepath.Join(dir, folder)); err != nil {
		t.Fatalf("la carpeta desapareció: %v", err)
	}
}

func TestPutAfterDeleteStoresItAgain(t *testing.T) {
	s := openStore(t, t.TempDir())
	mustPut(t, s, key, data)
	if _, err := s.Delete(key); err != nil {
		t.Fatal(err)
	}

	mustPut(t, s, key, data)

	if got, err := s.Get(key); err != nil || string(got) != string(data) {
		t.Fatalf("Get = %q, %v; se esperaba %q", got, err, data)
	}
}

func TestDeleteOverHTTP(t *testing.T) {
	dir := t.TempDir()
	url := startServer(t, dir)
	mustPut(t, openStore(t, dir), key, data)

	var first, second api.ContentDeleteResponse
	status1 := post(t, url, api.PathStoreDelete, api.ContentRequest{Hash: key}, &first)
	status2 := post(t, url, api.PathStoreDelete, api.ContentRequest{Hash: key}, &second)

	if status1 != http.StatusOK || !first.Deleted {
		t.Fatalf("primer POST %s = %d %+v; se esperaba 200 deleted=true", api.PathStoreDelete, status1, first)
	}
	if status2 != http.StatusOK || second.Deleted {
		t.Fatalf("segundo POST %s = %d %+v; se esperaba 200 deleted=false", api.PathStoreDelete, status2, second)
	}
}

func TestDeleteOverHTTPRefusesABadHash(t *testing.T) {
	url := startServer(t, t.TempDir())

	var resp api.ErrorResponse
	status := post(t, url, api.PathStoreDelete, api.ContentRequest{Hash: "../otro"}, &resp)

	wantError(t, status, resp, api.InvalidRequest)
}

func TestClientDelete(t *testing.T) {
	ctx := context.Background()
	c := NewClient(startServer(t, t.TempDir()))
	if err := c.Put(ctx, key, data); err != nil {
		t.Fatal(err)
	}

	deleted, err := c.Delete(ctx, key)
	if err != nil || !deleted {
		t.Fatalf("Delete = %v, %v; se esperaba true y nil", deleted, err)
	}
	if has, err := c.Has(ctx, key); err != nil || has {
		t.Fatalf("Has tras borrar = %v, %v; se esperaba false y nil", has, err)
	}
	if deleted, err := c.Delete(ctx, key); err != nil || deleted {
		t.Fatalf("segundo Delete = %v, %v; se esperaba false y nil", deleted, err)
	}
}

func TestClientDeleteOfAStoreThatDoesNotAnswerIsStorageUnavailable(t *testing.T) {
	c := NewClient("http://127.0.0.1:1")

	_, err := c.Delete(context.Background(), key)

	wantName(t, err, api.StorageUnavailable)
}
