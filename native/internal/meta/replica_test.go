package meta

import (
	"context"
	"encoding/json"
	"maps"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"tagfs/internal/api"
	"tagfs/internal/raft"
)

func TestParsePeers(t *testing.T) {
	peers, err := ParsePeers(" m1=http://a:8102/ , m2=https://b:8102")
	want := map[string]string{"m1": "http://a:8102", "m2": "https://b:8102"}
	if err != nil || !maps.Equal(peers, want) {
		t.Fatalf("ParsePeers = %v, %v; se esperaba %v", peers, err, want)
	}
	if peers, err := ParsePeers("  "); err != nil || len(peers) != 0 {
		t.Fatalf("ParsePeers de una lista vacía = %v, %v; se esperaba una réplica sola", peers, err)
	}
	for _, list := range []string{
		"m1",
		"=http://a:8102",
		"m1=a:8102",
		"m1=ftp://a:8102",
		"m1=http://",
		"m1=http://a:8102,m1=http://b:8102",
		"m1=http://a:8102,",
	} {
		if _, err := ParsePeers(list); err == nil {
			t.Errorf("ParsePeers(%q) no dio error", list)
		}
	}
}

func TestOpenReplicaRefusesToStartWithoutMemoryOrWithoutAPlaceInTheList(t *testing.T) {
	peers := map[string]string{"m1": "http://a:8102", "m2": "http://b:8102"}
	for _, c := range []struct {
		what  string
		id    string
		peers map[string]string
		dir   string
	}{
		{"sin carpeta", "m1", peers, ""},
		{"sin nombre", "", peers, t.TempDir()},
		{"con un nombre que no está en la lista", "m3", peers, t.TempDir()},
		{"con una dirección que no sirve", "m1", map[string]string{"m1": "http://a:8102", "m2": "nada"}, t.TempDir()},
	} {
		if r, err := OpenReplica(c.id, c.peers, c.dir); err == nil {
			r.Close()
			t.Errorf("%s: OpenReplica no dio error", c.what)
		}
	}
}

func startOnDisk(t *testing.T, front *replica, id string, peers map[string]string, dir string) {
	t.Helper()
	r, err := OpenReplica(id, peers, dir)
	if err != nil {
		t.Fatalf("OpenReplica(%s): %v", id, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()

	front.mu.Lock()
	front.handler, front.srv = r.Handler(), r.server
	front.mu.Unlock()
	front.stop = func() {
		front.mu.Lock()
		front.handler = nil
		front.mu.Unlock()
		front.active.Wait()
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run de %s acabó con %v", id, err)
		}
		if err := r.Close(); err != nil {
			t.Errorf("Close de %s: %v", id, err)
		}
	}
}

func stopOnDisk(front *replica) {
	front.stop()
	front.stop = nil
}

func stateText(t *testing.T, srv *Server) string {
	t.Helper()
	srv.mu.Lock()
	defer srv.mu.Unlock()
	data, err := json.Marshal(srv.state)
	if err != nil {
		t.Fatalf("estado: %v", err)
	}
	return string(data)
}

func TestAReplicaOnDiskGetsItsFilesBackWhenItRestarts(t *testing.T) {
	dir := t.TempDir()
	front := &replica{}
	httpServer := httptest.NewServer(front)
	t.Cleanup(httpServer.Close)
	t.Cleanup(func() {
		if front.stop != nil {
			stopOnDisk(front)
		}
	})
	ctx := context.Background()
	c := NewClient(httpServer.URL)
	rename := api.RenameRequest{RequestID: "r1", User: "ana", FileID: "f1", Name: "nuevo.jpg"}

	startOnDisk(t, front, "meta", nil, dir)
	clientPut(t, c, "ana", "f1", "foto")
	version, err := c.Rename(ctx, rename)
	if err != nil {
		t.Fatalf("Rename: %v", err)
	}
	stopOnDisk(front)

	startOnDisk(t, front, "meta", nil, dir)
	file, err := c.Get(ctx, api.GetRequest{User: "ana", FileID: "f1"})
	if err != nil || file.Name != "nuevo.jpg" || !slices.Equal(file.Tags, []string{"foto"}) || file.Version != version {
		t.Fatalf("después de reiniciar, Get = %+v, %v; se esperaba nuevo.jpg con foto en la versión %d", file, err, version)
	}
	if again, err := c.Rename(ctx, rename); err != nil || again != version {
		t.Fatalf("el mismo request_id después de reiniciar dio %d, %v; se esperaba la versión guardada %d", again, err, version)
	}
}

func TestThreeReplicasOnDiskKeepServingWithoutTheLeaderAndCatchItUpWhenItReturns(t *testing.T) {
	ids := []string{"m1", "m2", "m3"}
	fronts := map[string]*replica{}
	peers := map[string]string{}
	dirs := map[string]string{}
	for _, id := range ids {
		fronts[id] = &replica{}
		httpServer := httptest.NewServer(fronts[id])
		t.Cleanup(httpServer.Close)
		peers[id], dirs[id] = httpServer.URL, t.TempDir()
	}
	t.Cleanup(func() {
		for _, id := range ids {
			if fronts[id].stop != nil {
				stopOnDisk(fronts[id])
			}
		}
	})
	for _, id := range ids {
		startOnDisk(t, fronts[id], id, peers, dirs[id])
	}
	c := NewClient(peers["m1"], peers["m2"], peers["m3"])

	clientPut(t, c, "ana", "f1")
	var leader string
	eventually(t, 10*time.Second, "un líder", func() bool {
		for _, id := range ids {
			if fronts[id].srv.runner.Status().Role == raft.Leader {
				leader = id
				return true
			}
		}
		return false
	})
	stopOnDisk(fronts[leader])

	clientPut(t, c, "ana", "f2")
	if _, err := c.Get(context.Background(), api.GetRequest{User: "ana", FileID: "f1"}); err != nil {
		t.Fatalf("sin %s no se pudo leer f1: %v", leader, err)
	}

	startOnDisk(t, fronts[leader], leader, peers, dirs[leader])
	eventually(t, 10*time.Second, leader+" al día después de volver", func() bool {
		back := stateText(t, fronts[leader].srv)
		for _, id := range ids {
			if stateText(t, fronts[id].srv) != back {
				return false
			}
		}
		return strings.Contains(back, `"f1"`) && strings.Contains(back, `"f2"`)
	})
}
