package gateway

import (
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"tagfs/internal/api"
	"tagfs/internal/meta"
	"tagfs/internal/ring"
	"tagfs/internal/store"
)

func TestParseStores(t *testing.T) {
	stores, err := ParseStores("nodo1=http://nodo1:8101, nodo2=http://localhost:9000")
	if err != nil || len(stores) != 2 || stores["nodo1"] == nil || stores["nodo2"] == nil {
		t.Fatalf("stores = %v, %v", stores, err)
	}
	for _, list := range []string{
		"",
		"http://nodo1:8101",
		"=http://nodo1:8101",
		"nodo1=",
		"nodo1=nodo1:8101",
		"nodo1=http://a:1,nodo1=http://b:1",
		"nodo1=http://a:1,",
	} {
		if _, err := ParseStores(list); err == nil {
			t.Errorf("aceptó %q", list)
		}
		if _, err := ParseStoreClients(list); err == nil {
			t.Errorf("ParseStoreClients aceptó %q", list)
		}
	}
}

func TestParseStoreClientsGivesTheSameNodesAsParseStores(t *testing.T) {
	list := "nodo1=http://nodo1:8101,nodo2=http://nodo2:8101,nodo3=http://nodo3:8101"

	clients, err := ParseStoreClients(list)
	stores, _ := ParseStores(list)

	if err != nil || len(clients) != 3 || len(stores) != 3 {
		t.Fatalf("clients = %v, %v; stores = %v", clients, err, stores)
	}
	for name := range stores {
		if clients[name] == nil {
			t.Errorf("ParseStoreClients no tiene %s", name)
		}
	}
}

// El gateway completo con meta y cinco stores de verdad, que se hablan por HTTP.
func TestAGatewayWithFiveStores(t *testing.T) {
	dirs, servers := map[string]string{}, map[string]*httptest.Server{}
	var names, entries []string
	for i := 1; i <= 5; i++ {
		name := fmt.Sprintf("nodo%d", i)
		dirs[name] = t.TempDir()
		disk, err := store.Open(dirs[name])
		if err != nil {
			t.Fatal(err)
		}
		servers[name] = httptest.NewServer(store.Handler(disk))
		t.Cleanup(servers[name].Close)
		names = append(names, name)
		entries = append(entries, name+"="+servers[name].URL)
	}
	stores, err := ParseStores(strings.Join(entries, ","))
	if err != nil {
		t.Fatal(err)
	}
	replicas, err := NewReplicas(stores, 3)
	if err != nil {
		t.Fatal(err)
	}
	metaServer := httptest.NewServer(meta.NewServer().Handler())
	t.Cleanup(metaServer.Close)
	users, err := testUsers()
	if err != nil {
		t.Fatal(err)
	}
	gatewayServer := httptest.NewServer(New(meta.NewClient(metaServer.URL), replicas, users).Handler())
	t.Cleanup(gatewayServer.Close)
	s := &system{url: gatewayServer.URL}

	id := s.mustPut(t, photo("r1"))

	order := ring.New(names).NodesFor(contentHash)
	for i, name := range order {
		_, err := os.Stat(filepath.Join(dirs[name], contentHash))
		if hasCopy := err == nil; hasCopy != (i < 3) {
			t.Errorf("%s, en la posición %d del anillo: copia = %v", name, i, hasCopy)
		}
	}

	// Se apaga un nodo con copia y se daña otra: queda una buena.
	servers[order[0]].Close()
	if err := os.WriteFile(filepath.Join(dirs[order[1]], contentHash), []byte("hoxa"), 0o644); err != nil {
		t.Fatal(err)
	}
	got, err := s.get(api.GetRequest{FileID: id})
	if err != nil || string(got.Content) != "hola" {
		t.Fatalf("get = %+v, %v", got, err)
	}
}
