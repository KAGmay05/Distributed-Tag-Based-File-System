package meta

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"tagfs/internal/raft"
)

const (
	raftTick           = 50 * time.Millisecond
	raftHeartbeatTicks = 2
	raftElectionTicks  = 10
	raftMaxEntries     = 32
	raftSendTimeout    = 300 * time.Millisecond
	requestWait        = 2 * time.Second
)

type Replica struct {
	server    *Server
	transport *raft.HTTPTransport
	storage   *raft.DiskStorage
}

func ParsePeers(list string) (map[string]string, error) {
	peers := map[string]string{}
	if strings.TrimSpace(list) == "" {
		return peers, nil
	}
	for _, entry := range strings.Split(list, ",") {
		id, address, found := strings.Cut(strings.TrimSpace(entry), "=")
		if !found || id == "" {
			return nil, fmt.Errorf("se esperaba nombre=dirección y hay %q", entry)
		}
		address = strings.TrimSuffix(strings.TrimSpace(address), "/")
		if u, err := url.Parse(address); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return nil, fmt.Errorf("la dirección de %s no es una URL http: %q", id, address)
		}
		if _, repeated := peers[id]; repeated {
			return nil, fmt.Errorf("la réplica %s está repetida", id)
		}
		peers[id] = address
	}
	return peers, nil
}

func OpenReplica(id string, peers map[string]string, dir string) (*Replica, error) {
	if dir == "" {
		return nil, errors.New("falta la carpeta donde guardar el log de Raft")
	}
	if _, found := peers[id]; len(peers) > 0 && !found {
		return nil, fmt.Errorf("la réplica %s no está en la lista de réplicas", id)
	}
	others := make(map[string]string, len(peers))
	for other, address := range peers {
		if other != id {
			others[other] = address
		}
	}

	storage, err := raft.OpenDiskStorage(dir)
	if err != nil {
		return nil, fmt.Errorf("no se pudo abrir el log de Raft en %s: %w", dir, err)
	}
	r, err := newReplica(id, peers, others, storage)
	if err != nil {
		storage.Close()
		return nil, err
	}
	return r, nil
}

func newReplica(id string, peers, others map[string]string, storage *raft.DiskStorage) (*Replica, error) {
	node, err := raft.NewNode(raft.Config{
		ID:             id,
		Peers:          slices.Sorted(maps.Keys(others)),
		HeartbeatTicks: raftHeartbeatTicks,
		ElectionTicks:  raftElectionTicks,
		MaxEntries:     raftMaxEntries,
		Rand:           rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64())),
		Storage:        storage,
	})
	if err != nil {
		return nil, err
	}
	transport, err := raft.NewHTTPTransport(others, raftSendTimeout)
	if err != nil {
		return nil, err
	}
	server, err := NewReplicatedServer(Replication{
		Node:      node,
		Transport: transport,
		Addresses: peers,
		Tick:      raftTick,
		Wait:      requestWait,
	})
	if err != nil {
		return nil, err
	}
	return &Replica{server: server, transport: transport, storage: storage}, nil
}

func (r *Replica) Handler() http.Handler {
	return r.server.Handler()
}

func (r *Replica) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var sending sync.WaitGroup
	sending.Go(func() { r.transport.Run(ctx) })
	err := r.server.Run(ctx)
	cancel()
	sending.Wait()
	return err
}

func (r *Replica) Close() error {
	return r.storage.Close()
}
