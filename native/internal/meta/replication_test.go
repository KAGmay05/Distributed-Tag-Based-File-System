package meta

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"tagfs/internal/api"
	"tagfs/internal/model"
	"tagfs/internal/raft"
)

const replicaTick = 10 * time.Millisecond

var replicaIDs = []string{"m1", "m2", "m3", "m4", "m5"}

func eventually(t *testing.T, limit time.Duration, what string, done func() bool) {
	t.Helper()
	deadline := time.Now().Add(limit)
	for !done() {
		if time.Now().After(deadline) {
			t.Fatalf("pasaron %v sin %s", limit, what)
		}
		time.Sleep(replicaTick / 2)
	}
}

func errName(err error) string {
	var contractErr *model.Error
	if errors.As(err, &contractErr) {
		return contractErr.Name
	}
	return ""
}

func raftConfig(id string, peers []string, seed uint64, storage raft.Storage) raft.Config {
	return raft.Config{
		ID:             id,
		Peers:          peers,
		HeartbeatTicks: 2,
		ElectionTicks:  10,
		MaxEntries:     32,
		Rand:           rand.New(rand.NewPCG(seed, 0)),
		Storage:        storage,
	}
}

func runServer(t *testing.T, srv *Server) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run acabó con %v", err)
		}
	})
}

func startLoneReplica(t *testing.T) (*Server, string) {
	t.Helper()
	node, err := raft.NewNode(raftConfig("m1", nil, 1, &raft.MemoryStorage{}))
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	transport, err := raft.NewHTTPTransport(nil, time.Second)
	if err != nil {
		t.Fatalf("NewHTTPTransport: %v", err)
	}
	srv, err := NewReplicatedServer(Replication{Node: node, Transport: transport, Tick: time.Millisecond, Wait: 5 * time.Second})
	if err != nil {
		t.Fatalf("NewReplicatedServer: %v", err)
	}
	runServer(t, srv)
	httpServer := httptest.NewServer(srv.Handler())
	t.Cleanup(httpServer.Close)
	eventually(t, 5*time.Second, "que el nodo solo se eligiera", func() bool {
		return srv.runner.Status().Role == raft.Leader
	})
	return srv, httpServer.URL
}

type cuttable struct {
	inner raft.Transport
	cut   *atomic.Bool
}

func (c cuttable) Send(messages []raft.Message) {
	if !c.cut.Load() {
		c.inner.Send(messages)
	}
}

type replica struct {
	storage *raft.MemoryStorage
	cut     atomic.Bool
	mu      sync.Mutex
	handler http.Handler
	active  sync.WaitGroup
	srv     *Server
	stop    func()
}

func (r *replica) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	if r.cut.Load() && req.URL.Path == raft.MessagesPath {
		http.Error(w, "aislado", http.StatusServiceUnavailable)
		return
	}
	r.mu.Lock()
	h := r.handler
	if h != nil {
		r.active.Add(1)
	}
	r.mu.Unlock()
	if h == nil {
		http.Error(w, "parado", http.StatusServiceUnavailable)
		return
	}
	defer r.active.Done()
	h.ServeHTTP(w, req)
}

type replicaSet struct {
	t        *testing.T
	wait     time.Duration
	replicas map[string]*replica
	urls     map[string]string
	seed     uint64
}

func newReplicaSet(t *testing.T, wait time.Duration) *replicaSet {
	t.Helper()
	set := &replicaSet{t: t, wait: wait, replicas: make(map[string]*replica), urls: make(map[string]string)}
	for _, id := range replicaIDs {
		r := &replica{storage: &raft.MemoryStorage{}}
		httpServer := httptest.NewServer(r)
		t.Cleanup(httpServer.Close)
		set.replicas[id], set.urls[id] = r, httpServer.URL
	}
	t.Cleanup(func() {
		for _, id := range replicaIDs {
			if set.replicas[id].stop != nil {
				set.stop(id)
			}
		}
	})
	return set
}

func (set *replicaSet) start(id string) {
	set.t.Helper()
	r := set.replicas[id]
	peers := make(map[string]string)
	for _, other := range replicaIDs {
		if other != id {
			peers[other] = set.urls[other]
		}
	}
	set.seed++
	node, err := raft.NewNode(raftConfig(id, slices.DeleteFunc(slices.Clone(replicaIDs), func(p string) bool { return p == id }), set.seed, r.storage))
	if err != nil {
		set.t.Fatalf("NewNode(%s): %v", id, err)
	}
	transport, err := raft.NewHTTPTransport(peers, 100*time.Millisecond)
	if err != nil {
		set.t.Fatalf("NewHTTPTransport(%s): %v", id, err)
	}
	srv, err := NewReplicatedServer(Replication{
		Node:      node,
		Transport: cuttable{inner: transport, cut: &r.cut},
		Addresses: set.urls,
		Tick:      replicaTick,
		Wait:      set.wait,
	})
	if err != nil {
		set.t.Fatalf("NewReplicatedServer(%s): %v", id, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	var sending sync.WaitGroup
	sending.Go(func() { transport.Run(ctx) })
	done := make(chan error, 1)
	go func() { done <- srv.Run(ctx) }()

	r.mu.Lock()
	r.handler, r.srv = srv.Handler(), srv
	r.mu.Unlock()
	r.stop = func() {
		r.mu.Lock()
		r.handler = nil
		r.mu.Unlock()
		r.active.Wait()
		cancel()
		sending.Wait()
		if err := <-done; err != nil {
			set.t.Errorf("Run de %s acabó con %v", id, err)
		}
	}
}

func (set *replicaSet) startAll() {
	for _, id := range replicaIDs {
		set.start(id)
	}
}

func (set *replicaSet) stop(id string) {
	r := set.replicas[id]
	r.stop()
	r.stop = nil
}

func (set *replicaSet) serving(id string) bool {
	r := set.replicas[id]
	return r.stop != nil && !r.cut.Load()
}

func (set *replicaSet) leader() string {
	for _, id := range replicaIDs {
		if !set.serving(id) {
			continue
		}
		s := set.replicas[id].srv.runner.Status()
		if s.Role != raft.Leader {
			continue
		}
		agree := 0
		for _, other := range replicaIDs {
			if !set.serving(other) {
				continue
			}
			if o := set.replicas[other].srv.runner.Status(); o.Term == s.Term && o.Leader == id {
				agree++
			}
		}
		if agree >= len(replicaIDs)/2+1 {
			return id
		}
	}
	return ""
}

func (set *replicaSet) waitForLeader() string {
	set.t.Helper()
	var leader string
	eventually(set.t, 10*time.Second, "un líder", func() bool {
		leader = set.leader()
		return leader != ""
	})
	return leader
}

func (set *replicaSet) cutLeader() string {
	set.t.Helper()
	var leader string
	eventually(set.t, 10*time.Second, "aislar al líder", func() bool {
		leader = set.waitForLeader()
		r := set.replicas[leader]
		r.cut.Store(true)
		if r.srv.runner.Status().Role == raft.Leader {
			return true
		}
		r.cut.Store(false)
		return false
	})
	return leader
}

func (set *replicaSet) client(id string) *Client {
	return NewClient(set.urls[id])
}

func (set *replicaSet) retry(what string, call func(ctx context.Context, c *Client) error) error {
	set.t.Helper()
	var last error
	eventually(set.t, 10*time.Second, what, func() bool {
		last = call(context.Background(), set.client(set.waitForLeader()))
		name := errName(last)
		return name != api.NotLeader && name != api.ServiceUnavailable
	})
	return last
}

func (set *replicaSet) onLeader(what string, call func(ctx context.Context, c *Client) error) {
	set.t.Helper()
	if err := set.retry(what, call); err != nil {
		set.t.Fatalf("%s: %v", what, err)
	}
}

func (set *replicaSet) get(user, fileID string) (api.File, error) {
	set.t.Helper()
	var file api.File
	err := set.retry("leer "+fileID, func(ctx context.Context, c *Client) (err error) {
		file, err = c.Get(ctx, api.GetRequest{User: user, FileID: fileID})
		return err
	})
	return file, err
}

func (set *replicaSet) put(user, fileID string, tags ...string) {
	set.t.Helper()
	set.onLeader("subir "+fileID, func(ctx context.Context, c *Client) error {
		if err := c.Intent(ctx, api.IntentRequest{FileID: fileID, ContentHash: "h1"}); err != nil {
			return err
		}
		_, err := c.Create(ctx, createRequest(user, fileID, tags...))
		return err
	})
}

func (set *replicaSet) stateOf(id string) string {
	srv := set.replicas[id].srv
	srv.mu.Lock()
	defer srv.mu.Unlock()
	data, err := json.Marshal(srv.state)
	if err != nil {
		set.t.Fatalf("estado de %s: %v", id, err)
	}
	return string(data)
}

func (set *replicaSet) waitForSameState(want string, ids ...string) {
	set.t.Helper()
	for _, id := range ids {
		eventually(set.t, 10*time.Second, id+" con el mismo estado", func() bool {
			return set.stateOf(id) == want
		})
	}
}

func askOnce(ctx context.Context, url, path string, req any) (string, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return "", err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url+path, bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	r, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		return "", err
	}
	defer r.Body.Close()
	var resp api.ErrorResponse
	if err := json.NewDecoder(r.Body).Decode(&resp); err != nil {
		return "", err
	}
	return resp.Error, nil
}

func (set *replicaSet) askOnly(id, path string, req any) string {
	set.t.Helper()
	name, err := askOnce(context.Background(), set.urls[id], path, req)
	if err != nil {
		set.t.Fatalf("%s a %s: %v", path, id, err)
	}
	return name
}

func TestNewReplicatedServerChecksItsParts(t *testing.T) {
	node, err := raft.NewNode(raftConfig("m1", nil, 1, &raft.MemoryStorage{}))
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	transport, err := raft.NewHTTPTransport(nil, time.Second)
	if err != nil {
		t.Fatalf("NewHTTPTransport: %v", err)
	}
	for _, c := range []struct {
		name string
		r    Replication
		want string
	}{
		{"sin espera", Replication{Node: node, Transport: transport, Tick: time.Millisecond}, "espera"},
		{"sin nodo", Replication{Transport: transport, Tick: time.Millisecond, Wait: time.Second}, "nodo"},
		{"sin transporte", Replication{Node: node, Tick: time.Millisecond, Wait: time.Second}, "transporte"},
		{"sin tick", Replication{Node: node, Transport: transport, Wait: time.Second}, "tick"},
	} {
		srv, err := NewReplicatedServer(c.r)
		if err == nil || srv != nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: NewReplicatedServer dio %v y %v, se esperaba un error que dijera %q", c.name, srv, err, c.want)
		}
	}
}

func TestFiveReplicasApplyTheSameChangesInTheSameOrder(t *testing.T) {
	set := newReplicaSet(t, 3*time.Second)
	set.startAll()
	set.put("ana", "f1", "foto")
	set.put("ana", "f2", "foto", "mar")
	set.put("bea", "f3", "foto")
	set.onLeader("cambiar f1", func(ctx context.Context, c *Client) error {
		_, err := c.AddTags(ctx, api.TagsRequest{RequestID: "r1", User: "ana", FileID: "f1", Tags: []string{"playa"}})
		return err
	})
	set.onLeader("cambiar por consulta", func(ctx context.Context, c *Client) error {
		_, err := c.RemoveTagsByQuery(ctx, api.TagsByQueryRequest{RequestID: "r2", User: "ana", Query: "mar", Tags: []string{"foto"}})
		return err
	})

	set.waitForSameState(set.stateOf(set.waitForLeader()), replicaIDs...)
	var files []api.File
	err := set.retry("consultar", func(ctx context.Context, c *Client) (err error) {
		files, err = c.Query(ctx, api.QueryRequest{User: "ana", Query: "foto"})
		return err
	})
	if err != nil || len(files) != 1 || files[0].FileID != "f1" || !slices.Equal(files[0].Tags, []string{"foto", "playa"}) {
		t.Fatalf("query = %+v, %v; se esperaba solo f1 con foto y playa", files, err)
	}
}

func TestAFollowerAnswersNotLeaderWithTheAddressOfTheLeader(t *testing.T) {
	set := newReplicaSet(t, 3*time.Second)
	set.startAll()

	for _, c := range []struct{ path, body string }{
		{api.PathIntent, `{"file_id":"f1","content_hash":"h1"}`},
		{api.PathGet, `{"user":"ana","file_id":"f1"}`},
		{api.PathList, `{"user":"ana"}`},
		{api.PathContentInUse, `{}`},
	} {
		var status int
		var resp api.ErrorResponse
		var leader string
		eventually(t, 10*time.Second, c.path+" en un seguidor contestara NotLeader con el líder", func() bool {
			leader = set.waitForLeader()
			follower := replicaIDs[0]
			if follower == leader {
				follower = replicaIDs[1]
			}
			var answer string
			status, answer = postRaw(t, set.urls[follower], c.path, c.body)
			resp = api.ErrorResponse{}
			if err := json.Unmarshal([]byte(answer), &resp); err != nil {
				t.Fatalf("%s: la respuesta no es JSON: %s", c.path, answer)
			}
			return status == http.StatusServiceUnavailable && resp.Error == api.NotLeader && resp.Leader == set.urls[leader]
		})
	}
	set.onLeader("preguntar al líder", func(ctx context.Context, c *Client) error {
		_, err := c.ContentInUse(ctx)
		return err
	})
}

func TestAnIsolatedLeaderNeverAnswersWithOldData(t *testing.T) {
	set := newReplicaSet(t, 300*time.Millisecond)
	set.startAll()
	set.put("ana", "f1")
	old := set.cutLeader()
	set.onLeader("renombrar f1", func(ctx context.Context, c *Client) error {
		_, err := c.Rename(ctx, api.RenameRequest{RequestID: "r1", User: "ana", FileID: "f1", Name: "nuevo.jpg"})
		return err
	})

	if name := set.askOnly(old, api.PathGet, api.GetRequest{User: "ana", FileID: "f1"}); name != api.ServiceUnavailable {
		t.Fatalf("el líder aislado contestó %q a una lectura; se esperaba ServiceUnavailable", name)
	}
	if name := set.askOnly(old, api.PathIntent, api.IntentRequest{FileID: "f2", ContentHash: "h2"}); name != api.ServiceUnavailable {
		t.Fatalf("un cambio en el líder aislado dio %q, se esperaba ServiceUnavailable", name)
	}

	set.replicas[old].cut.Store(false)
	eventually(t, 5*time.Second, "que el viejo líder supiera que ya no manda", func() bool {
		return set.askOnly(old, api.PathGet, api.GetRequest{User: "ana", FileID: "f1"}) == api.NotLeader
	})
	file, err := set.get("ana", "f1")
	if err != nil || file.Name != "nuevo.jpg" {
		t.Fatalf("get = %+v, %v; se esperaba nuevo.jpg", file, err)
	}
}

func TestAnEntryLostWithItsLeaderIsAnsweredWithNotLeaderAndNeverApplied(t *testing.T) {
	set := newReplicaSet(t, 5*time.Second)
	set.startAll()
	set.put("ana", "f1")
	old := set.cutLeader()
	oldSrv := set.replicas[old].srv

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, err := askOnce(ctx, set.urls[old], api.PathIntent, api.IntentRequest{FileID: "corto", ContentHash: "h8"}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("una petición que se cansa de esperar dio %v", err)
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("la petición cancelada tardó %v en acabar", took)
	}
	eventually(t, 2*time.Second, "que el servidor dejara de esperar la petición cancelada", func() bool {
		oldSrv.mu.Lock()
		defer oldSrv.mu.Unlock()
		return len(oldSrv.waiting) == 0
	})

	lost := make(chan string, 1)
	go func() {
		name, err := askOnce(context.Background(), set.urls[old], api.PathIntent, api.IntentRequest{FileID: "perdido", ContentHash: "h9"})
		if err != nil {
			name = err.Error()
		}
		lost <- name
	}()
	eventually(t, 5*time.Second, "que el líder aislado propusiera la petición", func() bool {
		oldSrv.mu.Lock()
		defer oldSrv.mu.Unlock()
		return len(oldSrv.waiting) == 1
	})
	set.put("ana", "f2")
	set.replicas[old].cut.Store(false)

	select {
	case name := <-lost:
		if name != api.NotLeader {
			t.Fatalf("la petición perdida dio %q, se esperaba NotLeader", name)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("la petición perdida no contestó")
	}
	var hashes []string
	err := set.retry("preguntar el contenido en uso", func(ctx context.Context, c *Client) (err error) {
		hashes, err = c.ContentInUse(ctx)
		return err
	})
	if err != nil || slices.Contains(hashes, "h9") || slices.Contains(hashes, "h8") {
		t.Fatalf("content-in-use = %q, %v; no debía aparecer ni h8 ni h9", hashes, err)
	}
	set.waitForSameState(set.stateOf(set.waitForLeader()), replicaIDs...)
}

func TestWithTwoReplicasDownTheOtherThreeKeepServingAndTheTwoCatchUp(t *testing.T) {
	set := newReplicaSet(t, 3*time.Second)
	set.startAll()
	set.put("ana", "f1")
	leader := set.waitForLeader()
	other := replicaIDs[0]
	if other == leader {
		other = replicaIDs[1]
	}
	set.stop(leader)
	set.stop(other)

	set.put("ana", "f2")
	if _, err := set.get("ana", "f1"); err != nil {
		t.Fatalf("con dos caídos no se pudo leer f1: %v", err)
	}

	set.start(leader)
	set.start(other)
	set.waitForSameState(set.stateOf(set.waitForLeader()), replicaIDs...)
	if _, err := set.get("ana", "f2"); err != nil {
		t.Fatalf("después de volver no se pudo leer f2: %v", err)
	}
}

func TestAfterAFullRestartEveryReplicaRebuildsItsStateFromTheLog(t *testing.T) {
	set := newReplicaSet(t, 3*time.Second)
	set.startAll()
	set.put("ana", "f1", "foto")
	set.put("ana", "f2", "mar")
	set.onLeader("renombrar f1", func(ctx context.Context, c *Client) error {
		_, err := c.Rename(ctx, api.RenameRequest{RequestID: "r1", User: "ana", FileID: "f1", Name: "nuevo.jpg"})
		return err
	})
	set.onLeader("borrar f2", func(ctx context.Context, c *Client) error {
		_, err := c.Delete(ctx, api.DeleteRequest{RequestID: "r2", User: "ana", FileID: "f2"})
		return err
	})
	before := set.stateOf(set.waitForLeader())

	for _, id := range replicaIDs {
		set.stop(id)
	}
	set.startAll()
	set.waitForSameState(before, replicaIDs...)
	if file, err := set.get("ana", "f1"); err != nil || file.Name != "nuevo.jpg" {
		t.Fatalf("get f1 = %+v, %v; se esperaba nuevo.jpg", file, err)
	}
	if _, err := set.get("ana", "f2"); errName(err) != api.FileNotFound {
		t.Fatalf("get f2 dio %v, se esperaba FileNotFound", err)
	}
}

func received(t *testing.T, who string, done chan answer) answer {
	t.Helper()
	select {
	case a := <-done:
		return a
	case <-time.After(time.Second):
		t.Fatalf("%s no recibió respuesta", who)
		return answer{}
	}
}

func TestEachWaiterGetsTheAnswerOnlyIfTheEntryOfItsTermWasApplied(t *testing.T) {
	node, err := raft.NewNode(raftConfig("m1", nil, 1, &raft.MemoryStorage{}))
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	transport, err := raft.NewHTTPTransport(nil, time.Second)
	if err != nil {
		t.Fatalf("NewHTTPTransport: %v", err)
	}
	srv, err := NewReplicatedServer(Replication{Node: node, Transport: transport, Tick: time.Millisecond, Wait: time.Second})
	if err != nil {
		t.Fatalf("NewReplicatedServer: %v", err)
	}
	older := srv.await(raft.Entry{Index: 7, Term: 2})
	newer := srv.await(raft.Entry{Index: 7, Term: 3})
	other := srv.await(raft.Entry{Index: 8, Term: 3})

	command, err := json.Marshal(Command{Op: OpIntent, FileID: "f1", ContentHash: "h1", Time: t0})
	if err != nil {
		t.Fatal(err)
	}
	srv.applyEntry(raft.Entry{Index: 7, Term: 3, Command: command})

	if a := received(t, "el de su mandato", newer); a.err != nil {
		t.Errorf("el de su mandato recibió %v", a.err)
	}
	if a := received(t, "el de otro mandato", older); !errors.Is(a.err, errLost) {
		t.Errorf("el de otro mandato recibió %+v, se esperaba que se perdió", a)
	}
	select {
	case a := <-other:
		t.Errorf("el de la entrada 8 recibió %+v antes de tiempo", a)
	default:
	}
	if len(srv.waiting) != 1 || len(srv.waiting[8]) != 1 {
		t.Errorf("quedan esperando %v, se esperaba solo el de la entrada 8", srv.waiting)
	}
	if hashes := srv.state.ContentInUse(); !slices.Equal(hashes, []string{"h1"}) {
		t.Errorf("content-in-use = %q, se esperaba [h1]", hashes)
	}

	srv.applyEntry(raft.Entry{Index: 8, Term: 3})
	if a := received(t, "el del no-op", other); a.err != nil || !reflect.DeepEqual(a.result, Result{}) {
		t.Errorf("el no-op contestó %+v, se esperaba una respuesta vacía", a)
	}
}

type brokenStorage struct {
	raft.MemoryStorage
}

func (*brokenStorage) SaveState(raft.HardState) error { return errors.New("disco roto") }

func (*brokenStorage) SaveLog(uint64, []raft.Entry) error { return errors.New("disco roto") }

func TestAReplicaThatCannotSaveStopsAndAnswersServiceUnavailable(t *testing.T) {
	node, err := raft.NewNode(raftConfig("m1", nil, 1, &brokenStorage{}))
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	transport, err := raft.NewHTTPTransport(nil, time.Second)
	if err != nil {
		t.Fatalf("NewHTTPTransport: %v", err)
	}
	srv, err := NewReplicatedServer(Replication{Node: node, Transport: transport, Tick: time.Millisecond, Wait: time.Second})
	if err != nil {
		t.Fatalf("NewReplicatedServer: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- srv.Run(context.Background()) }()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "disco roto") {
			t.Fatalf("Run acabó con %v, se esperaba el error del disco", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("Run siguió aunque el nodo no podía guardar")
	}

	httpServer := httptest.NewServer(srv.Handler())
	t.Cleanup(httpServer.Close)
	wantHTTPError(t, httpServer.URL, api.PathIntent, api.IntentRequest{FileID: "f1", ContentHash: "h1"}, api.ServiceUnavailable)
	wantHTTPError(t, httpServer.URL, api.PathGet, api.GetRequest{User: "ana", FileID: "f1"}, api.ServiceUnavailable)
}
