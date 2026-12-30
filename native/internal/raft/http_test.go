package raft

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

const httpTimeout = 100 * time.Millisecond

type switchboard struct {
	mu      sync.Mutex
	handler http.Handler
	active  sync.WaitGroup
}

func (s *switchboard) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	h := s.handler
	if h != nil {
		s.active.Add(1)
	}
	s.mu.Unlock()
	if h == nil {
		http.Error(w, "caído", http.StatusServiceUnavailable)
		return
	}
	defer s.active.Done()
	h.ServeHTTP(w, r)
}

func (s *switchboard) plug(h http.Handler) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.handler = h
}

func (s *switchboard) unplug() {
	s.mu.Lock()
	s.handler = nil
	s.mu.Unlock()
	s.active.Wait()
}

type httpNetwork struct {
	t      *testing.T
	urls   map[string]string
	boards map[string]*switchboard
}

func newHTTPNetwork(t *testing.T) wiring {
	n := &httpNetwork{t: t, urls: make(map[string]string), boards: make(map[string]*switchboard)}
	for _, id := range ids {
		board := &switchboard{}
		srv := httptest.NewServer(board)
		t.Cleanup(srv.Close)
		n.boards[id], n.urls[id] = board, srv.URL
	}
	return n
}

func (n *httpNetwork) transportFor(id string) Transport {
	peers := make(map[string]string)
	for _, p := range peersOf(id) {
		peers[p] = n.urls[p]
	}
	transport, err := NewHTTPTransport(peers, httpTimeout)
	if err != nil {
		n.t.Fatalf("NewHTTPTransport(%s): %v", id, err)
	}
	return transport
}

func (n *httpNetwork) attach(id string, r *Runner, t Transport) func() {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		t.(*HTTPTransport).Run(ctx)
	}()
	n.boards[id].plug(Handler(r.Step))
	return func() {
		n.boards[id].unplug()
		cancel()
		<-done
	}
}

type inbox struct {
	mu       sync.Mutex
	messages []Message
	posts    int
}

func (b *inbox) step(messages []Message) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.messages = append(b.messages, messages...)
	b.posts++
}

func (b *inbox) received() []Message {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.messages)
}

func serveInbox(t *testing.T) (*inbox, string) {
	t.Helper()
	b := &inbox{}
	srv := httptest.NewServer(Handler(b.step))
	t.Cleanup(srv.Close)
	return b, srv.URL
}

func runTransport(t *testing.T, peers map[string]string, timeout time.Duration) *HTTPTransport {
	t.Helper()
	transport, err := NewHTTPTransport(peers, timeout)
	if err != nil {
		t.Fatalf("NewHTTPTransport: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		transport.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return transport
}

func numbered(to string, from, count int) []Message {
	messages := make([]Message, count)
	for i := range messages {
		messages[i] = Message{Type: AppendRequest, From: "n1", To: to, Term: 1, Index: uint64(from + i)}
	}
	return messages
}

func checkArrived(t *testing.T, got, want []Message) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("llegaron %d mensajes, quería %d", len(got), len(want))
	}
	for i := range want {
		if !sameMessage(got[i], want[i]) {
			t.Fatalf("el mensaje %d es %+v, quería %+v", i, got[i], want[i])
		}
	}
}

func closedAddress(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	addr := l.Addr().String()
	l.Close()
	return "http://" + addr
}

func hangUntilTheClientLeaves(r *http.Request, ended <-chan struct{}) {
	io.Copy(io.Discard, r.Body)
	select {
	case <-r.Context().Done():
	case <-ended:
	}
}

type heldServer struct {
	url     string
	first   chan struct{}
	release chan struct{}
	once    sync.Once
}

func serveHeld(t *testing.T, held, rest http.Handler) *heldServer {
	t.Helper()
	s := &heldServer{first: make(chan struct{}), release: make(chan struct{})}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case s.first <- struct{}{}:
			<-s.release
			held.ServeHTTP(w, r)
		default:
			rest.ServeHTTP(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(s.free)
	s.url = srv.URL
	return s
}

func (s *heldServer) waitHeld(t *testing.T) {
	t.Helper()
	select {
	case <-s.first:
	case <-time.After(5 * time.Second):
		t.Fatalf("el primer envío no llegó")
	}
}

func (s *heldServer) free() {
	s.once.Do(func() { close(s.release) })
}

func post(t *testing.T, h http.Handler, method string, body io.Reader) *httptest.ResponseRecorder {
	t.Helper()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(method, MessagesPath, body))
	return w
}

type endless byte

func (b endless) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = byte(b)
	}
	return len(p), nil
}

func TestNewHTTPTransportChecksItsPeers(t *testing.T) {
	cases := []struct {
		name    string
		peers   map[string]string
		timeout time.Duration
		want    string
	}{
		{"plazo 0", map[string]string{"n2": "http://n2:8102"}, 0, "plazo"},
		{"sin nombre", map[string]string{"": "http://n2:8102"}, time.Second, "sin nombre"},
		{"sin esquema", map[string]string{"n2": "n2:8102"}, time.Second, "n2"},
		{"otro esquema", map[string]string{"n2": "ftp://n2:8102"}, time.Second, "n2"},
		{"sin máquina", map[string]string{"n2": "http://"}, time.Second, "n2"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			transport, err := NewHTTPTransport(tc.peers, tc.timeout)
			if err == nil || transport != nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("NewHTTPTransport dio %v y %v, quería un error que dijera %q", transport, err, tc.want)
			}
		})
	}
}

func TestTheHandlerPassesTheMessagesOnAndAnswersNoContent(t *testing.T) {
	want := []Message{
		{Type: AppendRequest, From: "n1", To: "n2", Term: 3, Index: 4, LogTerm: 2, Commit: 4, Entries: []Entry{
			{Index: 5, Term: 3, Command: []byte{0, 1, 2, 255}},
			noop(6, 3),
		}},
		{Type: VoteResponse, From: "n1", To: "n2", Term: 3, Granted: true},
	}
	body, err := json.Marshal(messageBatch{Messages: want})
	if err != nil {
		t.Fatal(err)
	}
	b := &inbox{}
	w := post(t, Handler(b.step), http.MethodPost, strings.NewReader(string(body)))
	if w.Code != http.StatusNoContent || w.Body.Len() != 0 {
		t.Fatalf("contestó %d %q, quería 204 sin cuerpo", w.Code, w.Body)
	}
	checkArrived(t, b.received(), want)
}

func TestTheHandlerRefusesWhatIsNotAPostOfMessages(t *testing.T) {
	cases := []struct {
		name   string
		method string
		body   io.Reader
		code   int
	}{
		{"GET", http.MethodGet, nil, http.StatusMethodNotAllowed},
		{"vacío", http.MethodPost, strings.NewReader(""), http.StatusBadRequest},
		{"JSON roto", http.MethodPost, strings.NewReader(`{"messages":[`), http.StatusBadRequest},
		{"mensajes de otro tipo", http.MethodPost, strings.NewReader(`{"messages":"hola"}`), http.StatusBadRequest},
		{"demasiado grande", http.MethodPost, io.MultiReader(strings.NewReader(`{"messages":[{"type":"`), endless('a')), http.StatusRequestEntityTooLarge},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := &inbox{}
			w := post(t, Handler(b.step), tc.method, tc.body)
			if w.Code != tc.code {
				t.Fatalf("contestó %d %q, quería %d", w.Code, w.Body, tc.code)
			}
			if b.posts != 0 {
				t.Fatalf("pasó %d mensajes al nodo", len(b.messages))
			}
		})
	}
}

func TestBigBatchesAreSplitAndAMessageTooBigForOneGoesAlone(t *testing.T) {
	big := strings.Repeat("x", batchBytes/3)
	var messages []Message
	for i := range 10 {
		m := Message{Type: AppendRequest, From: "n1", To: "n2", Term: 1, Index: uint64(i)}
		if i%4 == 0 {
			m.Entries = []Entry{entry(uint64(i)+1, 1, big)}
		}
		if i == 5 {
			m.Entries = []Entry{entry(6, 1, big+big+big+big)}
		}
		messages = append(messages, m)
	}

	var got []Message
	bodies := encodeBatches(messages)
	for i, body := range bodies {
		var batch messageBatch
		if err := json.Unmarshal(body, &batch); err != nil {
			t.Fatalf("el cuerpo %d no es JSON: %v", i, err)
		}
		if len(body) > batchBytes && len(batch.Messages) != 1 {
			t.Fatalf("el cuerpo %d ocupa %d bytes con %d mensajes", i, len(body), len(batch.Messages))
		}
		got = append(got, batch.Messages...)
	}
	if len(bodies) < 3 {
		t.Fatalf("salieron %d cuerpos, quería que se partieran", len(bodies))
	}
	checkArrived(t, got, messages)
	if bodies := encodeBatches(nil); len(bodies) != 0 {
		t.Fatalf("sin mensajes salieron %d cuerpos", len(bodies))
	}
	if bodies := encodeBatches(numbered("n2", 0, 100)); len(bodies) != 1 {
		t.Fatalf("100 mensajes pequeños salieron en %d cuerpos, quería uno", len(bodies))
	}
}

func TestEachPeerGetsItsOwnMessagesInOrder(t *testing.T) {
	n2, url2 := serveInbox(t)
	n3, url3 := serveInbox(t)
	transport := runTransport(t, map[string]string{"n2": url2, "n3": url3}, time.Second)

	to2, to3 := numbered("n2", 0, 200), numbered("n3", 1000, 200)
	for i := range 200 {
		transport.Send([]Message{to2[i], to3[i], {Type: AppendRequest, From: "n1", To: "n9", Term: 1}})
	}
	waitFor(t, 5*time.Second, "que llegara todo", func() bool {
		return len(n2.received()) == 200 && len(n3.received()) == 200
	})
	checkArrived(t, n2.received(), to2)
	checkArrived(t, n3.received(), to3)
}

func TestWhatQueuesUpDuringASendGoesOutTogetherInTheNextOne(t *testing.T) {
	b := &inbox{}
	srv := serveHeld(t, Handler(b.step), Handler(b.step))
	transport := runTransport(t, map[string]string{"n2": srv.url}, 5*time.Second)

	want := numbered("n2", 0, 200)
	transport.Send(want[:1])
	srv.waitHeld(t)
	for i := 1; i < len(want); i++ {
		transport.Send(want[i : i+1])
	}
	srv.free()
	waitFor(t, 5*time.Second, "que llegara todo", func() bool {
		return len(b.received()) == len(want)
	})
	checkArrived(t, b.received(), want)
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.posts != 2 {
		t.Fatalf("hicieron falta %d envíos, quería 2: el retenido y otro con todo lo que esperaba", b.posts)
	}
}

func TestAPeerThatAnswersAnErrorCountsAsAFailedSend(t *testing.T) {
	b := &inbox{}
	refuse := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		http.Error(w, "no", http.StatusServiceUnavailable)
	})
	srv := serveHeld(t, refuse, Handler(b.step))
	transport := runTransport(t, map[string]string{"n2": srv.url}, 5*time.Second)

	transport.Send(numbered("n2", 0, 1))
	srv.waitHeld(t)
	transport.Send(numbered("n2", 1, 50))
	srv.free()
	after := Message{Type: AppendRequest, From: "n1", To: "n2", Term: 2}
	waitFor(t, 5*time.Second, "que n2 recibiera algo después del error", func() bool {
		transport.Send([]Message{after})
		time.Sleep(10 * time.Millisecond)
		return len(b.received()) > 0
	})
	for _, m := range b.received() {
		if m.Term != 2 {
			t.Fatalf("a n2 le llegó %+v, que estaba en cola cuando contestó con un error", m)
		}
	}
}

func TestAHungOrMissingPeerDoesNotHoldUpTheOthers(t *testing.T) {
	hung, gaveUp, ended := make(chan struct{}), make(chan struct{}), make(chan struct{})
	slow := &inbox{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case hung <- struct{}{}:
			hangUntilTheClientLeaves(r, ended)
			close(gaveUp)
			return
		default:
		}
		Handler(slow.step).ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(ended) })
	fast, fastURL := serveInbox(t)
	timeout := 500 * time.Millisecond
	transport := runTransport(t, map[string]string{"n2": srv.URL, "n3": fastURL, "n4": closedAddress(t)}, timeout)

	transport.Send(numbered("n2", 0, 1))
	select {
	case <-hung:
	case <-time.After(5 * time.Second):
		t.Fatalf("el primer envío a n2 no llegó")
	}
	toFast := numbered("n3", 0, 200)
	start := time.Now()
	for i := range 1000 {
		transport.Send(numbered("n2", i+1, 1))
		transport.Send(numbered("n4", i, 1))
		if i < len(toFast) {
			transport.Send(toFast[i : i+1])
		}
	}
	if took := time.Since(start); took > timeout/5 {
		t.Fatalf("enviar con n2 colgado y n4 sin servidor tardó %v", took)
	}
	waitFor(t, timeout/2, "que n3 recibiera todo mientras n2 está colgado", func() bool {
		return len(fast.received()) == len(toFast)
	})
	checkArrived(t, fast.received(), toFast)

	select {
	case <-gaveUp:
	case <-time.After(5 * time.Second):
		t.Fatalf("el transporte no abandonó el envío colgado")
	}
	after := Message{Type: AppendRequest, From: "n1", To: "n2", Term: 2}
	waitFor(t, 5*time.Second, "que n2 recibiera algo al soltarse", func() bool {
		transport.Send([]Message{after})
		time.Sleep(10 * time.Millisecond)
		return len(slow.received()) > 0
	})
	for _, m := range slow.received() {
		if m.Term != 2 {
			t.Fatalf("a n2 le llegó %+v, que estaba en cola cuando falló el envío", m)
		}
	}
}

func TestTheTransportStopsWhenItsContextEndsEvenInTheMiddleOfASend(t *testing.T) {
	hung, ended := make(chan struct{}, 1), make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hung <- struct{}{}
		hangUntilTheClientLeaves(r, ended)
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(ended) })
	transport, err := NewHTTPTransport(map[string]string{"n2": srv.URL}, time.Hour)
	if err != nil {
		t.Fatalf("NewHTTPTransport: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		transport.Run(ctx)
	}()
	transport.Send(numbered("n2", 0, 1))
	select {
	case <-hung:
	case <-time.After(5 * time.Second):
		t.Fatalf("el envío no llegó")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("Run no acabó al cancelar su contexto")
	}
	transport.Send(numbered("n2", 1, queueSize+10))
	time.Sleep(50 * time.Millisecond)
	select {
	case <-hung:
		t.Fatalf("después de acabar Run se envió algo")
	default:
	}
}
