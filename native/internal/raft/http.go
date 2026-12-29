package raft

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"sync"
	"time"
)

const (
	MessagesPath = "/raft/messages"
	queueSize    = 256
	batchBytes   = 1 << 20
	maxBodyBytes = 64 << 20
)

type HTTPTransport struct {
	peers   map[string]*peer
	client  *http.Client
	timeout time.Duration
}

type peer struct {
	id     string
	target string
	queue  chan Message
	down   bool
}

type messageBatch struct {
	Messages []Message `json:"messages"`
}

func NewHTTPTransport(peers map[string]string, timeout time.Duration) (*HTTPTransport, error) {
	if timeout <= 0 {
		return nil, errors.New("el plazo de cada envío tiene que durar más de 0")
	}
	t := &HTTPTransport{
		peers:   make(map[string]*peer, len(peers)),
		client:  &http.Client{Transport: http.DefaultTransport.(*http.Transport).Clone()},
		timeout: timeout,
	}
	for id, base := range peers {
		if id == "" {
			return nil, errors.New("hay un compañero sin nombre")
		}
		u, err := url.Parse(base)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return nil, fmt.Errorf("la dirección de %s no es una URL http: %q", id, base)
		}
		t.peers[id] = &peer{id: id, target: u.JoinPath(MessagesPath).String(), queue: make(chan Message, queueSize)}
	}
	return t, nil
}

func (t *HTTPTransport) Send(messages []Message) {
	for _, m := range messages {
		p := t.peers[m.To]
		if p == nil {
			continue
		}
		select {
		case p.queue <- m:
		default:
		}
	}
}

func (t *HTTPTransport) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for _, p := range t.peers {
		wg.Go(func() { t.deliver(ctx, p) })
	}
	wg.Wait()
	t.client.CloseIdleConnections()
}

func (t *HTTPTransport) deliver(ctx context.Context, p *peer) {
	for {
		var batch []Message
		select {
		case <-ctx.Done():
			return
		case m := <-p.queue:
			batch = takeQueued(p.queue, append(batch, m))
		}
		t.flush(ctx, p, batch)
	}
}

func (t *HTTPTransport) flush(ctx context.Context, p *peer, batch []Message) {
	for _, body := range encodeBatches(batch) {
		if err := t.post(ctx, p.target, body); err != nil {
			if ctx.Err() != nil {
				return
			}
			if !p.down {
				slog.Warn("raft: los mensajes no llegan a un compañero", "peer", p.id, "error", err)
				p.down = true
			}
			takeQueued(p.queue, nil)
			return
		}
	}
	if p.down {
		slog.Info("raft: los mensajes vuelven a llegar a un compañero", "peer", p.id)
		p.down = false
	}
}

func takeQueued(queue chan Message, batch []Message) []Message {
	for {
		select {
		case m := <-queue:
			batch = append(batch, m)
		default:
			return batch
		}
	}
}

func encodeBatches(messages []Message) [][]byte {
	var bodies [][]byte
	var body []byte
	for _, m := range messages {
		data, err := json.Marshal(m)
		if err != nil {
			continue
		}
		if len(body) > 0 && len(body)+len(data)+2 > batchBytes {
			bodies = append(bodies, append(body, "]}"...))
			body = nil
		}
		if len(body) == 0 {
			body = append(body, `{"messages":[`...)
		} else {
			body = append(body, ',')
		}
		body = append(body, data...)
	}
	if len(body) > 0 {
		bodies = append(bodies, append(body, "]}"...))
	}
	return bodies
}

func (t *HTTPTransport) post(ctx context.Context, target string, body []byte) error {
	ctx, cancel := context.WithTimeout(ctx, t.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := t.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<10))
	if resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("contestó %s", resp.Status)
	}
	return nil
}

func Handler(step func([]Message)) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+MessagesPath, func(w http.ResponseWriter, r *http.Request) {
		var batch messageBatch
		err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes)).Decode(&batch)
		var tooBig *http.MaxBytesError
		switch {
		case errors.As(err, &tooBig):
			http.Error(w, "los mensajes ocupan demasiado", http.StatusRequestEntityTooLarge)
			return
		case err != nil:
			http.Error(w, "no se entienden los mensajes: "+err.Error(), http.StatusBadRequest)
			return
		}
		step(batch.Messages)
		w.WriteHeader(http.StatusNoContent)
	})
	return mux
}
