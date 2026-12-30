package raft

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"
)

type Transport interface {
	Send(messages []Message)
}

type Runner struct {
	mu        sync.Mutex
	node      *Node
	transport Transport
	apply     func(Entry)
	tick      time.Duration
	pending   []Entry
	wake      chan struct{}
	failed    chan struct{}
	err       error
	leader    string
	term      uint64
}

func NewRunner(node *Node, transport Transport, apply func(Entry), tick time.Duration) (*Runner, error) {
	switch {
	case node == nil:
		return nil, errors.New("falta el nodo")
	case transport == nil:
		return nil, errors.New("falta el transporte")
	case apply == nil:
		return nil, errors.New("falta la función que aplica las entradas")
	case tick <= 0:
		return nil, errors.New("el tick tiene que durar más de 0")
	}
	return &Runner{
		node:      node,
		transport: transport,
		apply:     apply,
		tick:      tick,
		wake:      make(chan struct{}, 1),
		failed:    make(chan struct{}),
	}, nil
}

func (r *Runner) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	applying := make(chan struct{})
	go func() {
		defer close(applying)
		r.applyLoop(ctx)
	}()
	ticker := time.NewTicker(r.tick)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			<-applying
			return nil
		case <-r.failed:
			cancel()
			<-applying
			return r.Err()
		case <-ticker.C:
			r.mu.Lock()
			r.transport.Send(r.node.Tick())
			r.settle()
			r.mu.Unlock()
		}
	}
}

func (r *Runner) Propose(command []byte) (Entry, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, messages, err := r.node.Propose(command)
	if err == nil {
		r.transport.Send(messages)
	}
	r.settle()
	return e, err
}

func (r *Runner) Step(messages []Message) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, m := range messages {
		r.transport.Send(r.node.Step(m))
	}
	r.settle()
}

func (r *Runner) Status() Status {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.node.Status()
}

func (r *Runner) Err() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.err
}

func (r *Runner) Failed() <-chan struct{} {
	return r.failed
}

func (r *Runner) settle() {
	r.logLeader()
	if entries := r.node.Committed(); len(entries) > 0 {
		r.pending = append(r.pending, entries...)
		select {
		case r.wake <- struct{}{}:
		default:
		}
	}
	if err := r.node.Err(); err != nil && r.err == nil {
		r.err = err
		close(r.failed)
	}
}

func (r *Runner) logLeader() {
	s := r.node.Status()
	if s.Leader == r.leader && (s.Leader == "" || s.Term == r.term) {
		return
	}
	if s.Leader == "" {
		slog.Warn("raft: sin líder", "node", s.ID, "term", s.Term, "previous", r.leader)
	} else {
		slog.Info("raft: nuevo líder", "node", s.ID, "leader", s.Leader, "term", s.Term)
	}
	r.leader, r.term = s.Leader, s.Term
}

func (r *Runner) applyLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-r.wake:
		}
		r.mu.Lock()
		entries := r.pending
		r.pending = nil
		r.mu.Unlock()
		for _, e := range entries {
			if ctx.Err() != nil {
				return
			}
			r.apply(e)
		}
	}
}
