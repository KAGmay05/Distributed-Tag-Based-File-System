package cleanup

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

func TestLoopWaitsOneIntervalThenRunsUntilCancelled(t *testing.T) {
	c := newCluster(t)
	o := order("foto")
	c.place("foto", o[:4]...) // una copia de más
	c.meta.use("foto")
	var rounds atomic.Int32
	c.meta.onAsk = func() { rounds.Add(1) } // cada ronda pregunta al meta

	const every = 100 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		c.cleaner.Loop(ctx, every)
		close(done)
	}()

	time.Sleep(every / 2)
	if n := rounds.Load(); n != 0 {
		t.Fatalf("hubo %d rondas antes del primer intervalo; la primera debía esperar", n)
	}
	deadline := time.Now().Add(5 * time.Second)
	for rounds.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if rounds.Load() < 2 {
		t.Fatal("Loop no hizo rondas")
	}
	wantHolders(t, c, "foto", o[:3])

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Loop no se detuvo al cancelar")
	}
}
