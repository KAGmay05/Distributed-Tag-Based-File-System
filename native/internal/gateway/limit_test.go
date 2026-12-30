package gateway

import (
	"fmt"
	"net/http"
	"slices"
	"testing"
	"time"

	"tagfs/internal/api"
)

// freeze deja congeladas las llamadas a path hasta que termina la prueba o se
// llama a la función que devuelve. Por frozen avisa de cada una que llega.
func freeze(t *testing.T, s *system, path string) (frozen chan struct{}, release func()) {
	t.Helper()
	frozen = make(chan struct{}, 100)
	gate := make(chan struct{})
	released := false
	release = func() {
		if !released {
			released = true
			close(gate)
		}
	}
	t.Cleanup(release)
	s.intercept = func(next http.Handler, w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == path {
			frozen <- struct{}{}
			<-gate
		}
		next.ServeHTTP(w, r)
	}
	return frozen, release
}

func withTimeout(d time.Duration) func(*Gateway) {
	return func(g *Gateway) { g.timeout = d }
}

func TestAFullGatewayRejectsAtOnceAndThenRecovers(t *testing.T) {
	const max = 2
	s := start(t, func(g *Gateway) { g.maxRequests = max })
	frozen, release := freeze(t, s, api.PathStorePut)

	results := make(chan error, max)
	for i := range max {
		go func() {
			_, err := s.put(photo(fmt.Sprint("r", i)))
			results <- err
		}()
	}
	for range max {
		<-frozen
	}

	_, err := s.put(photo("sobra"))
	wantName(t, err, api.ServiceUnavailable)

	release()
	for range max {
		if err := <-results; err != nil {
			t.Fatalf("una petición que sí cabía falló: %v", err)
		}
	}
	s.mustPut(t, photo("sobra"))
}

func TestPutGivesUpWhenTheStoreIsFrozen(t *testing.T) {
	s := start(t, withTimeout(100*time.Millisecond))
	freeze(t, s, api.PathStorePut)

	_, err := s.put(photo("r1"))
	wantName(t, err, api.StorageUnavailable)
	s.wantCalls(t, api.PathIntent, api.PathStorePut)
}

func TestGetGivesUpWhenMetaIsFrozen(t *testing.T) {
	s := start(t, withTimeout(100*time.Millisecond))
	freeze(t, s, api.PathGet)

	_, err := s.get(api.GetRequest{FileID: "f1"})
	wantName(t, err, api.ServiceUnavailable)
}

// Meta crea la ficha, pero su respuesta no llega a tiempo.
func TestRetryingAPutThatMayBeDoneDoesNotCreateAnotherFile(t *testing.T) {
	s := start(t, withTimeout(300*time.Millisecond))
	gate, created := make(chan struct{}), make(chan struct{}, 1)
	t.Cleanup(func() { close(gate) })
	s.intercept = func(next http.Handler, w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(w, r)
		if r.URL.Path == api.PathCreate {
			select {
			case created <- struct{}{}:
				<-gate // solo se pierde la primera respuesta
			default:
			}
		}
	}

	_, err := s.put(photo("r1"))
	wantName(t, err, api.ServiceUnavailable)

	again := s.mustPut(t, photo("r1"))
	if third := s.mustPut(t, photo("r1")); third != again {
		t.Fatalf("IDs distintos para la misma petición: %s y %s", again, third)
	}
	// El ID es el del primer intento, no el que se inventó al repetir.
	got, err := s.get(api.GetRequest{FileID: again})
	if err != nil || string(got.Content) != "hola" || !slices.Equal(got.Tags, []string{"playa"}) {
		t.Fatalf("get = %+v, %v", got, err)
	}
}
