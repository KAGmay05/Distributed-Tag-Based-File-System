package client

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"tagfs/internal/api"
	"tagfs/internal/httpjson"
	"tagfs/internal/model"
)

// fakeGateway contesta siempre lo mismo y apunta qué le llegó.
// No comprueba la contraseña: aquí se prueba a quién se envía, no el login.
type fakeGateway struct {
	server *httptest.Server

	mu     sync.Mutex
	bodies []string
}

// startFake levanta un gateway falso. Si errorName está vacío contesta bien
// a /auth/check con el usuario "ana"; si no, contesta ese error.
func startFake(t *testing.T, errorName string) *fakeGateway {
	t.Helper()
	fake := &fakeGateway{}
	fake.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		fake.mu.Lock()
		fake.bodies = append(fake.bodies, string(body))
		fake.mu.Unlock()
		if errorName != "" {
			httpjson.WriteError(w, errorName, "respuesta del gateway falso")
			return
		}
		httpjson.Write(w, http.StatusOK, api.AuthCheckResponse{User: "ana"})
	}))
	t.Cleanup(fake.server.Close)
	return fake
}

// startDown devuelve la dirección de un gateway que ya está apagado.
func startDown(t *testing.T) string {
	t.Helper()
	server := httptest.NewServer(http.NotFoundHandler())
	address := server.URL
	server.Close()
	return address
}

func (f *fakeGateway) calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.bodies)
}

func checkAs(t *testing.T, c *Client) (string, error) {
	t.Helper()
	return c.Check(context.Background())
}

func TestCheckTriesTheNextGatewayWhenOneIsDown(t *testing.T) {
	up := startFake(t, "")
	c := newClient(t, []string{startDown(t), up.server.URL}, "ana", "secreta")

	user, err := checkAs(t, c)

	if err != nil || user != "ana" {
		t.Fatalf("Check = %q, %v; se esperaba \"ana\", nil", user, err)
	}
}

func TestTheErrorsThatAnotherGatewayCanFixAreRetried(t *testing.T) {
	for _, name := range []string{api.ServiceUnavailable, api.StorageUnavailable} {
		t.Run(name, func(t *testing.T) {
			failing, up := startFake(t, name), startFake(t, "")
			c := newClient(t, []string{failing.server.URL, up.server.URL}, "ana", "secreta")

			user, err := checkAs(t, c)

			if err != nil || user != "ana" {
				t.Fatalf("Check = %q, %v; se esperaba \"ana\", nil", user, err)
			}
			if failing.calls() != 1 || up.calls() != 1 {
				t.Errorf("llamadas: %d al que falla y %d al bueno; se esperaba 1 y 1", failing.calls(), up.calls())
			}
		})
	}
}

func TestADefinitiveAnswerIsNotRetried(t *testing.T) {
	for _, name := range []string{api.Unauthorized, api.FileNotFound, api.InvalidRequest, api.IntentExpired} {
		t.Run(name, func(t *testing.T) {
			first, second := startFake(t, name), startFake(t, "")
			c := newClient(t, []string{first.server.URL, second.server.URL}, "ana", "secreta")

			_, err := checkAs(t, c)

			if model.NameOf(err) != name {
				t.Fatalf("error %v, se esperaba %s", err, name)
			}
			if second.calls() != 0 {
				t.Errorf("el segundo gateway recibió %d llamadas; no debía recibir ninguna", second.calls())
			}
		})
	}
}

func TestWhenNoGatewayAnswersEachIsTriedOnce(t *testing.T) {
	a, b, c := startFake(t, api.ServiceUnavailable), startFake(t, api.ServiceUnavailable), startFake(t, api.ServiceUnavailable)
	client := newClient(t, []string{a.server.URL, startDown(t), b.server.URL, c.server.URL}, "ana", "secreta")

	_, err := checkAs(t, client)

	if model.NameOf(err) != api.ServiceUnavailable {
		t.Fatalf("error %v, se esperaba %s", err, api.ServiceUnavailable)
	}
	for i, fake := range []*fakeGateway{a, b, c} {
		if fake.calls() != 1 {
			t.Errorf("el gateway %d recibió %d llamadas; se esperaba 1", i, fake.calls())
		}
	}
}

func TestTheNextRequestStartsWithTheGatewayThatAnswered(t *testing.T) {
	failing, up := startFake(t, api.ServiceUnavailable), startFake(t, "")
	c := newClient(t, []string{failing.server.URL, up.server.URL}, "ana", "secreta")

	for range 3 {
		if _, err := checkAs(t, c); err != nil {
			t.Fatal(err)
		}
	}

	if failing.calls() != 1 || up.calls() != 3 {
		t.Errorf("llamadas: %d al que falla y %d al bueno; se esperaba 1 y 3", failing.calls(), up.calls())
	}
}

func TestEveryGatewayGetsExactlyTheSameRequest(t *testing.T) {
	a, b, up := startFake(t, api.ServiceUnavailable), startFake(t, api.StorageUnavailable), startFake(t, "")
	c := newClient(t, []string{a.server.URL, b.server.URL, up.server.URL}, "ana", "secreta")
	req := api.PutRequest{RequestID: "r-123", Name: "foto.jpg", Tags: []string{"playa"}, Content: []byte("hola")}

	var resp api.AuthCheckResponse // el falso contesta esto; aquí solo importa lo enviado
	if err := c.call(context.Background(), api.PathFilePut, req, &resp); err != nil {
		t.Fatal(err)
	}

	sent := []string{a.bodies[0], b.bodies[0], up.bodies[0]}
	for i, body := range sent[1:] {
		if body != sent[0] {
			t.Errorf("el intento %d envió %s; el primero envió %s", i+2, body, sent[0])
		}
	}
}

func TestACanceledOperationDoesNotTryAnyGateway(t *testing.T) {
	up := startFake(t, "")
	c := newClient(t, []string{up.server.URL}, "ana", "secreta")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := c.Check(ctx)

	if model.NameOf(err) != api.ServiceUnavailable {
		t.Fatalf("error %v, se esperaba %s", err, api.ServiceUnavailable)
	}
	if up.calls() != 0 {
		t.Errorf("el gateway recibió %d llamadas; no debía recibir ninguna", up.calls())
	}
}
