package client

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"tagfs/internal/api"
	"tagfs/internal/auth"
	"tagfs/internal/httpjson"
	"tagfs/internal/model"
)

// startGateway levanta un gateway falso que solo tiene /auth/check, protegido
// con la misma autenticación que el gateway real. El usuario es ana / secreta.
func startGateway(t *testing.T) *httptest.Server {
	t.Helper()
	entry, err := auth.NewEntry("ana", "secreta")
	if err != nil {
		t.Fatal(err)
	}
	data, _ := json.Marshal([]auth.Entry{entry})
	path := filepath.Join(t.TempDir(), "users.json")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	users, err := auth.Load(path)
	if err != nil {
		t.Fatal(err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST "+api.PathAuthCheck, func(w http.ResponseWriter, r *http.Request) {
		httpjson.Write(w, http.StatusOK, api.AuthCheckResponse{User: auth.UserFrom(r.Context())})
	})
	server := httptest.NewServer(users.Require(mux))
	t.Cleanup(server.Close)
	return server
}

func newClient(t *testing.T, gateways []string, user, password string) *Client {
	t.Helper()
	c, err := New(gateways, user, password)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestCheckReturnsTheNameOfTheUser(t *testing.T) {
	gateway := startGateway(t)
	c := newClient(t, []string{gateway.URL}, "ana", "secreta")

	user, err := c.Check(context.Background())

	if err != nil || user != "ana" {
		t.Fatalf("Check = %q, %v; se esperaba \"ana\", nil", user, err)
	}
}

func TestCheckWithAWrongPasswordIsUnauthorized(t *testing.T) {
	gateway := startGateway(t)
	c := newClient(t, []string{gateway.URL}, "ana", "otra")

	_, err := c.Check(context.Background())

	if model.NameOf(err) != api.Unauthorized {
		t.Fatalf("error %v, se esperaba %s", err, api.Unauthorized)
	}
}

func TestCheckWithAnUnknownUserIsUnauthorized(t *testing.T) {
	gateway := startGateway(t)
	c := newClient(t, []string{gateway.URL}, "nadie", "secreta")

	_, err := c.Check(context.Background())

	if model.NameOf(err) != api.Unauthorized {
		t.Fatalf("error %v, se esperaba %s", err, api.Unauthorized)
	}
}

func TestCheckWhenTheGatewayDoesNotAnswerIsServiceUnavailable(t *testing.T) {
	gateway := startGateway(t)
	address := gateway.URL
	gateway.Close() // el gateway se cae antes de la petición

	c := newClient(t, []string{address}, "ana", "secreta")
	_, err := c.Check(context.Background())

	if model.NameOf(err) != api.ServiceUnavailable {
		t.Fatalf("error %v, se esperaba %s", err, api.ServiceUnavailable)
	}
}

func TestNewNeedsAtLeastOneGateway(t *testing.T) {
	for _, gateways := range [][]string{nil, {}, {"", "  "}} {
		if _, err := New(gateways, "ana", "secreta"); model.NameOf(err) != api.InvalidRequest {
			t.Errorf("New(%q) = %v, se esperaba %s", gateways, err, api.InvalidRequest)
		}
	}
}

func TestNewAcceptsNamesWithoutHTTP(t *testing.T) {
	c := newClient(t, []string{"node1:8080", " http://node2:8080/ "}, "ana", "secreta")

	want := []string{"http://node1:8080", "http://node2:8080"}
	if strings.Join(c.gateways, ",") != strings.Join(want, ",") {
		t.Fatalf("gateways = %q, se esperaba %q", c.gateways, want)
	}
}

func TestTheAuthenticationDoesNotChangeTheOriginalRequest(t *testing.T) {
	var sent *http.Request
	transport := basicAuth{user: "ana", password: "secreta", next: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		sent = r
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
	})}
	original, _ := http.NewRequest(http.MethodPost, "http://node1:8080/auth/check", nil)

	if _, err := transport.RoundTrip(original); err != nil {
		t.Fatal(err)
	}

	if user, password, ok := sent.BasicAuth(); !ok || user != "ana" || password != "secreta" {
		t.Errorf("la petición enviada lleva %q/%q (ok=%v)", user, password, ok)
	}
	if _, _, ok := original.BasicAuth(); ok {
		t.Error("la petición original no debía cambiar")
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
