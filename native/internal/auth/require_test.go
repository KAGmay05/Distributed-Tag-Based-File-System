package auth

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"tagfs/internal/api"
)

// startProtected contesta el usuario que ve el handler y cuenta cuántas veces se le llamó.
func startProtected(t *testing.T) (url string, calls *int) {
	t.Helper()
	calls = new(int)
	users := loadEntries(t, newEntry(t, "ana", "una"), newEntry(t, "bea", "otra"))
	server := httptest.NewServer(users.Require(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		*calls++
		io.WriteString(w, UserFrom(r.Context()))
	})))
	t.Cleanup(server.Close)
	return server.URL, calls
}

func send(t *testing.T, url string, body []byte, prepare func(r *http.Request)) (*http.Response, string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	prepare(req)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	answer, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp, string(answer)
}

func TestRequireGivesTheHandlerTheNameOfTheUser(t *testing.T) {
	url, _ := startProtected(t)
	for name, password := range map[string]string{"ana": "una", "bea": "otra"} {
		resp, answer := send(t, url, nil, func(r *http.Request) { r.SetBasicAuth(name, password) })
		if resp.StatusCode != http.StatusOK || answer != name {
			t.Errorf("%s: %d %q, se esperaba 200 y su nombre", name, resp.StatusCode, answer)
		}
	}
}

func TestRequireGivesTheSameAnswerToEveryFailedLogin(t *testing.T) {
	url, calls := startProtected(t)

	var first string
	for _, c := range []struct {
		name    string
		prepare func(r *http.Request)
	}{
		{"contraseña mala", func(r *http.Request) { r.SetBasicAuth("ana", "mala") }},
		{"usuario que no existe", func(r *http.Request) { r.SetBasicAuth("eva", "una") }},
		{"sin cabecera", func(r *http.Request) {}},
		{"otro tipo de cabecera", func(r *http.Request) { r.Header.Set("Authorization", "Bearer ana") }},
		{"cabecera mal escrita", func(r *http.Request) { r.Header.Set("Authorization", "Basic ana:una") }},
	} {
		resp, answer := send(t, url, nil, c.prepare)
		var failure api.ErrorResponse
		if err := json.Unmarshal([]byte(answer), &failure); err != nil {
			t.Fatalf("%s: la respuesta no es JSON: %q", c.name, answer)
		}
		if resp.StatusCode != http.StatusUnauthorized || failure.Error != api.Unauthorized {
			t.Errorf("%s: %d %s, se esperaba 401 Unauthorized", c.name, resp.StatusCode, answer)
		}
		if got := resp.Header.Get("WWW-Authenticate"); got != `Basic realm="tagfs"` {
			t.Errorf("%s: WWW-Authenticate = %q", c.name, got)
		}
		if first == "" {
			first = answer
		}
		if answer != first {
			t.Errorf("%s: contestó %s, distinto de %s", c.name, answer, first)
		}
	}
	if *calls != 0 {
		t.Errorf("el handler se llamó %d veces sin haber entrado", *calls)
	}
}

func TestABigFileWithAWrongPasswordGetsTheSameError(t *testing.T) {
	url, _ := startProtected(t)
	resp, _ := send(t, url, make([]byte, 20<<20), func(r *http.Request) { r.SetBasicAuth("ana", "mala") })
	if resp.StatusCode != http.StatusUnauthorized {
		t.Errorf("código %d, se esperaba 401", resp.StatusCode)
	}
}

func TestThereIsNoUserWithoutRequire(t *testing.T) {
	if name := UserFrom(context.Background()); name != "" {
		t.Errorf("UserFrom = %q, se esperaba vacío", name)
	}
}
