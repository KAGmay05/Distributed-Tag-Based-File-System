package gateway

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"net/url"
	"testing"
	"time"

	"tagfs/internal/api"
)

// Como el cliente de Python: pide cerrar la conexión, envía las cabeceras y el
// cuerpo por separado y solo después lee. Si el gateway contestaba sin leer el
// cuerpo, la conexión se cortaba y la respuesta se perdía.
func TestAnAnswerSentWithoutReadingTheBodyArrives(t *testing.T) {
	s := start(t)
	address, _ := url.Parse(s.url)
	body := `{"name":"a.txt","content":"aG9sYQ==","tags":[],"request_id":"r1"}`
	headers := fmt.Sprintf("POST %s HTTP/1.1\r\nHost: %s\r\nConnection: close\r\n"+
		"Authorization: Basic dGVzdDAxOm1hbGE=\r\nContent-Type: application/json\r\n"+
		"Content-Length: %d\r\n\r\n", api.PathFilePut, address.Host, len(body))

	for i := range 3 {
		conn, err := net.Dial("tcp", address.Host)
		if err != nil {
			t.Fatal(err)
		}
		conn.Write([]byte(headers))
		time.Sleep(50 * time.Millisecond)
		conn.Write([]byte(body))
		time.Sleep(300 * time.Millisecond)
		answer, err := io.ReadAll(conn)
		conn.Close()
		if err != nil || !bytes.Contains(answer, []byte(api.Unauthorized)) {
			t.Fatalf("petición %d: %q, %v", i, answer, err)
		}
	}
}
