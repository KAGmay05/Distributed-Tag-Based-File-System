package gateway

import (
	"io"
	"net/http"
)

// readRestOfBody lee lo que el handler no leyó del cuerpo, como cuando contesta
// Unauthorized sin mirarlo. Si la conexión se cierra con datos sin leer, el
// sistema la corta con un RST y el cliente puede perder la respuesta.
func readRestOfBody(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := r.Body
		next.ServeHTTP(w, r)
		io.Copy(io.Discard, io.LimitReader(body, maxBodyBytes))
	})
}
