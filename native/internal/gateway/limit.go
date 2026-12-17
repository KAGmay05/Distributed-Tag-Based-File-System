package gateway

import (
	"net/http"

	"tagfs/internal/api"
	"tagfs/internal/httpjson"
)

// limitRequests atiende como máximo max peticiones a la vez. A las demás les
// contesta enseguida ServiceUnavailable, para que el cliente pruebe otro gateway.
func limitRequests(max int, next http.Handler) http.Handler {
	places := make(chan struct{}, max)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case places <- struct{}{}:
			defer func() { <-places }()
			next.ServeHTTP(w, r)
		default:
			httpjson.WriteError(w, api.ServiceUnavailable, "el gateway está atendiendo demasiadas peticiones")
		}
	})
}
