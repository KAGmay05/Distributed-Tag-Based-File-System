package client

import "net/http"

// basicAuth añade el usuario y la contraseña a cada petición que sale.
//
// Es un http.RoundTripper: la pieza de http.Client que de verdad envía la
// petición. Al ponerlo aquí, cualquier código que use el http.Client (como
// httpjson.Call) manda la autenticación sin saber que existe.
type basicAuth struct {
	user     string
	password string
	next     http.RoundTripper
}

func (a basicAuth) RoundTrip(req *http.Request) (*http.Response, error) {
	// Un RoundTripper no debe cambiar la petición que recibe, así que se copia.
	withAuth := req.Clone(req.Context())
	withAuth.SetBasicAuth(a.user, a.password)
	return a.next.RoundTrip(withAuth)
}
