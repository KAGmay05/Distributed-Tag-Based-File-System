package client

import (
	"context"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"tagfs/internal/api"
	"tagfs/internal/httpjson"
	"tagfs/internal/model"
)

// requestTimeout es lo máximo que se espera a un gateway. Es más largo que el
// tiempo que se da el gateway a sí mismo (30 s), para que sea el gateway quien
// corte primero y conteste ServiceUnavailable en vez de dejarnos sin respuesta.
const requestTimeout = 40 * time.Second

// connectTimeout es lo máximo que se espera para abrir la conexión. Un nodo
// aislado de la red no contesta ni siquiera para conectarse; sin este límite
// se tardaría todo requestTimeout en pasar al siguiente gateway.
const connectTimeout = 5 * time.Second

// Client habla con los gateways en nombre de un usuario.
//
// Se puede usar desde varias goroutines a la vez.
type Client struct {
	gateways   []string
	httpClient *http.Client

	// preferred es el índice del último gateway que contestó. Las peticiones
	// empiezan por él, para no esperar otra vez a uno que ya se sabe caído.
	preferred atomic.Int32
}

// New prepara un cliente para los gateways dados, por ejemplo
// "node1:8080" o "http://localhost:8080". No se conecta todavía:
// para comprobar el usuario y la contraseña hay que llamar a Check.
func New(gateways []string, user, password string) (*Client, error) {
	var urls []string
	for _, address := range gateways {
		address = strings.TrimSpace(address)
		if address == "" {
			continue
		}
		if !strings.Contains(address, "://") {
			address = "http://" + address
		}
		urls = append(urls, strings.TrimSuffix(address, "/"))
	}
	if len(urls) == 0 {
		return nil, model.Errorf(api.InvalidRequest, "hace falta al menos un gateway")
	}

	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DialContext = (&net.Dialer{Timeout: connectTimeout, KeepAlive: 30 * time.Second}).DialContext
	return &Client{
		gateways: urls,
		httpClient: &http.Client{
			Timeout:   requestTimeout,
			Transport: basicAuth{user: user, password: password, next: transport},
		},
	}, nil
}

// Check comprueba el usuario y la contraseña y devuelve el nombre del usuario
// tal como lo conoce el sistema. Si están mal, el error es Unauthorized.
func (c *Client) Check(ctx context.Context) (string, error) {
	var resp api.AuthCheckResponse
	if err := c.call(ctx, api.PathAuthCheck, struct{}{}, &resp); err != nil {
		return "", err
	}
	return resp.User, nil
}

// call envía la misma petición a los gateways, uno detrás de otro, hasta que
// uno dé una respuesta definitiva: un éxito o un error que otro gateway
// repetiría igual (como Unauthorized o FileNotFound).
//
// Empieza por el último gateway que contestó y prueba cada uno una sola vez.
// Como req es siempre el mismo, el request_id que lleve dentro también:
// si un intento anterior sí se hizo, el sistema lo reconoce y no lo repite.
func (c *Client) call(ctx context.Context, path string, req, resp any) error {
	first := int(c.preferred.Load())
	var lastErr error
	for i := range c.gateways {
		if ctx.Err() != nil {
			break // quien llamó canceló la operación: no se prueba ningún otro
		}
		index := (first + i) % len(c.gateways)
		err := httpjson.Call(ctx, c.httpClient, c.gateways[index]+path, api.ServiceUnavailable, req, resp)
		if !tryAnother(err) {
			c.preferred.Store(int32(index)) // este gateway contestó
			return err
		}
		lastErr = err
	}
	if lastErr == nil {
		return model.Errorf(api.ServiceUnavailable, "la operación se canceló antes de enviarla: %v", ctx.Err())
	}
	return model.Errorf(model.NameOf(lastErr), "ningún gateway dio una respuesta definitiva; el último: %v", lastErr)
}

// tryAnother dice si vale la pena repetir la petición en otro gateway.
//
//   - ServiceUnavailable: el gateway no contestó, o su meta no pudo confirmar
//     el cambio ("quizá se hizo"). Otro gateway puede estar bien.
//   - StorageUnavailable: el gateway no llegó a suficientes stores. Si ese nodo
//     está aislado de la red, otro gateway sí puede llegar a ellos.
//
// Cualquier otro error es la respuesta del sistema y sería la misma en todos.
func tryAnother(err error) bool {
	switch model.NameOf(err) {
	case api.ServiceUnavailable, api.StorageUnavailable:
		return true
	}
	return false
}
