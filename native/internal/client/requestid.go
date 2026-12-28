package client

import (
	"context"
	"crypto/rand"
	"fmt"

	"tagfs/internal/api"
	"tagfs/internal/model"
)

// NewRequestID crea un identificador nuevo para una operación que cambia algo.
//
// Son 128 bits al azar escritos como 26 letras y números: la probabilidad de
// que dos operaciones reciban el mismo es despreciable.
func NewRequestID() string {
	return rand.Text()
}

type requestIDKey struct{}

// WithRequestID devuelve un contexto que hace que la próxima operación que
// cambia algo use requestID en vez de crear uno nuevo.
//
// Sirve para repetir una operación que terminó en ServiceUnavailable ("quizá
// se hizo"): con el mismo request_id, el sistema devuelve el resultado del
// primer intento si se llegó a hacer, o la hace ahora si no.
//
//	ctx := client.WithRequestID(ctx, "A4I2OZVNKQUSUQR3TQRCZOEL7L")
//	version, err := c.AddTags(ctx, fileID, tags)
func WithRequestID(ctx context.Context, requestID string) context.Context {
	return context.WithValue(ctx, requestIDKey{}, requestID)
}

// requestIDFor devuelve el request_id de una operación: el de WithRequestID
// si se dio, o uno nuevo si no.
func requestIDFor(ctx context.Context) (string, error) {
	requestID, given := ctx.Value(requestIDKey{}).(string)
	if !given {
		return NewRequestID(), nil
	}
	if requestID == "" {
		// Sin request_id el sistema no puede reconocer un reintento y
		// haría el cambio otra vez en cada uno.
		return "", model.Errorf(api.InvalidRequest, "falta el request_id")
	}
	return requestID, nil
}

// change envía una operación que cambia algo.
//
// Decide el request_id una sola vez, antes de probar los gateways, y build
// lo mete en la petición. Así todos los intentos llevan el mismo.
func change[T any](c *Client, ctx context.Context, path string, build func(requestID string) any) (T, error) {
	var resp T
	requestID, err := requestIDFor(ctx)
	if err != nil {
		return resp, err
	}
	if err := c.call(ctx, path, build(requestID), &resp); err != nil {
		var empty T
		return empty, withRequestID(err, requestID)
	}
	return resp, nil
}

// read envía una operación que solo lee. No lleva request_id: repetirla en
// otro gateway no cambia nada.
func read[T any](c *Client, ctx context.Context, path string, req any) (T, error) {
	var resp T
	if err := c.call(ctx, path, req, &resp); err != nil {
		var empty T
		return empty, err
	}
	return resp, nil
}

// MaybeDoneError es el error de una operación que cambia algo y que quizá se
// hizo: ningún gateway confirmó el resultado. Para saberlo, se repite con
// WithRequestID(ctx, RequestID).
//
// Envuelve al error del contrato, así que model.NameOf sigue dando su nombre
// (ServiceUnavailable o StorageUnavailable).
type MaybeDoneError struct {
	RequestID string
	Err       error
}

func (e *MaybeDoneError) Error() string {
	return fmt.Sprintf("%v; quizá se hizo: repítelo con el request_id %s", e.Err, e.RequestID)
}

func (e *MaybeDoneError) Unwrap() error { return e.Err }

// withRequestID convierte en MaybeDoneError un error tras el que la operación
// quizá se hizo, para que se pueda repetir con el mismo request_id.
func withRequestID(err error, requestID string) error {
	if !tryAnother(err) {
		return err // respuesta definitiva: no hay nada que repetir
	}
	return &MaybeDoneError{RequestID: requestID, Err: err}
}

// tagList evita mandar las etiquetas como null en el JSON.
func tagList(tags []string) []string {
	if tags == nil {
		return []string{}
	}
	return tags
}
