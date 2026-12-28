package client

import (
	"context"

	"tagfs/internal/api"
)

// Put sube un archivo nuevo y devuelve su ID.
//
// El request_id se decide una sola vez y se repite en cada gateway que se
// prueba, así que aunque un intento se haga sin que llegue la respuesta, el
// archivo se crea una sola vez. Para repetir un Put concreto, ver WithRequestID.
func (c *Client) Put(ctx context.Context, name string, tags []string, content []byte) (string, error) {
	resp, err := change[api.PutResponse](c, ctx, api.PathFilePut, func(requestID string) any {
		return api.PutRequest{RequestID: requestID, Name: name, Tags: tagList(tags), Content: content}
	})
	return resp.FileID, err
}

// Get descarga un archivo: su nombre, contenido, etiquetas y versión.
func (c *Client) Get(ctx context.Context, fileID string) (api.GetResponse, error) {
	// El campo User se deja vacío: el gateway toma el usuario de la
	// autenticación, nunca del cuerpo.
	return read[api.GetResponse](c, ctx, api.PathFileGet, api.GetRequest{FileID: fileID})
}
