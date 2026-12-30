package httpjson

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"

	"tagfs/internal/api"
	"tagfs/internal/model"
)

// Call envía req por POST a url y guarda la respuesta en resp.
//
// Si el otro proceso contesta un error del contrato, devuelve ese error. Si no
// contesta, o contesta algo que no se entiende, devuelve el error unavailable.
func Call(ctx context.Context, client *http.Client, url, unavailable string, req, resp any) error {
	body, err := json.Marshal(req)
	if err != nil {
		return model.Errorf(api.InvalidRequest, "no se pudo preparar la petición a %s: %v", url, err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return model.Errorf(api.InvalidRequest, "no se pudo preparar la petición a %s: %v", url, err)
	}
	httpReq.Header.Set("Content-Type", "application/json")

	httpResp, err := client.Do(httpReq)
	if err != nil {
		return model.Errorf(unavailable, "%s no respondió: %v", url, err)
	}
	defer func() {
		// Leer lo que quede permite reutilizar la conexión.
		io.Copy(io.Discard, httpResp.Body)
		httpResp.Body.Close()
	}()

	if httpResp.StatusCode != http.StatusOK {
		var errResp api.ErrorResponse
		if err := json.NewDecoder(httpResp.Body).Decode(&errResp); err != nil || errResp.Error == "" {
			return model.Errorf(unavailable, "%s contestó %d sin un error del contrato", url, httpResp.StatusCode)
		}
		return &model.Error{Name: errResp.Error, Message: errResp.Message}
	}
	if err := json.NewDecoder(httpResp.Body).Decode(resp); err != nil {
		return model.Errorf(unavailable, "la respuesta de %s no se pudo leer: %v", url, err)
	}
	return nil
}
