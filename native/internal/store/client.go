package store

import (
	"context"
	"net/http"
	"strings"
	"time"

	"tagfs/internal/api"
	"tagfs/internal/httpjson"
	"tagfs/internal/model"
)

// Es mayor que el de meta porque aquí viajan los bytes de los archivos.
const clientTimeout = 30 * time.Second

// Client habla por la red con el store de un nodo. Si el store no contesta,
// sus métodos devuelven StorageUnavailable.
type Client struct {
	baseURL    string
	httpClient *http.Client
}

// NewClient recibe la dirección del store, por ejemplo http://nodo3:8101.
func NewClient(baseURL string) *Client {
	return &Client{
		baseURL:    strings.TrimSuffix(baseURL, "/"),
		httpClient: &http.Client{Timeout: clientTimeout},
	}
}

func (c *Client) Put(ctx context.Context, hash string, data []byte) error {
	var resp struct{}
	return c.call(ctx, api.PathStorePut, api.ContentPutRequest{Hash: hash, Content: data}, &resp)
}

// Get comprueba otra vez el hash, por si los bytes se dañaron en el camino.
func (c *Client) Get(ctx context.Context, hash string) ([]byte, error) {
	var resp api.ContentResponse
	if err := c.call(ctx, api.PathStoreGet, api.ContentRequest{Hash: hash}, &resp); err != nil {
		return nil, err
	}
	if Hash(resp.Content) != hash {
		return nil, model.Errorf(api.ContentCorrupted, "%s envió bytes que no coinciden con %s", c.baseURL, hash)
	}
	return resp.Content, nil
}

func (c *Client) Has(ctx context.Context, hash string) (bool, error) {
	var resp api.ContentHasResponse
	err := c.call(ctx, api.PathStoreHas, api.ContentRequest{Hash: hash}, &resp)
	return resp.Healthy, err
}

func (c *Client) call(ctx context.Context, path string, req, resp any) error {
	return httpjson.Call(ctx, c.httpClient, c.baseURL+path, api.StorageUnavailable, req, resp)
}
