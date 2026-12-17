package meta

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"time"

	"tagfs/internal/api"
	"tagfs/internal/model"
)

const clientTimeout = 10 * time.Second

type Client struct {
	baseURL    string
	httpClient *http.Client
}

func NewClient(baseURL string) *Client {
	return &Client{
		baseURL:    strings.TrimSuffix(baseURL, "/"),
		httpClient: &http.Client{Timeout: clientTimeout},
	}
}

func (c *Client) Intent(ctx context.Context, req api.IntentRequest) error {
	var resp struct{}
	return c.call(ctx, api.PathIntent, req, &resp)
}

func (c *Client) Create(ctx context.Context, req api.CreateRequest) (api.CreateResponse, error) {
	var resp api.CreateResponse
	err := c.call(ctx, api.PathCreate, req, &resp)
	return resp, err
}

func (c *Client) Get(ctx context.Context, req api.GetRequest) (api.File, error) {
	var resp api.File
	err := c.call(ctx, api.PathGet, req, &resp)
	return resp, err
}

func (c *Client) AddTags(ctx context.Context, req api.TagsRequest) (int, error) {
	return c.changeFile(ctx, api.PathAddTags, req)
}

func (c *Client) RemoveTags(ctx context.Context, req api.TagsRequest) (int, error) {
	return c.changeFile(ctx, api.PathRemoveTags, req)
}

func (c *Client) Rename(ctx context.Context, req api.RenameRequest) (int, error) {
	return c.changeFile(ctx, api.PathRename, req)
}

func (c *Client) Delete(ctx context.Context, req api.DeleteRequest) (int, error) {
	return c.changeFile(ctx, api.PathDelete, req)
}

func (c *Client) Query(ctx context.Context, req api.QueryRequest) ([]api.File, error) {
	return c.findFiles(ctx, api.PathQuery, req)
}

func (c *Client) List(ctx context.Context, req api.ListRequest) ([]api.File, error) {
	return c.findFiles(ctx, api.PathList, req)
}

func (c *Client) DeleteByQuery(ctx context.Context, req api.DeleteByQueryRequest) (map[string]int, error) {
	return c.changeByQuery(ctx, api.PathDeleteByQuery, req)
}

func (c *Client) AddTagsByQuery(ctx context.Context, req api.TagsByQueryRequest) (map[string]int, error) {
	return c.changeByQuery(ctx, api.PathAddTagsByQuery, req)
}

func (c *Client) RemoveTagsByQuery(ctx context.Context, req api.TagsByQueryRequest) (map[string]int, error) {
	return c.changeByQuery(ctx, api.PathRemoveTagsByQuery, req)
}

func (c *Client) ContentInUse(ctx context.Context) ([]string, error) {
	var resp api.ContentInUseResponse
	err := c.call(ctx, api.PathContentInUse, struct{}{}, &resp)
	return resp.Hashes, err
}

func (c *Client) changeFile(ctx context.Context, path string, req any) (int, error) {
	var resp api.VersionResponse
	err := c.call(ctx, path, req, &resp)
	return resp.Version, err
}

func (c *Client) changeByQuery(ctx context.Context, path string, req any) (map[string]int, error) {
	var resp api.BulkResponse
	err := c.call(ctx, path, req, &resp)
	return resp.Done, err
}

func (c *Client) findFiles(ctx context.Context, path string, req any) ([]api.File, error) {
	var resp api.FilesResponse
	err := c.call(ctx, path, req, &resp)
	return resp.Files, err
}

func (c *Client) call(ctx context.Context, path string, req, resp any) error {
	body, err := json.Marshal(req)
	if err != nil {
		return model.Errorf(api.InvalidRequest, "no se pudo preparar la petición a %s: %v", path, err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+path, bytes.NewReader(body))
	if err != nil {
		return model.Errorf(api.InvalidRequest, "no se pudo preparar la petición a %s: %v", path, err)
	}
	httpReq.Header.Set("Content-Type", "application/json")

	httpResp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return model.Errorf(api.ServiceUnavailable, "meta no respondió a %s: %v", path, err)
	}
	defer func() {
		io.Copy(io.Discard, httpResp.Body)
		httpResp.Body.Close()
	}()

	if httpResp.StatusCode != http.StatusOK {
		var errResp api.ErrorResponse
		if err := json.NewDecoder(httpResp.Body).Decode(&errResp); err != nil || errResp.Error == "" {
			return model.Errorf(api.ServiceUnavailable, "meta contestó %d a %s sin un error del contrato", httpResp.StatusCode, path)
		}
		return &model.Error{Name: errResp.Error, Message: errResp.Message}
	}
	if err := json.NewDecoder(httpResp.Body).Decode(resp); err != nil {
		return model.Errorf(api.ServiceUnavailable, "la respuesta de meta a %s no se pudo leer: %v", path, err)
	}
	return nil
}
