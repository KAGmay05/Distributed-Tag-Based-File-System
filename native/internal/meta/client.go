package meta

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"tagfs/internal/api"
	"tagfs/internal/model"
)

const (
	attemptTimeout = 3 * time.Second
	dialTimeout    = time.Second
	retryBudget    = 10 * time.Second
	retryPause     = 50 * time.Millisecond
)

type reply int

const (
	answered reply = iota
	redirected
	unsent
	unknown
)

type Client struct {
	urls       []string
	httpClient *http.Client
	budget     time.Duration
	pause      time.Duration
	mu         sync.Mutex
	leader     string
}

func NewClient(urls ...string) *Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DialContext = (&net.Dialer{Timeout: dialTimeout, KeepAlive: 30 * time.Second}).DialContext
	c := &Client{
		httpClient: &http.Client{Timeout: attemptTimeout, Transport: transport},
		budget:     retryBudget,
		pause:      retryPause,
	}
	for _, u := range urls {
		if u = strings.TrimSuffix(strings.TrimSpace(u), "/"); u != "" && !slices.Contains(c.urls, u) {
			c.urls = append(c.urls, u)
		}
	}
	return c
}

func (c *Client) Intent(ctx context.Context, req api.IntentRequest) error {
	var resp struct{}
	return c.call(ctx, api.PathIntent, true, req, &resp)
}

func (c *Client) Create(ctx context.Context, req api.CreateRequest) (api.CreateResponse, error) {
	var resp api.CreateResponse
	err := c.call(ctx, api.PathCreate, true, req, &resp)
	return resp, err
}

func (c *Client) Get(ctx context.Context, req api.GetRequest) (api.File, error) {
	var resp api.File
	err := c.call(ctx, api.PathGet, true, req, &resp)
	return resp, err
}

func (c *Client) AddTags(ctx context.Context, req api.TagsRequest) (int, error) {
	return c.changeFile(ctx, api.PathAddTags, req.RequestID, req)
}

func (c *Client) RemoveTags(ctx context.Context, req api.TagsRequest) (int, error) {
	return c.changeFile(ctx, api.PathRemoveTags, req.RequestID, req)
}

func (c *Client) Rename(ctx context.Context, req api.RenameRequest) (int, error) {
	return c.changeFile(ctx, api.PathRename, req.RequestID, req)
}

func (c *Client) Delete(ctx context.Context, req api.DeleteRequest) (int, error) {
	return c.changeFile(ctx, api.PathDelete, req.RequestID, req)
}

func (c *Client) Query(ctx context.Context, req api.QueryRequest) ([]api.File, error) {
	return c.findFiles(ctx, api.PathQuery, req)
}

func (c *Client) List(ctx context.Context, req api.ListRequest) ([]api.File, error) {
	return c.findFiles(ctx, api.PathList, req)
}

func (c *Client) DeleteByQuery(ctx context.Context, req api.DeleteByQueryRequest) (map[string]int, error) {
	return c.changeByQuery(ctx, api.PathDeleteByQuery, req.RequestID, req)
}

func (c *Client) AddTagsByQuery(ctx context.Context, req api.TagsByQueryRequest) (map[string]int, error) {
	return c.changeByQuery(ctx, api.PathAddTagsByQuery, req.RequestID, req)
}

func (c *Client) RemoveTagsByQuery(ctx context.Context, req api.TagsByQueryRequest) (map[string]int, error) {
	return c.changeByQuery(ctx, api.PathRemoveTagsByQuery, req.RequestID, req)
}

func (c *Client) ContentInUse(ctx context.Context) ([]string, error) {
	var resp api.ContentInUseResponse
	err := c.call(ctx, api.PathContentInUse, true, struct{}{}, &resp)
	return resp.Hashes, err
}

func (c *Client) changeFile(ctx context.Context, path, requestID string, req any) (int, error) {
	var resp api.VersionResponse
	err := c.call(ctx, path, requestID != "", req, &resp)
	return resp.Version, err
}

func (c *Client) changeByQuery(ctx context.Context, path, requestID string, req any) (map[string]int, error) {
	var resp api.BulkResponse
	err := c.call(ctx, path, requestID != "", req, &resp)
	return resp.Done, err
}

func (c *Client) findFiles(ctx context.Context, path string, req any) ([]api.File, error) {
	var resp api.FilesResponse
	err := c.call(ctx, path, true, req, &resp)
	return resp.Files, err
}

func (c *Client) call(ctx context.Context, path string, repeatable bool, req, resp any) error {
	body, err := json.Marshal(req)
	if err != nil {
		return model.Errorf(api.InvalidRequest, "no se pudo preparar la petición a %s: %v", path, err)
	}
	if len(c.urls) == 0 {
		return model.Errorf(api.ServiceUnavailable, "no hay ninguna dirección de meta")
	}
	ctx, cancel := context.WithTimeout(ctx, c.budget)
	defer cancel()

	target := c.first()
	reached := false
	for attempt := 1; ; attempt++ {
		kind, hint, err := c.attempt(ctx, target, path, body, resp)
		reached = reached || kind != unsent
		switch {
		case kind == answered:
			c.remember(target)
			return err
		case kind == unknown && !repeatable:
			return model.Errorf(api.ServiceUnavailable, "%v; no se repite porque podría aplicarse dos veces", err)
		case ctx.Err() != nil:
			return giveUp(path, err)
		}
		next := c.after(target)
		if kind == redirected && hint != "" {
			next = strings.TrimSuffix(hint, "/")
			c.remember(next)
		}
		if attempt%len(c.urls) == 0 {
			if !reached {
				return giveUp(path, err)
			}
			reached = false
			timer := time.NewTimer(c.pause)
			select {
			case <-ctx.Done():
				timer.Stop()
				return giveUp(path, err)
			case <-timer.C:
			}
		}
		target = next
	}
}

func giveUp(path string, last error) error {
	if model.NameOf(last) == api.NotLeader {
		return model.Errorf(api.ServiceUnavailable, "meta no tiene líder para contestar a %s: %v", path, last)
	}
	return model.Errorf(api.ServiceUnavailable, "meta no contestó a %s a tiempo: %v", path, last)
}

func (c *Client) first() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.leader != "" {
		return c.leader
	}
	return c.urls[0]
}

func (c *Client) after(target string) string {
	i := slices.Index(c.urls, target)
	return c.urls[(i+1)%len(c.urls)]
}

func (c *Client) remember(target string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.leader = target
}

func (c *Client) attempt(ctx context.Context, target, path string, body []byte, resp any) (reply, string, error) {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, target+path, bytes.NewReader(body))
	if err != nil {
		return unsent, "", model.Errorf(api.ServiceUnavailable, "la dirección de meta %q no sirve: %v", target, err)
	}
	httpReq.Header.Set("Content-Type", "application/json")

	httpResp, err := c.httpClient.Do(httpReq)
	if err != nil {
		var opErr *net.OpError
		if errors.As(err, &opErr) && opErr.Op == "dial" {
			return unsent, "", model.Errorf(api.ServiceUnavailable, "no se pudo llegar a meta en %s: %v", target, err)
		}
		return unknown, "", model.Errorf(api.ServiceUnavailable, "meta en %s no respondió a %s: %v", target, path, err)
	}
	defer func() {
		io.Copy(io.Discard, httpResp.Body)
		httpResp.Body.Close()
	}()

	if httpResp.StatusCode != http.StatusOK {
		var errResp api.ErrorResponse
		if err := json.NewDecoder(httpResp.Body).Decode(&errResp); err != nil || errResp.Error == "" {
			return unknown, "", model.Errorf(api.ServiceUnavailable, "meta en %s contestó %d a %s sin un error del contrato", target, httpResp.StatusCode, path)
		}
		contractErr := &model.Error{Name: errResp.Error, Message: errResp.Message}
		switch errResp.Error {
		case api.NotLeader:
			return redirected, errResp.Leader, contractErr
		case api.ServiceUnavailable:
			return unknown, "", contractErr
		}
		return answered, "", contractErr
	}
	if err := json.NewDecoder(httpResp.Body).Decode(resp); err != nil {
		return unknown, "", model.Errorf(api.ServiceUnavailable, "la respuesta de meta en %s a %s no se pudo leer: %v", target, path, err)
	}
	return answered, "", nil
}
