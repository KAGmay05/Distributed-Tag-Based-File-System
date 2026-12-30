package gateway

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"time"

	"tagfs/internal/api"
	"tagfs/internal/auth"
	"tagfs/internal/meta"
	"tagfs/internal/model"
	"tagfs/internal/store"
)

const (
	// Cada petición puede tener un archivo entero en memoria.
	defaultMaxRequests = 32

	// Tiempo máximo de una operación completa, sumando meta y store.
	defaultTimeout = 30 * time.Second
)

// contentStore guarda bytes por su hash. Lo cumplen Replicas, que es lo que usa
// el gateway, y store.Client, que es el store de un solo nodo.
type contentStore interface {
	Put(ctx context.Context, hash string, data []byte) error
	Get(ctx context.Context, hash string) ([]byte, error)
}

// Gateway no guarda nada: coordina meta, que tiene las fichas, y el store, que tiene los bytes.
type Gateway struct {
	meta    *meta.Client
	content contentStore
	users   *auth.Users

	maxRequests int
	timeout     time.Duration
}

func New(metaClient *meta.Client, content contentStore, users *auth.Users) *Gateway {
	return &Gateway{
		meta:        metaClient,
		content:     content,
		users:       users,
		maxRequests: defaultMaxRequests,
		timeout:     defaultTimeout,
	}
}

// Put guarda un archivo nuevo de user y devuelve su ID.
func (g *Gateway) Put(ctx context.Context, user string, req api.PutRequest) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, g.timeout)
	defer cancel()

	tags, err := model.NormalizeTags(req.Tags)
	if err != nil {
		return "", err
	}
	fileID := newFileID()
	hash := store.Hash(req.Content)

	if err := g.meta.Intent(ctx, api.IntentRequest{FileID: fileID, ContentHash: hash}); err != nil {
		return "", err
	}
	if err := g.content.Put(ctx, hash, req.Content); err != nil {
		return "", err
	}
	created, err := g.meta.Create(ctx, api.CreateRequest{
		RequestID:   req.RequestID,
		User:        user,
		FileID:      fileID,
		Name:        req.Name,
		Tags:        tags,
		ContentHash: hash,
	})
	if err != nil {
		return "", err
	}
	// Si la petición es repetida, meta devuelve el ID del primer intento.
	return created.FileID, nil
}

// Get devuelve un archivo de user con su contenido. Si el archivo es de otro
// usuario, meta contesta FileNotFound, igual que si no existiera.
func (g *Gateway) Get(ctx context.Context, user, fileID string) (api.GetResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, g.timeout)
	defer cancel()

	file, err := g.meta.Get(ctx, api.GetRequest{User: user, FileID: fileID})
	if err != nil {
		return api.GetResponse{}, err
	}
	content, err := g.content.Get(ctx, file.ContentHash)
	if err != nil {
		return api.GetResponse{}, err
	}
	return api.GetResponse{Name: file.Name, Content: content, Tags: file.Tags, Version: file.Version}, nil
}

func newFileID() string {
	id := make([]byte, 16)
	rand.Read(id)
	return hex.EncodeToString(id)
}
