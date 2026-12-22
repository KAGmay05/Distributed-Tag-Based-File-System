package client

import (
	"context"

	"tagfs/internal/api"
)

// En todas estas operaciones el campo User de la petición se deja vacío:
// el gateway toma el usuario de la autenticación, nunca del cuerpo.

// AddTags agrega etiquetas a un archivo y devuelve su nueva versión.
func (c *Client) AddTags(ctx context.Context, fileID string, tags []string) (int, error) {
	resp, err := change[api.VersionResponse](c, ctx, api.PathFileAddTags, func(requestID string) any {
		return api.TagsRequest{RequestID: requestID, FileID: fileID, Tags: tagList(tags)}
	})
	return resp.Version, err
}

// RemoveTags quita etiquetas de un archivo y devuelve su nueva versión.
func (c *Client) RemoveTags(ctx context.Context, fileID string, tags []string) (int, error) {
	resp, err := change[api.VersionResponse](c, ctx, api.PathFileRemoveTags, func(requestID string) any {
		return api.TagsRequest{RequestID: requestID, FileID: fileID, Tags: tagList(tags)}
	})
	return resp.Version, err
}

// Rename cambia el nombre de un archivo y devuelve su nueva versión.
func (c *Client) Rename(ctx context.Context, fileID, name string) (int, error) {
	resp, err := change[api.VersionResponse](c, ctx, api.PathFileRename, func(requestID string) any {
		return api.RenameRequest{RequestID: requestID, FileID: fileID, Name: name}
	})
	return resp.Version, err
}

// Delete elimina un archivo y devuelve la versión con la que quedó borrado.
func (c *Client) Delete(ctx context.Context, fileID string) (int, error) {
	resp, err := change[api.VersionResponse](c, ctx, api.PathFileDelete, func(requestID string) any {
		return api.DeleteRequest{RequestID: requestID, FileID: fileID}
	})
	return resp.Version, err
}

// Query devuelve los archivos que cumplen la consulta, ordenados por ID.
func (c *Client) Query(ctx context.Context, query string) ([]api.FileInfo, error) {
	resp, err := read[api.FileInfosResponse](c, ctx, api.PathFileQuery, api.QueryRequest{Query: query})
	return resp.Files, err
}

// List devuelve todos los archivos del usuario, ordenados por ID.
func (c *Client) List(ctx context.Context) ([]api.FileInfo, error) {
	// Query queda en nil: "sin consulta", que no es lo mismo que una
	// consulta vacía (esa el sistema la rechaza).
	resp, err := read[api.FileInfosResponse](c, ctx, api.PathFileList, api.ListRequest{})
	return resp.Files, err
}

// DeleteByQuery elimina los archivos que cumplen la consulta. Devuelve, por
// cada archivo eliminado, la versión con la que quedó.
func (c *Client) DeleteByQuery(ctx context.Context, query string) (map[string]int, error) {
	resp, err := change[api.BulkResponse](c, ctx, api.PathFileDeleteByQuery, func(requestID string) any {
		return api.DeleteByQueryRequest{RequestID: requestID, Query: query}
	})
	return resp.Done, err
}

// AddTagsByQuery agrega etiquetas a los archivos que cumplen la consulta.
// Devuelve la nueva versión de cada uno.
func (c *Client) AddTagsByQuery(ctx context.Context, query string, tags []string) (map[string]int, error) {
	resp, err := change[api.BulkResponse](c, ctx, api.PathFileAddTagsByQuery, func(requestID string) any {
		return api.TagsByQueryRequest{RequestID: requestID, Query: query, Tags: tagList(tags)}
	})
	return resp.Done, err
}

// RemoveTagsByQuery quita etiquetas de los archivos que cumplen la consulta.
// Devuelve la nueva versión de cada uno.
func (c *Client) RemoveTagsByQuery(ctx context.Context, query string, tags []string) (map[string]int, error) {
	resp, err := change[api.BulkResponse](c, ctx, api.PathFileRemoveTagsByQuery, func(requestID string) any {
		return api.TagsByQueryRequest{RequestID: requestID, Query: query, Tags: tagList(tags)}
	})
	return resp.Done, err
}
