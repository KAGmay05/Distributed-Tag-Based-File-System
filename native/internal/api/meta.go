package api

// Direcciones de meta. Todas se llaman con POST.
const (
	PathIntent            = "/meta/intent"
	PathCreate            = "/meta/create"
	PathGet               = "/meta/get"
	PathAddTags           = "/meta/add-tags"
	PathRemoveTags        = "/meta/remove-tags"
	PathRename            = "/meta/rename"
	PathDelete            = "/meta/delete"
	PathQuery             = "/meta/query"
	PathList              = "/meta/list"
	PathDeleteByQuery     = "/meta/delete-by-query"
	PathAddTagsByQuery    = "/meta/add-tags-by-query"
	PathRemoveTagsByQuery = "/meta/remove-tags-by-query"
	PathContentInUse      = "/meta/content-in-use"
)

// File es la ficha de un archivo vivo.
type File struct {
	FileID      string   `json:"file_id"`
	Name        string   `json:"name"`
	Tags        []string `json:"tags"`
	ContentHash string   `json:"content_hash"`
	Version     int      `json:"version"`
}

// IntentRequest avisa de que se van a subir los bytes de un put.
type IntentRequest struct {
	FileID      string `json:"file_id"`
	ContentHash string `json:"content_hash"`
}

// CreateRequest pide crear la ficha cuando los bytes ya están guardados.
type CreateRequest struct {
	RequestID   string   `json:"request_id"`
	User        string   `json:"user"`
	FileID      string   `json:"file_id"`
	Name        string   `json:"name"`
	Tags        []string `json:"tags"`
	ContentHash string   `json:"content_hash"`
}

// CreateResponse lleva el ID definitivo: si la petición es repetida, es el
// del primer intento y no el que se acaba de enviar.
type CreateResponse struct {
	FileID  string `json:"file_id"`
	Version int    `json:"version"`
}

// GetRequest pide la ficha de un archivo. Se contesta con File.
type GetRequest struct {
	User   string `json:"user"`
	FileID string `json:"file_id"`
}

// TagsRequest agrega o quita etiquetas, según la dirección.
type TagsRequest struct {
	RequestID string   `json:"request_id"`
	User      string   `json:"user"`
	FileID    string   `json:"file_id"`
	Tags      []string `json:"tags"`
}

// RenameRequest cambia el nombre de un archivo.
type RenameRequest struct {
	RequestID string `json:"request_id"`
	User      string `json:"user"`
	FileID    string `json:"file_id"`
	Name      string `json:"name"`
}

// DeleteRequest elimina un archivo.
type DeleteRequest struct {
	RequestID string `json:"request_id"`
	User      string `json:"user"`
	FileID    string `json:"file_id"`
}

// VersionResponse lleva la versión del archivo después del cambio.
type VersionResponse struct {
	Version int `json:"version"`
}

// QueryRequest pide los archivos que cumplen una consulta.
type QueryRequest struct {
	User  string `json:"user"`
	Query string `json:"query"`
}

// ListRequest pide la lista de archivos, con o sin consulta.
//
// Query es un puntero porque el contrato distingue dos casos que con un string
// llegarían iguales: sin consulta (nil, o el campo ausente en el JSON) se listan
// todos los archivos vivos del usuario; una consulta vacía ("") es inválida y se
// rechaza con InvalidQuery, como cualquier otra consulta mal escrita.
type ListRequest struct {
	User  string  `json:"user"`
	Query *string `json:"query,omitempty"`
}

// FilesResponse lleva las fichas encontradas, ordenadas por ID.
type FilesResponse struct {
	Files []File `json:"files"`
}

// DeleteByQueryRequest elimina los archivos que cumplen la consulta.
type DeleteByQueryRequest struct {
	RequestID string `json:"request_id"`
	User      string `json:"user"`
	Query     string `json:"query"`
}

// TagsByQueryRequest agrega o quita etiquetas a los que cumplen la consulta.
type TagsByQueryRequest struct {
	RequestID string   `json:"request_id"`
	User      string   `json:"user"`
	Query     string   `json:"query"`
	Tags      []string `json:"tags"`
}

// BulkResponse lleva la versión resultante de cada archivo que cumplía la consulta.
type BulkResponse struct {
	Done map[string]int `json:"done"`
}

// ContentInUseResponse lleva los hashes que no se pueden borrar: los de las
// fichas vivas y los de los avisos de put que no han caducado.
type ContentInUseResponse struct {
	Hashes []string `json:"hashes"`
}
