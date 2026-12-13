package api

// Direcciones del gateway, las que usan los clientes. Todas se llaman con POST.
const (
	PathFilePut               = "/files/put"
	PathFileGet               = "/files/get"
	PathFileAddTags           = "/files/add-tags"
	PathFileRemoveTags        = "/files/remove-tags"
	PathFileRename            = "/files/rename"
	PathFileDelete            = "/files/delete"
	PathFileQuery             = "/files/query"
	PathFileList              = "/files/list"
	PathFileDeleteByQuery     = "/files/delete-by-query"
	PathFileAddTagsByQuery    = "/files/add-tags-by-query"
	PathFileRemoveTagsByQuery = "/files/remove-tags-by-query"
	PathAuthCheck             = "/auth/check"
)

// PutRequest crea un archivo.
type PutRequest struct {
	RequestID string   `json:"request_id"`
	Name      string   `json:"name"`
	Tags      []string `json:"tags"`
	Content   []byte   `json:"content"`
}

// PutResponse lleva el ID del archivo creado.
type PutResponse struct {
	FileID string `json:"file_id"`
}

// GetResponse lleva el archivo completo.
type GetResponse struct {
	Name    string   `json:"name"`
	Content []byte   `json:"content"`
	Tags    []string `json:"tags"`
	Version int      `json:"version"`
}

// FileInfo describe un archivo sin su contenido ni su hash.
type FileInfo struct {
	FileID  string   `json:"file_id"`
	Name    string   `json:"name"`
	Tags    []string `json:"tags"`
	Version int      `json:"version"`
}

// FileInfosResponse lleva los archivos encontrados, ordenados por ID.
type FileInfosResponse struct {
	Files []FileInfo `json:"files"`
}

type AuthCheckResponse struct {
	User string `json:"user"`
}
