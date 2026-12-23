package api

// Direcciones de store. Todas se llaman con POST.
const (
	PathStorePut  = "/store/put"
	PathStoreGet  = "/store/get"
	PathStoreHas  = "/store/has"
	PathStoreList = "/store/list"
)

// ContentListResponse lleva los hashes de todos los contenidos que guarda un
// store, ordenados. Se pide con un cuerpo vacío: {}.
type ContentListResponse struct {
	Hashes []string `json:"hashes"`
}

// ContentPutRequest guarda un contenido. El store comprueba antes su hash.
type ContentPutRequest struct {
	Hash    string `json:"hash"`
	Content []byte `json:"content"`
}

// ContentRequest lee un contenido o pregunta por él, según la dirección.
type ContentRequest struct {
	Hash string `json:"hash"`
}

// ContentResponse lleva los bytes leídos.
type ContentResponse struct {
	Content []byte `json:"content"`
}

// ContentHasResponse dice si el store tiene una copia que coincide con su hash.
type ContentHasResponse struct {
	Healthy bool `json:"healthy"`
}
