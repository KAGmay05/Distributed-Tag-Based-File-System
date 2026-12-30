// Package api define los mensajes que se envían los procesos.
package api

import "net/http"

// Nombres de los errores de meta.
const (
	FileNotFound       = "FileNotFound"
	FileIDConflict     = "FileIdConflict"
	InvalidTag         = "InvalidTag"
	InvalidQuery       = "InvalidQuery"
	ServiceUnavailable = "ServiceUnavailable"
	IntentExpired      = "IntentExpired"
	NotLeader          = "NotLeader"
)

// Nombres de los errores de contenido y de peticiones mal formadas.
const (
	ContentNotFound    = "ContentNotFound"
	ContentCorrupted   = "ContentCorrupted"
	StorageUnavailable = "StorageUnavailable"
	InvalidRequest     = "InvalidRequest"
)

const Unauthorized = "Unauthorized"

// HTTPStatus devuelve el código HTTP que corresponde a un error.
func HTTPStatus(name string) int {
	switch name {
	case InvalidTag, InvalidQuery, InvalidRequest:
		return http.StatusBadRequest // 400
	case Unauthorized:
		return http.StatusUnauthorized // 401
	case FileNotFound, ContentNotFound:
		return http.StatusNotFound // 404
	case FileIDConflict, IntentExpired:
		return http.StatusConflict // 409
	case ServiceUnavailable, StorageUnavailable, NotLeader:
		return http.StatusServiceUnavailable // 503
	}
	return http.StatusInternalServerError // 500
}

// ErrorResponse es lo que contesta cualquier proceso cuando algo falla.
type ErrorResponse struct {
	Error   string `json:"error"`
	Message string `json:"message"`
	Leader  string `json:"leader,omitempty"`
}
