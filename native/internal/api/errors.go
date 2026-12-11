// Package api define los mensajes que se envían los procesos.
package api

// Nombres de los errores de meta.
const (
	FileNotFound       = "FileNotFound"
	FileIDConflict     = "FileIdConflict"
	InvalidTag         = "InvalidTag"
	InvalidQuery       = "InvalidQuery"
	ServiceUnavailable = "ServiceUnavailable"
	IntentExpired      = "IntentExpired"
)

// ErrorResponse es lo que contesta cualquier proceso cuando algo falla.
type ErrorResponse struct {
	Error   string `json:"error"`
	Message string `json:"message"`
}
