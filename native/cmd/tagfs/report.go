package main

import (
	"errors"
	"fmt"

	"tagfs/internal/api"
	"tagfs/internal/client"
	"tagfs/internal/model"
)

func sprintf(format string, args ...any) string { return fmt.Sprintf(format, args...) }

// report muestra un error de forma que lo entienda una persona y devuelve el
// código de salida que le corresponde. Sin error devuelve exitOK.
func (app *cli) report(err error) int {
	if err == nil {
		return exitOK
	}
	message, code := describe(err)
	fmt.Fprintln(app.errOut, message)
	return code
}

func describe(err error) (string, int) {
	var usage *usageError
	if errors.As(err, &usage) {
		if cmd, ok := commands[usage.command]; ok {
			return usage.message + "\nuso: " + cmd.usage, exitUsage
		}
		return usage.message + "\n(help muestra los comandos)", exitUsage
	}

	var maybe *client.MaybeDoneError
	if errors.As(err, &maybe) {
		return fmt.Sprintf("El sistema no confirmó la operación: quizá se hizo y quizá no.\n"+
			"Para saberlo sin hacerla dos veces, repite el mismo comando añadiendo:\n"+
			"  -request-id %s\n(detalle: %s)", maybe.RequestID, messageOf(maybe.Err)), exitUnavailable
	}

	var contract *model.Error
	if !errors.As(err, &contract) {
		return "error: " + err.Error(), exitFailed // por ejemplo, un archivo local que no se pudo leer
	}
	switch contract.Name {
	case api.Unauthorized:
		return "Usuario o contraseña incorrectos.", exitFailed
	case api.FileNotFound:
		return "No existe ese archivo entre los tuyos: " + contract.Message, exitFailed
	case api.ContentNotFound, api.ContentCorrupted:
		return "El contenido del archivo no se pudo recuperar: " + contract.Message, exitFailed
	case api.InvalidTag:
		return "Etiqueta no válida: " + contract.Message, exitFailed
	case api.InvalidQuery:
		return "Consulta no válida: " + contract.Message, exitFailed
	case api.InvalidRequest:
		return "Petición no válida: " + contract.Message, exitUsage
	case api.ServiceUnavailable, api.StorageUnavailable:
		return "El sistema no está disponible ahora: " + contract.Message, exitUnavailable
	}
	return fmt.Sprintf("error %s: %s", contract.Name, contract.Message), exitFailed
}

// messageOf da el texto de un error del contrato sin su nombre delante.
func messageOf(err error) string {
	var contract *model.Error
	if errors.As(err, &contract) {
		return contract.Message
	}
	return err.Error()
}
