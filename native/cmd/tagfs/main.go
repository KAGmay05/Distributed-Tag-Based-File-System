// tagfs es el cliente de terminal del sistema de archivos por etiquetas.
//
// Se puede usar de dos formas:
//
//	tagfs [opciones] <comando> [argumentos]   hace una operación y termina
//	tagfs [opciones] [shell]                  abre una sesión con login y logout
//
// La contraseña nunca se pasa como opción, porque quedaría en el historial de
// la terminal: en un comando suelto se lee de TAGFS_PASSWORD, y en la sesión
// se pide sin mostrarla en pantalla. Nunca se guarda en disco.
package main

import (
	"bufio"
	"context"
	"os"
	"os/signal"

	"golang.org/x/term"
)

func main() {
	// Ctrl+C cancela el contexto: la operación en curso se detiene y no se
	// prueba ningún otro gateway.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	app := &cli{
		in:       bufio.NewReader(os.Stdin),
		out:      os.Stdout,
		errOut:   os.Stderr,
		getenv:   os.Getenv,
		terminal: term.IsTerminal(int(os.Stdin.Fd())),
		hidden:   func() ([]byte, error) { return term.ReadPassword(int(os.Stdin.Fd())) },
	}
	code := app.run(ctx, os.Args[1:])
	stop()
	os.Exit(code)
}
