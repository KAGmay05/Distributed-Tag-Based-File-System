package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"

	"tagfs/internal/client"
)

// Códigos de salida, para que un script sepa qué pasó.
const (
	exitOK          = 0
	exitFailed      = 1 // el sistema contestó que no (archivo que no existe, etiqueta mala...)
	exitUsage       = 2 // el comando está mal escrito o falta configuración
	exitUnavailable = 3 // el sistema no contestó: si era un cambio, quizá se hizo
)

// defaultGateway es donde escucha el gateway si se arranca sin -addr.
const defaultGateway = "localhost:8100"

// cli guarda todo lo que el programa usa del mundo exterior. En las pruebas
// se cambia por textos y funciones falsas.
type cli struct {
	in       *bufio.Reader
	out      io.Writer // resultados
	errOut   io.Writer // errores, avisos y preguntas
	getenv   func(string) string
	terminal bool                   // la entrada es una terminal (no un archivo ni una tubería)
	hidden   func() ([]byte, error) // lee de la terminal sin mostrar lo que se escribe
}

// run es el programa entero: devuelve el código de salida.
func (app *cli) run(ctx context.Context, args []string) int {
	flags := flag.NewFlagSet("tagfs", flag.ContinueOnError)
	flags.SetOutput(app.errOut)
	gateways := flags.String("gateways", app.envOr("TAGFS_GATEWAYS", defaultGateway),
		"gateways separados por comas, por ejemplo node1:8080,node2:8080 (o TAGFS_GATEWAYS)")
	user := flags.String("user", app.getenv("TAGFS_USER"), "usuario (o TAGFS_USER)")
	flags.Usage = func() { app.usage(flags) }
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitUsage
	}
	addresses := strings.Split(*gateways, ",")

	rest := flags.Args()
	if len(rest) == 0 || rest[0] == "shell" {
		return app.shell(ctx, addresses, *user)
	}
	if rest[0] == "help" {
		app.usage(flags)
		return exitOK
	}
	cmd, ok := commands[rest[0]]
	if !ok {
		return app.report(usageErrorf("no existe el comando %q", rest[0]))
	}

	if *user == "" {
		return app.report(usageErrorf("falta el usuario: usa -user o TAGFS_USER"))
	}
	password := app.getenv("TAGFS_PASSWORD")
	if password == "" {
		if !app.terminal {
			return app.report(usageErrorf("falta la contraseña: ponla en TAGFS_PASSWORD"))
		}
		var err error
		if password, err = app.readPassword(); err != nil {
			return app.report(err)
		}
	}
	c, err := client.New(addresses, *user, password)
	if err != nil {
		return app.report(err)
	}
	return app.report(cmd.run(ctx, c, rest[1:], app.out))
}

func (app *cli) envOr(name, fallback string) string {
	if value := app.getenv(name); value != "" {
		return value
	}
	return fallback
}

// readPassword pide la contraseña. En una terminal no se ve lo que se escribe;
// si la entrada viene de un archivo o una tubería, se lee una línea.
func (app *cli) readPassword() (string, error) {
	fmt.Fprint(app.errOut, "Contraseña: ")
	if app.terminal {
		password, err := app.hidden()
		fmt.Fprintln(app.errOut) // el Enter no se mostró
		if err != nil {
			return "", fmt.Errorf("no se pudo leer la contraseña: %w", err)
		}
		return string(password), nil
	}
	line, err := app.in.ReadString('\n')
	if err != nil && line == "" {
		return "", fmt.Errorf("no se pudo leer la contraseña: %w", err)
	}
	return strings.TrimRight(line, "\r\n"), nil
}

func (app *cli) usage(flags *flag.FlagSet) {
	fmt.Fprintln(app.errOut, `Uso:
  tagfs [opciones] <comando> [argumentos]   hace una operación y termina
  tagfs [opciones] [shell]                  abre una sesión con login y logout

En un comando suelto, la contraseña se lee de TAGFS_PASSWORD.

Opciones:`)
	flags.PrintDefaults()
	fmt.Fprintln(app.errOut, "\nComandos:")
	app.printCommands()
}

func (app *cli) printCommands() {
	for _, name := range commandOrder {
		cmd := commands[name]
		fmt.Fprintf(app.errOut, "  %-50s %s\n", cmd.usage, cmd.help)
	}
}
