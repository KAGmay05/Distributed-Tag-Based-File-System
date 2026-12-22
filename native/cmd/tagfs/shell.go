package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"strings"

	"tagfs/internal/client"
)

// session es lo que recuerda la sesión interactiva: el cliente de quien entró.
// La contraseña solo existe dentro del cliente, en memoria; logout lo suelta.
type session struct {
	client *client.Client
	user   string
}

// shell abre la sesión interactiva. Termina con exit, quit o al acabarse la
// entrada (Ctrl+D, o Ctrl+Z y Enter en Windows).
func (app *cli) shell(ctx context.Context, gateways []string, defaultUser string) int {
	fmt.Fprintln(app.out, "tagfs: escribe help para ver los comandos y login para entrar.")
	var current session
	for {
		fmt.Fprint(app.out, prompt(current))
		line, err := app.in.ReadString('\n')
		if err != nil && line == "" {
			fmt.Fprintln(app.out)
			return exitOK // se acabó la entrada
		}
		words, splitErr := splitLine(line)
		if splitErr != nil {
			app.report(splitErr)
			continue
		}
		if len(words) == 0 {
			continue
		}

		switch name, args := words[0], words[1:]; name {
		case "exit", "quit":
			return exitOK
		case "help":
			app.shellHelp()
		case "login":
			next, err := app.login(ctx, gateways, args, defaultUser)
			if err != nil {
				app.report(err)
				continue
			}
			current = next
			fmt.Fprintf(app.out, "Sesión iniciada como %s.\n", current.user)
		case "logout":
			if current.client == nil {
				fmt.Fprintln(app.out, "No había ninguna sesión iniciada.")
				continue
			}
			fmt.Fprintf(app.out, "Sesión de %s cerrada.\n", current.user)
			current = session{}
		default:
			cmd, ok := commands[name]
			if !ok {
				app.report(usageErrorf("no existe el comando %q", name))
				continue
			}
			if current.client == nil {
				fmt.Fprintln(app.errOut, "Primero inicia sesión con login.")
				continue
			}
			app.runInShell(ctx, cmd, current.client, args)
		}
	}
}

// runInShell ejecuta un comando. Ctrl+C mientras se ejecuta lo cancela a él,
// no a la sesión.
func (app *cli) runInShell(ctx context.Context, cmd command, c *client.Client, args []string) {
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt)
	defer stop()
	app.report(cmd.run(ctx, c, args, app.out))
}

// login pide la contraseña sin mostrarla y la comprueba con Check antes de
// dar la sesión por buena.
func (app *cli) login(ctx context.Context, gateways, args []string, defaultUser string) (session, error) {
	if len(args) > 1 {
		return session{}, usageErrorf("login: usa login [usuario]")
	}
	user := defaultUser
	if len(args) == 1 {
		user = args[0]
	}
	if user == "" {
		fmt.Fprint(app.errOut, "Usuario: ")
		line, err := app.in.ReadString('\n')
		if err != nil && line == "" {
			return session{}, fmt.Errorf("no se pudo leer el usuario: %w", err)
		}
		user = strings.TrimSpace(line)
	}
	if user == "" {
		return session{}, usageErrorf("login: falta el usuario")
	}
	password, err := app.readPassword()
	if err != nil {
		return session{}, err
	}
	c, err := client.New(gateways, user, password)
	if err != nil {
		return session{}, err
	}
	known, err := c.Check(ctx)
	if err != nil {
		return session{}, err
	}
	return session{client: c, user: known}, nil
}

func prompt(current session) string {
	if current.client == nil {
		return "tagfs> "
	}
	return current.user + "@tagfs> "
}

func (app *cli) shellHelp() {
	w := app.errOut
	fmt.Fprintln(w, "Sesión:")
	fmt.Fprintf(w, "  %-50s %s\n", "login [usuario]", "entra; la contraseña no se ve al escribirla")
	fmt.Fprintf(w, "  %-50s %s\n", "logout", "sale y olvida la contraseña")
	fmt.Fprintf(w, "  %-50s %s\n", "exit", "cierra tagfs")
	fmt.Fprintln(w, "Comandos (con la sesión iniciada; las comillas agrupan palabras):")
	app.printCommands()
}
