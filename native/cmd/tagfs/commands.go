package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"text/tabwriter"

	"tagfs/internal/api"
	"tagfs/internal/client"
)

// command es una operación de la terminal. Los mismos comandos sirven para
// los comandos sueltos y para la sesión interactiva.
type command struct {
	usage string
	help  string
	run   func(ctx context.Context, c *client.Client, args []string, out io.Writer) error
}

var commandOrder = []string{
	"check", "put", "get", "list", "query",
	"tag", "untag", "rename", "delete",
	"tag-query", "untag-query", "delete-query",
}

var commands = map[string]command{
	"check":  {"check", "comprueba el usuario y la contraseña", runCheck},
	"put":    {"put <archivo> [-tags a,b] [-name nombre]", "sube un archivo y muestra su ID", runPut},
	"get":    {"get <id> [-o destino]", "descarga un archivo (-o - lo escribe en la salida)", runGet},
	"list":   {"list", "muestra todos tus archivos", runList},
	"query":  {"query <consulta>", "muestra los archivos que cumplen la consulta", runQuery},
	"tag":    {"tag <id> <etiqueta>...", "agrega etiquetas a un archivo", runTags("tag", (*client.Client).AddTags)},
	"untag":  {"untag <id> <etiqueta>...", "quita etiquetas de un archivo", runTags("untag", (*client.Client).RemoveTags)},
	"rename": {"rename <id> <nombre>", "cambia el nombre de un archivo", runRename},
	"delete": {"delete <id>", "elimina un archivo", runDelete},
	"tag-query": {"tag-query <consulta> <etiqueta>...", "agrega etiquetas a los que cumplen la consulta",
		runTagsByQuery("tag-query", (*client.Client).AddTagsByQuery)},
	"untag-query": {"untag-query <consulta> <etiqueta>...", "quita etiquetas a los que cumplen la consulta",
		runTagsByQuery("untag-query", (*client.Client).RemoveTagsByQuery)},
	"delete-query": {"delete-query <consulta>", "elimina los archivos que cumplen la consulta", runDeleteByQuery},
}

// Los comandos que cambian algo aceptan -request-id además de sus opciones.
// Ver changeFlags.

func runCheck(ctx context.Context, c *client.Client, args []string, out io.Writer) error {
	if _, err := parse(newFlags("check"), args, 0, 0); err != nil {
		return err
	}
	user, err := c.Check(ctx)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "usuario y contraseña correctos: %s\n", user)
	return nil
}

func runPut(ctx context.Context, c *client.Client, args []string, out io.Writer) error {
	flags, requestID := changeFlags("put")
	tags := flags.String("tags", "", "etiquetas separadas por comas")
	name := flags.String("name", "", "nombre en el sistema (si no, el del archivo)")
	positional, err := parse(flags, args, 1, 1)
	if err != nil {
		return err
	}
	path := positional[0]
	content, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("no se pudo leer %s: %w", path, err)
	}
	if *name == "" {
		*name = filepath.Base(path)
	}
	fileID, err := c.Put(requestID(ctx), *name, splitTags([]string{*tags}), content)
	if err != nil {
		return err
	}
	fmt.Fprintln(out, fileID)
	return nil
}

func runGet(ctx context.Context, c *client.Client, args []string, out io.Writer) error {
	flags := newFlags("get")
	destination := flags.String("o", "", "dónde guardarlo; - para escribirlo en la salida (si no, con su nombre)")
	positional, err := parse(flags, args, 1, 1)
	if err != nil {
		return err
	}
	file, err := c.Get(ctx, positional[0])
	if err != nil {
		return err
	}
	if *destination == "-" {
		_, err := out.Write(file.Content)
		return err
	}
	path := *destination
	if path == "" {
		// Solo el último trozo del nombre: un nombre como "../../x" no debe
		// poder escribir fuera de la carpeta actual.
		path = filepath.Base(file.Name)
		if path == "." || path == ".." || path == string(filepath.Separator) {
			return usageErrorf("el archivo se llama %q: elige dónde guardarlo con -o", file.Name)
		}
	}
	if err := writeNew(path, file.Content); err != nil {
		return err
	}
	fmt.Fprintf(out, "guardado en %s (%d bytes, versión %d, etiquetas: %s)\n",
		path, len(file.Content), file.Version, strings.Join(file.Tags, ","))
	return nil
}

// writeNew crea path con data, pero nunca pisa un archivo que ya existe.
func writeNew(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if errors.Is(err, os.ErrExist) {
		return usageErrorf("%s ya existe: elige otro destino con -o", path)
	}
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

func runList(ctx context.Context, c *client.Client, args []string, out io.Writer) error {
	if _, err := parse(newFlags("list"), args, 0, 0); err != nil {
		return err
	}
	files, err := c.List(ctx)
	if err != nil {
		return err
	}
	printFiles(out, files, "no tienes archivos")
	return nil
}

func runQuery(ctx context.Context, c *client.Client, args []string, out io.Writer) error {
	positional, err := parse(newFlags("query"), args, 1, -1)
	if err != nil {
		return err
	}
	// Las palabras se unen: tagfs query playa AND NOT 2025 funciona sin comillas.
	files, err := c.Query(ctx, strings.Join(positional, " "))
	if err != nil {
		return err
	}
	printFiles(out, files, "ningún archivo cumple la consulta")
	return nil
}

func runTags(name string, change func(*client.Client, context.Context, string, []string) (int, error)) func(context.Context, *client.Client, []string, io.Writer) error {
	return func(ctx context.Context, c *client.Client, args []string, out io.Writer) error {
		flags, requestID := changeFlags(name)
		positional, err := parse(flags, args, 2, -1)
		if err != nil {
			return err
		}
		version, err := change(c, requestID(ctx), positional[0], splitTags(positional[1:]))
		if err != nil {
			return err
		}
		fmt.Fprintf(out, "%s ahora tiene la versión %d\n", positional[0], version)
		return nil
	}
}

func runRename(ctx context.Context, c *client.Client, args []string, out io.Writer) error {
	flags, requestID := changeFlags("rename")
	positional, err := parse(flags, args, 2, 2)
	if err != nil {
		return err
	}
	version, err := c.Rename(requestID(ctx), positional[0], positional[1])
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "%s ahora se llama %s (versión %d)\n", positional[0], positional[1], version)
	return nil
}

func runDelete(ctx context.Context, c *client.Client, args []string, out io.Writer) error {
	flags, requestID := changeFlags("delete")
	positional, err := parse(flags, args, 1, 1)
	if err != nil {
		return err
	}
	version, err := c.Delete(requestID(ctx), positional[0])
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "%s eliminado (versión %d)\n", positional[0], version)
	return nil
}

func runTagsByQuery(name string, change func(*client.Client, context.Context, string, []string) (map[string]int, error)) func(context.Context, *client.Client, []string, io.Writer) error {
	return func(ctx context.Context, c *client.Client, args []string, out io.Writer) error {
		flags, requestID := changeFlags(name)
		positional, err := parse(flags, args, 2, -1)
		if err != nil {
			return err
		}
		done, err := change(c, requestID(ctx), positional[0], splitTags(positional[1:]))
		if err != nil {
			return err
		}
		printDone(out, done)
		return nil
	}
}

func runDeleteByQuery(ctx context.Context, c *client.Client, args []string, out io.Writer) error {
	flags, requestID := changeFlags("delete-query")
	positional, err := parse(flags, args, 1, -1)
	if err != nil {
		return err
	}
	done, err := c.DeleteByQuery(requestID(ctx), strings.Join(positional, " "))
	if err != nil {
		return err
	}
	printDone(out, done)
	return nil
}

// printFiles muestra los archivos en columnas.
func printFiles(out io.Writer, files []api.FileInfo, empty string) {
	if len(files) == 0 {
		fmt.Fprintln(out, empty)
		return
	}
	table := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(table, "ID\tNOMBRE\tETIQUETAS\tVERSIÓN")
	for _, file := range files {
		fmt.Fprintf(table, "%s\t%s\t%s\t%d\n", file.FileID, file.Name, strings.Join(file.Tags, ","), file.Version)
	}
	table.Flush()
}

// printDone muestra, por cada archivo cambiado, su nueva versión.
func printDone(out io.Writer, done map[string]int) {
	if len(done) == 0 {
		fmt.Fprintln(out, "ningún archivo cumple la consulta")
		return
	}
	ids := make([]string, 0, len(done))
	for id := range done {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		fmt.Fprintf(out, "%s ahora tiene la versión %d\n", id, done[id])
	}
	fmt.Fprintf(out, "%d archivos cambiados\n", len(done))
}

// newFlags crea las opciones de un comando. Los errores no se escriben aquí:
// los muestra report, igual que los demás.
func newFlags(name string) *flag.FlagSet {
	flags := flag.NewFlagSet(name, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	return flags
}

// changeFlags crea las opciones de un comando que cambia algo: además de las
// suyas, -request-id. Devuelve una función que pone ese request_id en el
// contexto si se dio, para repetir una operación que quizá se hizo.
func changeFlags(name string) (*flag.FlagSet, func(context.Context) context.Context) {
	flags := newFlags(name)
	requestID := flags.String("request-id", "", "repite una operación que quizá se hizo")
	return flags, func(ctx context.Context) context.Context {
		given := false
		flags.Visit(func(f *flag.Flag) { given = given || f.Name == "request-id" })
		if !given {
			return ctx
		}
		return client.WithRequestID(ctx, *requestID)
	}
}
