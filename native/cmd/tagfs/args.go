package main

import (
	"errors"
	"flag"
	"strings"
)

// usageError es un comando mal escrito: falta un argumento, sobra otro, una
// opción no existe... Se muestra con el código de salida exitUsage.
type usageError struct {
	message string
	command string // si se sabe, el comando mal escrito, para mostrar cómo se usa
}

func (e *usageError) Error() string { return e.message }

func usageErrorf(format string, args ...any) error {
	return &usageError{message: sprintf(format, args...)}
}

// parse lee las opciones de un comando y devuelve los demás argumentos.
//
// El paquete flag deja de leer opciones en el primer argumento que no lo es;
// parse sigue, para que "put foto.jpg -tags playa" funcione igual que
// "put -tags playa foto.jpg". Después de "--" todo es argumento.
//
// Comprueba que haya entre min y max argumentos (max -1: sin límite).
func parse(flags *flag.FlagSet, args []string, min, max int) ([]string, error) {
	var positional []string
	for {
		if err := flags.Parse(args); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				err = errors.New("esta es la forma de usarlo")
			}
			return nil, &usageError{message: sprintf("%s: %v", flags.Name(), err), command: flags.Name()}
		}
		args = flags.Args()
		if len(args) == 0 {
			break
		}
		if args[0] == "--" {
			positional = append(positional, args[1:]...)
			break
		}
		positional = append(positional, args[0])
		args = args[1:]
	}
	if len(positional) < min || (max >= 0 && len(positional) > max) {
		return nil, &usageError{message: flags.Name() + ": número de argumentos incorrecto", command: flags.Name()}
	}
	return positional, nil
}

// splitTags acepta etiquetas separadas por espacios, por comas o mezcladas:
// "tag f-1 playa 2026" y "tag f-1 playa,2026" hacen lo mismo.
func splitTags(args []string) []string {
	tags := []string{}
	for _, arg := range args {
		for _, tag := range strings.Split(arg, ",") {
			if tag = strings.TrimSpace(tag); tag != "" {
				tags = append(tags, tag)
			}
		}
	}
	return tags
}

// splitLine parte una línea de la sesión en palabras. Lo que va entre
// comillas, simples o dobles, es una sola palabra:
//
//	query "playa AND NOT 2025"  →  [query, playa AND NOT 2025]
func splitLine(line string) ([]string, error) {
	var words []string
	var word strings.Builder
	inWord := false
	var quote rune
	for _, r := range line {
		switch {
		case quote != 0 && r == quote:
			quote = 0
		case quote != 0:
			word.WriteRune(r)
		case r == '"' || r == '\'':
			quote, inWord = r, true
		case r == ' ' || r == '\t' || r == '\r' || r == '\n':
			if inWord {
				words = append(words, word.String())
				word.Reset()
				inWord = false
			}
		default:
			word.WriteRune(r)
			inWord = true
		}
	}
	if quote != 0 {
		return nil, usageErrorf("falta cerrar las comillas %c", quote)
	}
	if inWord {
		words = append(words, word.String())
	}
	return words, nil
}
