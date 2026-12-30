package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"

	"tagfs/internal/auth"
)

func main() {
	user := flag.String("user", "", "nombre del usuario")
	flag.Parse()

	entry, err := auth.NewEntry(*user, os.Getenv("TAGFS_PASSWORD"))
	if err != nil {
		fmt.Fprintln(os.Stderr, "hashpass:", err)
		fmt.Fprintln(os.Stderr, "uso: TAGFS_PASSWORD=... hashpass -user nombre")
		os.Exit(1)
	}
	line, err := json.Marshal(entry)
	if err != nil {
		fmt.Fprintln(os.Stderr, "hashpass:", err)
		os.Exit(1)
	}
	fmt.Println(string(line))
}
