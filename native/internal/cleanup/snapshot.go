// Package cleanup borra de los stores lo que sobra: los contenidos que ya no
// usa nadie y las copias de más. Es la única parte del sistema que borra
// contenidos, así que ante la duda no borra.
package cleanup

import (
	"context"
	"fmt"
	"time"

	"tagfs/internal/repair"
)

// Meta es lo que la limpieza necesita del meta. meta.Client lo cumple.
type Meta interface {
	ContentInUse(ctx context.Context) ([]string, error)
}

// Snapshot es lo que la limpieza sabe del sistema en una ronda.
type Snapshot struct {
	// Holdings tiene lo que guarda cada store que contestó, por su nombre. Un
	// nodo que no contestó no aparece.
	Holdings map[string][]string
	// InUse tiene los contenidos que no se pueden borrar: los de los archivos
	// vivos y los de los put que todavía no han terminado.
	InUse map[string]bool
}

// TakeSnapshot pregunta primero a los stores qué guardan y, solo cuando han
// contestado todos, pregunta al meta qué está en uso.
//
// El orden es lo que impide borrar un put a medias. Un put hace tres cosas,
// siempre en este orden: deja un aviso en el meta, guarda los bytes en los
// stores y crea la ficha. Así que si un contenido aparece en la lista de un
// store, su aviso ya estaba en el meta antes; y como el meta se pregunta
// después, lo verá en uso (por el aviso o por la ficha).
//
// Al revés no funcionaría: un put que empezara después de preguntar al meta y
// antes de pedir las listas tendría sus bytes en un store sin estar en uso, y
// parecería basura.
//
// Si el meta no contesta, devuelve un error: sin saber qué está en uso, no se
// puede borrar nada.
func TakeSnapshot[S repair.Lister](ctx context.Context, stores map[string]S, meta Meta, timeout time.Duration) (Snapshot, error) {
	holdings := repair.ListAll(ctx, stores, timeout)

	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	hashes, err := meta.ContentInUse(ctx)
	if err != nil {
		return Snapshot{}, fmt.Errorf("el meta no dijo qué contenidos están en uso: %w", err)
	}

	inUse := make(map[string]bool, len(hashes))
	for _, h := range hashes {
		inUse[h] = true
	}
	return Snapshot{Holdings: holdings, InUse: inUse}, nil
}
