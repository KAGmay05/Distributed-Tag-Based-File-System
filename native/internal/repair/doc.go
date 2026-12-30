// Package repair vuelve a copiar los contenidos a los que les faltan copias:
// por ejemplo, porque un nodo murió o volvió con el disco vacío.
//
// Trabaja en dos partes. Plan compara dónde está cada contenido con dónde
// debería estar según el anillo, y dice qué copias faltan; no usa la red ni el
// disco. Después, otra parte hace esas copias.
//
// Solo añade copias, nunca las borra: las que sobran las quita la limpieza.
package repair
