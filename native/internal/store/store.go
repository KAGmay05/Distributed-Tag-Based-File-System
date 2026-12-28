package store

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
)

// El servidor HTTP traduce estos errores a los de api.
var (
	ErrNotFound  = errors.New("contenido no encontrado")
	ErrCorrupted = errors.New("el contenido no coincide con su hash")
	ErrBadHash   = errors.New("hash mal formado")
)

// Prefijo de los archivos a medio escribir. Un hash nunca empieza por punto.
const tempPrefix = ".tmp-"

// Store guarda cada contenido en un archivo llamado como su hash.
// Solo un proceso debe usar cada carpeta.
type Store struct {
	dir string
	mu  sync.Mutex // hace que los Put vayan de uno en uno
}

// Open crea la carpeta si hace falta y borra lo que un proceso anterior
// dejÃ³ a medio escribir.
func Open(dir string) (*Store, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	s := &Store{dir: dir}
	if err := s.removeTemps(); err != nil {
		return nil, err
	}
	return s, nil
}

// Hash da el mismo resultado que content_hash de la Fase 1.
func Hash(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// Put devuelve nil solo cuando los bytes ya estÃ¡n en el disco.
// Repetirlo no cambia nada; si la copia guardada estaba daÃ±ada, la repara.
func (s *Store) Put(hash string, data []byte) error {
	if err := checkHash(hash); err != nil {
		return err
	}
	if Hash(data) != hash {
		return ErrCorrupted
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	healthy, err := s.Has(hash)
	if err != nil {
		return err
	}
	if healthy {
		return nil
	}
	if err := s.writeTemp(hash, data); err != nil {
		return err
	}
	return syncDir(s.dir)
}

// Get nunca entrega una copia daÃ±ada: antes comprueba el hash.
func (s *Store) Get(hash string) ([]byte, error) {
	if err := checkHash(hash); err != nil {
		return nil, err
	}
	data, err := os.ReadFile(s.path(hash))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if Hash(data) != hash {
		return nil, ErrCorrupted
	}
	return data, nil
}

// Has dice si hay una copia sana. Una copia daÃ±ada cuenta como que no.
func (s *Store) Has(hash string) (bool, error) {
	_, err := s.Get(hash)
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, ErrNotFound), errors.Is(err, ErrCorrupted):
		return false, nil
	default:
		return false, err
	}
}

// List devuelve, ordenados, los hashes de todos los contenidos guardados.
//
// Solo mira los nombres de los archivos: no lee los bytes, porque con muchos
// contenidos serÃ­a muy lento. Una copia daÃ±ada aparece en la lista; se
// descubre al leerla, porque Get siempre comprueba el hash.
//
// No incluye los archivos a medio escribir ni nada cuyo nombre no sea un hash.
func (s *Store) List() ([]string, error) {
	entries, err := os.ReadDir(s.dir) // ReadDir ya los da ordenados por nombre
	if err != nil {
		return nil, err
	}
	hashes := []string{}
	for _, entry := range entries {
		if entry.Type().IsRegular() && checkHash(entry.Name()) == nil {
			hashes = append(hashes, entry.Name())
		}
	}
	return hashes, nil
}

// Delete borra un contenido y dice si estaba. Si no estaba devuelve false y
// nil: repetirlo no cambia nada, igual que Put.
//
// No decide si se debe borrar: eso lo hace la limpieza antes de llamarlo.
// Solo borra archivos normales con nombre de hash, nunca un temporal ni una
// carpeta.
func (s *Store) Delete(hash string) (bool, error) {
	if err := checkHash(hash); err != nil {
		return false, err
	}

	// El mismo candado que Put: un borrado no se mete en medio de una escritura.
	s.mu.Lock()
	defer s.mu.Unlock()

	info, err := os.Lstat(s.path(hash))
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !info.Mode().IsRegular() {
		return false, nil // no es un contenido (List tampoco lo muestra)
	}
	if err := os.Remove(s.path(hash)); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	return true, syncDir(s.dir)
}

// writeTemp escribe en un temporal y lo renombra al final, asÃ­ el archivo
// definitivo nunca existe a medias.
func (s *Store) writeTemp(hash string, data []byte) (err error) {
	tmp, err := os.CreateTemp(s.dir, tempPrefix+"*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer func() {
		if err != nil {
			tmp.Close()
			os.Remove(tmpName)
		}
	}()

	if _, err = tmp.Write(data); err != nil {
		return err
	}
	if err = tmp.Sync(); err != nil {
		return err
	}
	if err = tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, s.path(hash))
}

func (s *Store) removeTemps() error {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), tempPrefix) {
			if err := os.Remove(filepath.Join(s.dir, entry.Name())); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Store) path(hash string) string {
	return filepath.Join(s.dir, hash)
}

// checkHash impide usar "hashes" como "../otro" para salir de la carpeta.
func checkHash(hash string) error {
	if len(hash) != 64 {
		return fmt.Errorf("%w: tiene %d caracteres y debe tener 64", ErrBadHash, len(hash))
	}
	for _, c := range hash {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return fmt.Errorf("%w: contiene %q", ErrBadHash, c)
		}
	}
	return nil
}

// syncDir guarda en el disco el renombrado. Hace falta en Linux (Docker);
// Windows no lo permite ni lo necesita.
func syncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
