package auth

import (
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
)

const (
	iterations = 600_000
	saltBytes  = 16
)

type Entry struct {
	Name string `json:"name"`
	Salt string `json:"salt"`
	Hash string `json:"hash"`
}

type secret struct {
	salt []byte
	hash []byte
}

type Users struct {
	secrets map[string]secret

	mu      sync.Mutex
	checked map[string][sha256.Size]byte
}

func NewEntry(name, password string) (Entry, error) {
	if err := checkName(name); err != nil {
		return Entry{}, err
	}
	if password == "" {
		return Entry{}, errors.New("falta la contraseña")
	}
	salt := make([]byte, saltBytes)
	rand.Read(salt)
	hash, err := hashPassword(password, salt)
	if err != nil {
		return Entry{}, err
	}
	return Entry{Name: name, Salt: hex.EncodeToString(salt), Hash: hex.EncodeToString(hash)}, nil
}

func Load(path string) (*Users, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("no se pudo leer el archivo de usuarios: %w", err)
	}
	var entries []Entry
	if err := json.Unmarshal(data, &entries); err != nil {
		return nil, fmt.Errorf("%s no es una lista de usuarios: %w", path, err)
	}
	if len(entries) == 0 {
		return nil, fmt.Errorf("%s no tiene ningún usuario", path)
	}
	secrets := make(map[string]secret, len(entries))
	for i, entry := range entries {
		if err := checkName(entry.Name); err != nil {
			return nil, fmt.Errorf("%s, usuario %d: %w", path, i+1, err)
		}
		if _, repeated := secrets[entry.Name]; repeated {
			return nil, fmt.Errorf("%s: el usuario %q está repetido", path, entry.Name)
		}
		salt, saltErr := hex.DecodeString(entry.Salt)
		hash, hashErr := hex.DecodeString(entry.Hash)
		if saltErr != nil || hashErr != nil || len(salt) != saltBytes || len(hash) != sha256.Size {
			return nil, fmt.Errorf("%s: la sal o el hash de %q no son válidos", path, entry.Name)
		}
		secrets[entry.Name] = secret{salt: salt, hash: hash}
	}
	return &Users{secrets: secrets, checked: make(map[string][sha256.Size]byte)}, nil
}

func (u *Users) Check(name, password string) bool {
	digest := sha256.Sum256([]byte(password))
	if u.alreadyChecked(name, digest) {
		return true
	}
	known := u.secrets[name]
	hash, err := hashPassword(password, known.salt)
	if err != nil || subtle.ConstantTimeCompare(hash, known.hash) != 1 {
		return false
	}
	u.mu.Lock()
	u.checked[name] = digest
	u.mu.Unlock()
	return true
}

func (u *Users) alreadyChecked(name string, digest [sha256.Size]byte) bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	saved, ok := u.checked[name]
	return ok && subtle.ConstantTimeCompare(saved[:], digest[:]) == 1
}

func hashPassword(password string, salt []byte) ([]byte, error) {
	return pbkdf2.Key(sha256.New, password, salt, iterations, sha256.Size)
}

func checkName(name string) error {
	if name == "" {
		return errors.New("falta el nombre del usuario")
	}
	if strings.Contains(name, ":") {
		return fmt.Errorf("el nombre %q no puede llevar dos puntos", name)
	}
	return nil
}
