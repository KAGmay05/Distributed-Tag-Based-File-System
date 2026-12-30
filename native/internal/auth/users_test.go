package auth

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func newEntry(t *testing.T, name, password string) Entry {
	t.Helper()
	entry, err := NewEntry(name, password)
	if err != nil {
		t.Fatalf("NewEntry(%q): %v", name, err)
	}
	return entry
}

func writeFile(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "users.json")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func loadEntries(t *testing.T, entries ...Entry) *Users {
	t.Helper()
	content, err := json.Marshal(entries)
	if err != nil {
		t.Fatal(err)
	}
	users, err := Load(writeFile(t, string(content)))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	return users
}

func TestOnlyTheRightPasswordOfAUserIsAccepted(t *testing.T) {
	users := loadEntries(t, newEntry(t, "ana", "una"), newEntry(t, "bea", "otra: con ñ"))

	for _, c := range []struct {
		name, password string
		want           bool
	}{
		{"ana", "una", true},
		{"bea", "otra: con ñ", true},
		{"ana", "otra: con ñ", false},
		{"bea", "una", false},
		{"ana", "Una", false},
		{"ana", "", false},
		{"Ana", "una", false},
		{"eva", "una", false},
		{"eva", "", false},
		{"", "", false},
	} {
		if got := users.Check(c.name, c.password); got != c.want {
			t.Errorf("Check(%q, %q) = %v, se esperaba %v", c.name, c.password, got, c.want)
		}
	}
}

func TestTheRightPasswordIsHashedOnlyOnce(t *testing.T) {
	users := loadEntries(t, newEntry(t, "ana", "una"))
	if !users.Check("ana", "una") {
		t.Fatal("la contraseña buena no se aceptó")
	}

	// Sin el hash del archivo, la segunda vez solo puede contestar la caché.
	delete(users.secrets, "ana")
	if !users.Check("ana", "una") {
		t.Error("la segunda comprobación volvió a calcular el hash")
	}
	if users.Check("ana", "mala") {
		t.Error("la caché aceptó otra contraseña")
	}
}

func TestAWrongPasswordIsNotKept(t *testing.T) {
	users := loadEntries(t, newEntry(t, "ana", "una"))
	users.Check("ana", "mala")
	users.Check("eva", "mala")

	if len(users.checked) != 0 {
		t.Errorf("la caché guardó %d contraseñas malas", len(users.checked))
	}
	if users.Check("ana", "mala") {
		t.Error("la contraseña mala se aceptó al repetirla")
	}
}

func TestAnUnknownUserTakesAsLongAsAWrongPassword(t *testing.T) {
	users := loadEntries(t, newEntry(t, "ana", "una"))
	fastest := func(name string) time.Duration {
		best := time.Hour
		for range 3 {
			start := time.Now()
			users.Check(name, "mala")
			best = min(best, time.Since(start))
		}
		return best
	}

	if known, unknown := fastest("ana"), fastest("eva"); unknown < known/4 {
		t.Errorf("un usuario que no existe se rechaza en %v y una contraseña mala en %v: se nota quién existe", unknown, known)
	}
}

func TestManyChecksAtOnce(t *testing.T) {
	users := loadEntries(t, newEntry(t, "ana", "una"), newEntry(t, "bea", "otra"))

	var wg sync.WaitGroup
	for i := range 40 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			name, password, want := "ana", "una", true
			switch i % 4 {
			case 1:
				name, password = "bea", "otra"
			case 2:
				password, want = "otra", false
			}
			if got := users.Check(name, password); got != want {
				t.Errorf("Check(%q, %q) = %v, se esperaba %v", name, password, got, want)
			}
		}()
	}
	wg.Wait()
}

// El valor esperado se calculó con hashlib.pbkdf2_hmac de Python. Si cambian el
// algoritmo o las vueltas, los users.json que ya existen dejan de servir.
func TestTheHashIsThePBKDF2OfTheStandard(t *testing.T) {
	salt, err := hex.DecodeString("000102030405060708090a0b0c0d0e0f")
	if err != nil {
		t.Fatal(err)
	}
	hash, err := hashPassword("contraseña", salt)
	if err != nil {
		t.Fatal(err)
	}
	const want = "75d7c2c625458dedb061f65486c8cd3d487bc9fa560fe98202dea023b71be496"
	if got := hex.EncodeToString(hash); got != want {
		t.Errorf("hash = %s, se esperaba %s", got, want)
	}
}

func TestTheSamePasswordGivesDifferentEntries(t *testing.T) {
	a, b := newEntry(t, "ana", "una"), newEntry(t, "ana", "una")
	if a.Salt == b.Salt || a.Hash == b.Hash {
		t.Errorf("las dos entradas se parecen: %+v y %+v", a, b)
	}
}

func TestNewEntryRejectsWhatCouldNeverLogIn(t *testing.T) {
	for _, c := range []struct{ name, password string }{{"", "una"}, {"a:b", "una"}, {"ana", ""}} {
		if entry, err := NewEntry(c.name, c.password); err == nil {
			t.Errorf("NewEntry(%q, %q) = %+v, se esperaba un error", c.name, c.password, entry)
		}
	}
}

func TestLoadRejectsABadFileAndSaysWhy(t *testing.T) {
	salt, hash := strings.Repeat("0a", saltBytes), strings.Repeat("0b", 32)
	user := func(name, salt, hash string) string {
		return fmt.Sprintf(`{"name":%q,"salt":%q,"hash":%q}`, name, salt, hash)
	}
	good := user("ana", salt, hash)

	if _, err := Load(writeFile(t, "["+good+"]")); err != nil {
		t.Fatalf("el archivo correcto no se aceptó: %v", err)
	}
	for _, c := range []struct{ content, reason string }{
		{"", "lista de usuarios"},
		{good, "lista de usuarios"},
		{"[" + good + "] algo", "lista de usuarios"},
		{"[]", "ningún usuario"},
		{"null", "ningún usuario"},
		{"[" + good + "," + good + "]", `"ana" está repetido`},
		{"[" + good + "," + user("", salt, hash) + "]", "usuario 2"},
		{"[" + user("a:b", salt, hash) + "]", "dos puntos"},
		{"[" + user("ana", "zz", hash) + "]", `de "ana" no son válidos`},
		{"[" + user("ana", "", hash) + "]", `de "ana" no son válidos`},
		{"[" + user("ana", salt, "") + "]", `de "ana" no son válidos`},
		{"[" + user("ana", salt, hash[2:]) + "]", `de "ana" no son válidos`},
		{"[" + user("ana", salt+"zz", hash) + "]", `de "ana" no son válidos`},
		{"[" + user("ana", salt, hash+"zz") + "]", `de "ana" no son válidos`},
	} {
		_, err := Load(writeFile(t, c.content))
		if err == nil || !strings.Contains(err.Error(), c.reason) {
			t.Errorf("Load de %s: %v, se esperaba un error con %q", c.content, err, c.reason)
		}
	}

	if _, err := Load(filepath.Join(t.TempDir(), "no-existe.json")); err == nil {
		t.Error("Load de un archivo que no existe no dio error")
	}
}

func TestTheUsersOfTheContractTestsCanLogIn(t *testing.T) {
	users, err := Load("../../../tests/native/users.json")
	if err != nil {
		t.Fatal(err)
	}
	if len(users.secrets) != 40 {
		t.Errorf("hay %d usuarios, se esperaban 40", len(users.secrets))
	}
	for _, name := range []string{"test01", "test40"} {
		if !users.Check(name, "test") {
			t.Errorf("%s no puede entrar con la contraseña test", name)
		}
	}
}
