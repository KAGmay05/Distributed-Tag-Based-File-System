package raft

import (
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func readState(t *testing.T, dir string) HardState {
	t.Helper()
	state, err := loadState(dir)
	if err != nil {
		t.Fatalf("loadState: %v", err)
	}
	return state
}

func writeState(t *testing.T, dir string, state HardState) {
	t.Helper()
	if err := saveState(dir, state); err != nil {
		t.Fatalf("saveState(%+v): %v", state, err)
	}
}

func writeRaw(t *testing.T, dir, name, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
		t.Fatalf("WriteFile(%s): %v", name, err)
	}
}

func namesIn(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

func checkNames(t *testing.T, dir string, want ...string) {
	t.Helper()
	if got := namesIn(t, dir); !slices.Equal(got, want) {
		t.Fatalf("en la carpeta hay %q, quería %q", got, want)
	}
}

func TestWithoutAStateFileTheStateIsEmpty(t *testing.T) {
	if got := readState(t, t.TempDir()); got != (HardState{}) {
		t.Fatalf("loadState() = %+v, quería el estado vacío", got)
	}
}

func TestTheSavedStateIsReadBackAndTheLastSaveWins(t *testing.T) {
	dir := t.TempDir()
	for _, state := range []HardState{
		{Term: 1, Vote: "n1"},
		{Term: 2},
		{Term: 7, Vote: `nodo "raro" ñ`},
		{Term: math.MaxUint64, Vote: "n5"},
	} {
		writeState(t, dir, state)
		if got := readState(t, dir); got != state {
			t.Fatalf("loadState() = %+v, quería %+v", got, state)
		}
	}
}

func TestTheStateFileIsOneLineOfJSON(t *testing.T) {
	dir := t.TempDir()
	for state, want := range map[HardState]string{
		{Term: 3, Vote: "n2"}: `{"term":3,"vote":"n2"}` + "\n",
		{Term: 4}:             `{"term":4}` + "\n",
		{}:                    `{"term":0}` + "\n",
	} {
		writeState(t, dir, state)
		data, err := os.ReadFile(filepath.Join(dir, stateFileName))
		if err != nil {
			t.Fatalf("ReadFile: %v", err)
		}
		if string(data) != want {
			t.Fatalf("con %+v el archivo dice %q, quería %q", state, data, want)
		}
	}
}

func identity(t *testing.T, path string) os.FileInfo {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	return info
}

func TestSavingReplacesTheWholeFileAndLeavesNoTemporary(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, stateFileName)
	writeState(t, dir, HardState{Term: 1})
	before := identity(t, path)

	writeState(t, dir, HardState{Term: 2, Vote: "n3"})
	if os.SameFile(before, identity(t, path)) {
		t.Fatalf("escribió dentro del mismo archivo en vez de cambiarlo por uno nuevo")
	}
	checkNames(t, dir, stateFileName)
}

func TestADamagedStateFileIsAnErrorAndNeverAnEmptyState(t *testing.T) {
	cases := []struct {
		name    string
		content string
	}{
		{"vacío", ""},
		{"cortado", `{"term":3,"vo`},
		{"no es JSON", "hola"},
		{"null", "null"},
		{"sin mandato", `{"vote":"n2"}`},
		{"objeto vacío", "{}"},
		{"campo desconocido", `{"term":3,"voto":"n2"}`},
		{"mandato negativo", `{"term":-1}`},
		{"mandato con decimales", `{"term":2.5}`},
		{"mandato como texto", `{"term":"3"}`},
		{"dos estados seguidos", `{"term":3}{"term":4}`},
		{"basura detrás", `{"term":3} x`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			writeRaw(t, dir, stateFileName, tc.content)
			state, err := loadState(dir)
			if err == nil {
				t.Fatalf("loadState aceptó %q y dio %+v", tc.content, state)
			}
			if !strings.Contains(err.Error(), stateFileName) {
				t.Fatalf("el error %q no dice qué archivo está dañado", err)
			}
		})
	}
}

func TestTrailingSpacesAndNewlinesAreAccepted(t *testing.T) {
	dir := t.TempDir()
	writeRaw(t, dir, stateFileName, " {\"term\":3,\"vote\":\"n2\"}\r\n\n")
	if got, want := readState(t, dir), (HardState{Term: 3, Vote: "n2"}); got != want {
		t.Fatalf("loadState() = %+v, quería %+v", got, want)
	}
}

func TestAStateFileThatCannotBeReadIsAnError(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, stateFileName), 0o755); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	if state, err := loadState(dir); err == nil {
		t.Fatalf("loadState dio %+v sin error con una carpeta en lugar del archivo", state)
	}
}

func TestIfTheFileCannotBeReplacedNoTemporaryIsLeft(t *testing.T) {
	dir := t.TempDir()
	blocker := filepath.Join(dir, stateFileName)
	if err := os.MkdirAll(filepath.Join(blocker, "dentro"), 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := saveState(dir, HardState{Term: 1}); err == nil {
		t.Fatalf("saveState no dio error aunque %s es una carpeta", stateFileName)
	}
	checkNames(t, dir, stateFileName)
}

func TestSavingIntoAMissingFolderFails(t *testing.T) {
	if err := saveState(filepath.Join(t.TempDir(), "no-existe"), HardState{Term: 1}); err == nil {
		t.Fatalf("saveState no dio error en una carpeta que no existe")
	}
}

func TestACrashInTheMiddleOfASaveLeavesTheOldStateAndATemporaryThatIsRemoved(t *testing.T) {
	dir := t.TempDir()
	writeState(t, dir, HardState{Term: 3, Vote: "n2"})
	writeRaw(t, dir, tempPrefix+"123456", `{"term":4,"vo`)
	writeRaw(t, dir, "log", "no se toca")
	writeRaw(t, dir, "x"+tempPrefix+"1", "no se toca")
	if err := os.Mkdir(filepath.Join(dir, tempPrefix+"carpeta"), 0o755); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}

	if got, want := readState(t, dir), (HardState{Term: 3, Vote: "n2"}); got != want {
		t.Fatalf("loadState() = %+v, quería %+v", got, want)
	}
	if err := removeTemps(dir); err != nil {
		t.Fatalf("removeTemps: %v", err)
	}
	checkNames(t, dir, tempPrefix+"carpeta", "log", stateFileName, "x"+tempPrefix+"1")

	writeState(t, dir, HardState{Term: 4})
	if got, want := readState(t, dir), (HardState{Term: 4}); got != want {
		t.Fatalf("loadState() = %+v, quería %+v", got, want)
	}
}
