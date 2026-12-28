package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"

	"tagfs/internal/api"
	"tagfs/internal/httpjson"
)

// fakeGateway es un gateway en memoria con todas las rutas. Pide el usuario
// ana con la contraseña secreta. Las consultas son una sola etiqueta: "playa"
// encuentra los archivos que la tienen.
type fakeGateway struct {
	url string

	mu         sync.Mutex
	files      map[string]*api.FileInfo
	contents   map[string][]byte
	byRequest  map[string]string // request_id de un put → archivo creado
	requestIDs []string          // el request_id de cada cambio, en orden
	queries    []string
}

func startGateway(t *testing.T) *fakeGateway {
	t.Helper()
	g := &fakeGateway{files: map[string]*api.FileInfo{}, contents: map[string][]byte{}, byRequest: map[string]string{}}
	server := httptest.NewServer(http.HandlerFunc(g.serve))
	t.Cleanup(server.Close)
	g.url = server.URL
	return g
}

// startDown devuelve la dirección de un gateway apagado.
func startDown(t *testing.T) string {
	server := httptest.NewServer(http.NotFoundHandler())
	server.Close()
	return server.URL
}

func (g *fakeGateway) serve(w http.ResponseWriter, r *http.Request) {
	if user, password, ok := r.BasicAuth(); !ok || user != "ana" || password != "secreta" {
		httpjson.WriteError(w, api.Unauthorized, "usuario o contraseña incorrectos")
		return
	}
	var req struct {
		RequestID string   `json:"request_id"`
		FileID    string   `json:"file_id"`
		Name      string   `json:"name"`
		Tags      []string `json:"tags"`
		Content   []byte   `json:"content"`
		Query     *string  `json:"query"`
	}
	json.NewDecoder(r.Body).Decode(&req)
	g.mu.Lock()
	defer g.mu.Unlock()
	if req.RequestID != "" {
		g.requestIDs = append(g.requestIDs, req.RequestID)
	}
	if req.Query != nil {
		g.queries = append(g.queries, *req.Query)
	}

	file := g.files[req.FileID]
	needsFile := r.URL.Path == api.PathFileGet || r.URL.Path == api.PathFileAddTags ||
		r.URL.Path == api.PathFileRemoveTags || r.URL.Path == api.PathFileRename || r.URL.Path == api.PathFileDelete
	if needsFile && file == nil {
		httpjson.WriteError(w, api.FileNotFound, "no existe "+req.FileID)
		return
	}

	switch r.URL.Path {
	case api.PathAuthCheck:
		httpjson.Write(w, http.StatusOK, api.AuthCheckResponse{User: "ana"})
	case api.PathFilePut:
		fileID, seen := g.byRequest[req.RequestID]
		if !seen {
			fileID = fmt.Sprintf("f-%d", len(g.byRequest)+1)
			g.byRequest[req.RequestID] = fileID
			g.files[fileID] = &api.FileInfo{FileID: fileID, Name: req.Name, Tags: req.Tags, Version: 1}
			g.contents[fileID] = req.Content
		}
		httpjson.Write(w, http.StatusOK, api.PutResponse{FileID: fileID})
	case api.PathFileGet:
		httpjson.Write(w, http.StatusOK, api.GetResponse{Name: file.Name, Content: g.contents[file.FileID], Tags: file.Tags, Version: file.Version})
	case api.PathFileAddTags:
		file.Tags = append(file.Tags, req.Tags...)
		file.Version++
		httpjson.Write(w, http.StatusOK, api.VersionResponse{Version: file.Version})
	case api.PathFileRemoveTags:
		file.Tags = slices.DeleteFunc(file.Tags, func(tag string) bool { return slices.Contains(req.Tags, tag) })
		file.Version++
		httpjson.Write(w, http.StatusOK, api.VersionResponse{Version: file.Version})
	case api.PathFileRename:
		file.Name = req.Name
		file.Version++
		httpjson.Write(w, http.StatusOK, api.VersionResponse{Version: file.Version})
	case api.PathFileDelete:
		delete(g.files, req.FileID)
		httpjson.Write(w, http.StatusOK, api.VersionResponse{Version: file.Version + 1})
	case api.PathFileQuery, api.PathFileList:
		if req.Query != nil && strings.Contains(*req.Query, "((") {
			httpjson.WriteError(w, api.InvalidQuery, "paréntesis sin cerrar")
			return
		}
		httpjson.Write(w, http.StatusOK, api.FileInfosResponse{Files: g.matching(req.Query)})
	case api.PathFileAddTagsByQuery, api.PathFileDeleteByQuery:
		done := map[string]int{}
		for _, info := range g.matching(req.Query) {
			file := g.files[info.FileID]
			file.Version++
			if r.URL.Path == api.PathFileAddTagsByQuery {
				file.Tags = append(file.Tags, req.Tags...)
			} else {
				delete(g.files, file.FileID)
			}
			done[file.FileID] = file.Version
		}
		httpjson.Write(w, http.StatusOK, api.BulkResponse{Done: done})
	default:
		httpjson.WriteError(w, api.InvalidRequest, "ruta desconocida "+r.URL.Path)
	}
}

// matching devuelve, ordenados por ID, los archivos con la etiqueta de la
// consulta, o todos si no hay consulta.
func (g *fakeGateway) matching(query *string) []api.FileInfo {
	var found []api.FileInfo
	for _, file := range g.files {
		if query == nil || slices.Contains(file.Tags, *query) {
			found = append(found, *file)
		}
	}
	sort.Slice(found, func(i, j int) bool { return found[i].FileID < found[j].FileID })
	return found
}

func (g *fakeGateway) lastRequestID() string {
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.requestIDs) == 0 {
		return ""
	}
	return g.requestIDs[len(g.requestIDs)-1]
}

// result es lo que dejó una ejecución de tagfs.
type result struct {
	code        int
	out, errOut string
}

// tagfs ejecuta el programa como si se escribiera en la terminal. env son las
// variables de entorno; stdin, lo que se escribe (por ejemplo, la contraseña
// en una sesión).
func tagfs(t *testing.T, env map[string]string, stdin string, args ...string) result {
	t.Helper()
	var out, errOut bytes.Buffer
	app := &cli{
		in:     bufio.NewReader(strings.NewReader(stdin)),
		out:    &out,
		errOut: &errOut,
		getenv: func(name string) string { return env[name] },
		hidden: func() ([]byte, error) { return nil, errors.New("no hay terminal en las pruebas") },
	}
	code := app.run(context.Background(), args)
	return result{code: code, out: out.String(), errOut: errOut.String()}
}

// loggedIn son las variables de entorno de ana con su contraseña.
func loggedIn(gateways ...string) map[string]string {
	return map[string]string{
		"TAGFS_GATEWAYS": strings.Join(gateways, ","),
		"TAGFS_USER":     "ana",
		"TAGFS_PASSWORD": "secreta",
	}
}

func writeTemp(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func expect(t *testing.T, r result, code int, outHas, errHas string) {
	t.Helper()
	if r.code != code || !strings.Contains(r.out, outHas) || !strings.Contains(r.errOut, errHas) {
		t.Fatalf("código %d (se esperaba %d)\nsalida:\n%s\nerrores:\n%s\nse esperaba en la salida %q y en los errores %q",
			r.code, code, r.out, r.errOut, outHas, errHas)
	}
}

// --- Comandos sueltos -------------------------------------------------------

func TestPutThenGetGivesBackTheSameBytes(t *testing.T) {
	g := startGateway(t)
	env := loggedIn(g.url)
	source := writeTemp(t, "foto.jpg", "bytes de la foto")

	put := tagfs(t, env, "", "put", source, "-tags", "playa,2026") // la opción va después del archivo
	expect(t, put, exitOK, "f-1", "")

	target := filepath.Join(t.TempDir(), "copia.jpg")
	get := tagfs(t, env, "", "get", "f-1", "-o", target)
	expect(t, get, exitOK, "guardado en "+target, "")
	if data, _ := os.ReadFile(target); string(data) != "bytes de la foto" {
		t.Fatalf("se descargó %q", data)
	}
	if !strings.Contains(get.out, "playa,2026") {
		t.Errorf("get no mostró las etiquetas: %s", get.out)
	}
}

func TestGetWithoutDestinationUsesOnlyTheLastPartOfTheName(t *testing.T) {
	g := startGateway(t)
	env := loggedIn(g.url)
	tagfs(t, env, "", "put", writeTemp(t, "x.txt", "hola"), "-name", "../../fuera.txt")
	t.Chdir(t.TempDir())

	expect(t, tagfs(t, env, "", "get", "f-1"), exitOK, "guardado en fuera.txt", "")
	if _, err := os.Stat("fuera.txt"); err != nil {
		t.Fatalf("no se guardó en la carpeta actual: %v", err)
	}
	// La segunda vez ya existe: no se pisa.
	expect(t, tagfs(t, env, "", "get", "f-1"), exitUsage, "", "ya existe")
}

func TestGetToTheOutput(t *testing.T) {
	g := startGateway(t)
	env := loggedIn(g.url)
	tagfs(t, env, "", "put", writeTemp(t, "a.txt", "contenido"))

	expect(t, tagfs(t, env, "", "get", "f-1", "-o", "-"), exitOK, "contenido", "")
}

func TestListQueryAndChanges(t *testing.T) {
	g := startGateway(t)
	env := loggedIn(g.url)
	tagfs(t, env, "", "put", writeTemp(t, "a.jpg", "1"), "-tags", "playa")
	tagfs(t, env, "", "put", writeTemp(t, "b.jpg", "2"))

	expect(t, tagfs(t, env, "", "list"), exitOK, "a.jpg", "")
	expect(t, tagfs(t, env, "", "tag", "f-2", "playa", "2026"), exitOK, "f-2 ahora tiene la versión 2", "")
	expect(t, tagfs(t, env, "", "untag", "f-2", "2026"), exitOK, "versión 3", "")
	expect(t, tagfs(t, env, "", "rename", "f-2", "c.jpg"), exitOK, "f-2 ahora se llama c.jpg", "")
	query := tagfs(t, env, "", "query", "playa")
	expect(t, query, exitOK, "c.jpg", "")
	expect(t, tagfs(t, env, "", "tag-query", "playa", "vacaciones"), exitOK, "2 archivos cambiados", "")
	expect(t, tagfs(t, env, "", "delete", "f-1"), exitOK, "f-1 eliminado", "")
	expect(t, tagfs(t, env, "", "delete-query", "playa"), exitOK, "1 archivos cambiados", "")
	expect(t, tagfs(t, env, "", "list"), exitOK, "no tienes archivos", "")
}

func TestQueryJoinsItsWordsSoQuotesAreNotNeeded(t *testing.T) {
	g := startGateway(t)

	tagfs(t, loggedIn(g.url), "", "query", "playa", "AND", "NOT", "2025")

	if len(g.queries) != 1 || g.queries[0] != "playa AND NOT 2025" {
		t.Fatalf("consultas enviadas: %q", g.queries)
	}
}

func TestListSendsNoQuery(t *testing.T) {
	g := startGateway(t)

	tagfs(t, loggedIn(g.url), "", "list")

	if len(g.queries) != 0 {
		t.Fatalf("list envió las consultas %q; no debía enviar ninguna", g.queries)
	}
}

func TestThePasswordIsNeverAnOption(t *testing.T) {
	g := startGateway(t)
	env := map[string]string{"TAGFS_GATEWAYS": g.url}

	expect(t, tagfs(t, env, "", "-user", "ana", "-password", "secreta", "check"), exitUsage, "", "password")
}

func TestWithoutTAGFS_PASSWORDACommandFails(t *testing.T) {
	g := startGateway(t)
	env := map[string]string{"TAGFS_GATEWAYS": g.url, "TAGFS_USER": "ana"}

	expect(t, tagfs(t, env, "secreta\n", "check"), exitUsage, "", "TAGFS_PASSWORD")
}

func TestTheUserCanComeFromTheOption(t *testing.T) {
	g := startGateway(t)
	env := map[string]string{"TAGFS_GATEWAYS": g.url, "TAGFS_PASSWORD": "secreta"}

	expect(t, tagfs(t, env, "", "-user", "ana", "check"), exitOK, "ana", "")
	expect(t, tagfs(t, env, "", "check"), exitUsage, "", "falta el usuario")
}

func TestAWrongPasswordIsReported(t *testing.T) {
	g := startGateway(t)
	env := loggedIn(g.url)
	env["TAGFS_PASSWORD"] = "otra"

	expect(t, tagfs(t, env, "", "check"), exitFailed, "", "Usuario o contraseña incorrectos")
}

func TestTheCommandUsesTheNextGatewayWhenOneIsDown(t *testing.T) {
	g := startGateway(t)

	expect(t, tagfs(t, loggedIn(startDown(t), g.url), "", "check"), exitOK, "ana", "")
}

func TestAChangeThatMaybeWasDoneTellsHowToRepeatIt(t *testing.T) {
	env := loggedIn(startDown(t))

	r := tagfs(t, env, "", "tag", "f-1", "playa")

	expect(t, r, exitUnavailable, "", "-request-id ")
	if strings.Contains(r.errOut, "-request-id \n") {
		t.Fatalf("el mensaje no dice qué request_id usar:\n%s", r.errOut)
	}
}

func TestRepeatingWithRequestIDSendsThatID(t *testing.T) {
	g := startGateway(t)
	env := loggedIn(g.url)
	source := writeTemp(t, "a.txt", "hola")

	first := tagfs(t, env, "", "put", source, "-request-id", "r-1")
	again := tagfs(t, env, "", "put", "-request-id", "r-1", source)

	expect(t, first, exitOK, "f-1", "")
	expect(t, again, exitOK, "f-1", "") // el mismo archivo, no uno nuevo
	if g.lastRequestID() != "r-1" {
		t.Fatalf("request_id enviado: %q", g.lastRequestID())
	}
}

func TestAnEmptyRequestIDIsRejected(t *testing.T) {
	g := startGateway(t)

	expect(t, tagfs(t, loggedIn(g.url), "", "delete", "f-1", "-request-id", ""), exitUsage, "", "request_id")
}

func TestErrorsOfTheSystemAreExplained(t *testing.T) {
	g := startGateway(t)
	env := loggedIn(g.url)

	expect(t, tagfs(t, env, "", "get", "f-9"), exitFailed, "", "No existe ese archivo")
	expect(t, tagfs(t, env, "", "query", "(("), exitFailed, "", "Consulta no válida")
}

func TestBadlyWrittenCommands(t *testing.T) {
	g := startGateway(t)
	env := loggedIn(g.url)

	expect(t, tagfs(t, env, "", "volar"), exitUsage, "", "no existe el comando")
	expect(t, tagfs(t, env, "", "rename", "f-1"), exitUsage, "", "uso: rename <id> <nombre>")
	expect(t, tagfs(t, env, "", "untag", "f-1"), exitUsage, "", "uso: untag <id> <etiqueta>")
	expect(t, tagfs(t, env, "", "put", "a.txt", "-color", "rojo"), exitUsage, "", "-color")
	expect(t, tagfs(t, env, "", "put", filepath.Join(t.TempDir(), "no-existe.txt")), exitFailed, "", "no se pudo leer")
}

func TestHelpListsTheCommands(t *testing.T) {
	r := tagfs(t, nil, "", "help")

	expect(t, r, exitOK, "", "delete-query <consulta>")
	expect(t, r, exitOK, "", "TAGFS_PASSWORD")
}

// --- Sesión interactiva -----------------------------------------------------

func TestASessionNeedsLoginAndForgetsItAfterLogout(t *testing.T) {
	g := startGateway(t)
	env := map[string]string{"TAGFS_GATEWAYS": g.url}
	source := writeTemp(t, "foto.jpg", "hola")
	typed := strings.Join([]string{
		"list",      // sin sesión
		"login ana", // pide la contraseña
		"secreta",   //
		"put " + quote(source) + " -tags playa",
		"list",
		"logout",
		"list", // otra vez sin sesión
		"exit",
		"",
	}, "\n")

	r := tagfs(t, env, typed, "shell")

	expect(t, r, exitOK, "Sesión iniciada como ana.", "Contraseña: ")
	if strings.Count(r.errOut, "Primero inicia sesión con login.") != 2 {
		t.Errorf("se esperaba que list sin sesión fallara dos veces:\n%s", r.errOut)
	}
	expect(t, r, exitOK, "f-1", "")
	expect(t, r, exitOK, "foto.jpg", "")
	expect(t, r, exitOK, "Sesión de ana cerrada.", "")
	expect(t, r, exitOK, "ana@tagfs> ", "")
}

func TestAFailedLoginDoesNotStartTheSession(t *testing.T) {
	g := startGateway(t)
	typed := "login ana\notra\nlist\nexit\n"

	r := tagfs(t, map[string]string{"TAGFS_GATEWAYS": g.url}, typed)

	expect(t, r, exitOK, "", "Usuario o contraseña incorrectos.")
	expect(t, r, exitOK, "", "Primero inicia sesión con login.")
	if strings.Contains(r.out, "Sesión iniciada") {
		t.Fatalf("la sesión no debía iniciarse:\n%s", r.out)
	}
}

func TestLoginAsksForTheUserWhenItIsNotGiven(t *testing.T) {
	g := startGateway(t)

	r := tagfs(t, map[string]string{"TAGFS_GATEWAYS": g.url}, "login\nana\nsecreta\nexit\n")

	expect(t, r, exitOK, "Sesión iniciada como ana.", "Usuario: ")
}

func TestThePasswordIsNeverShownNorSavedToDisk(t *testing.T) {
	g := startGateway(t)
	home := t.TempDir()
	t.Chdir(home)
	typed := "login ana\nsecreta\ncheck\nlogout\nexit\n"

	r := tagfs(t, map[string]string{"TAGFS_GATEWAYS": g.url}, typed)

	if strings.Contains(r.out, "secreta") || strings.Contains(r.errOut, "secreta") {
		t.Fatalf("la contraseña apareció en pantalla:\n%s\n%s", r.out, r.errOut)
	}
	entries, _ := os.ReadDir(home)
	if len(entries) != 0 {
		t.Fatalf("la sesión creó archivos: %v", entries)
	}
}

func TestErrorsInASessionDoNotCloseIt(t *testing.T) {
	g := startGateway(t)
	typed := "login ana\nsecreta\nget f-9\nvolar\nquery \"sin cerrar\ncheck\nexit\n"

	r := tagfs(t, map[string]string{"TAGFS_GATEWAYS": g.url}, typed)

	expect(t, r, exitOK, "usuario y contraseña correctos: ana", "No existe ese archivo")
	expect(t, r, exitOK, "", "no existe el comando")
	expect(t, r, exitOK, "", "falta cerrar las comillas")
}

func TestQuotesGroupWordsInASession(t *testing.T) {
	g := startGateway(t)
	typed := "login ana\nsecreta\nquery \"playa AND NOT 2025\"\nexit\n"

	tagfs(t, map[string]string{"TAGFS_GATEWAYS": g.url}, typed)

	if len(g.queries) != 1 || g.queries[0] != "playa AND NOT 2025" {
		t.Fatalf("consultas enviadas: %q", g.queries)
	}
}

func TestTheSessionEndsWhenTheInputEnds(t *testing.T) {
	r := tagfs(t, nil, "help\n")

	expect(t, r, exitOK, "", "login [usuario]")
}

// --- Piezas sueltas ---------------------------------------------------------

func TestSplitLine(t *testing.T) {
	cases := map[string][]string{
		`put foto.jpg -tags playa`:   {"put", "foto.jpg", "-tags", "playa"},
		`query "playa AND NOT 2025"`: {"query", "playa AND NOT 2025"},
		`rename f-1 'mi foto.jpg'`:   {"rename", "f-1", "mi foto.jpg"},
		"  list  \r\n":               {"list"},
		`put "C:\Mis fotos\a.jpg"`:   {"put", `C:\Mis fotos\a.jpg`},
		`tag f-1 "dos palabras"x`:    {"tag", "f-1", "dos palabrasx"},
		`rename f-1 ""`:              {"rename", "f-1", ""},
	}
	for line, want := range cases {
		got, err := splitLine(line)
		if err != nil || !slices.Equal(got, want) {
			t.Errorf("splitLine(%q) = %q, %v; se esperaba %q", line, got, err, want)
		}
	}
	if _, err := splitLine(`query "sin cerrar`); err == nil {
		t.Error("unas comillas sin cerrar debían dar error")
	}
}

func TestSplitTags(t *testing.T) {
	got := splitTags([]string{"playa,2026", " verano ", "", "a,,b"})
	if want := []string{"playa", "2026", "verano", "a", "b"}; !slices.Equal(got, want) {
		t.Fatalf("splitTags = %q; se esperaba %q", got, want)
	}
}

// quote pone entre comillas una ruta para escribirla en la sesión.
func quote(path string) string { return `"` + path + `"` }
