package gateway

import (
	"encoding/json"
	"io"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"tagfs/internal/api"
)

// metadataRequests es una petición correcta para cada ruta de metadatos. En el
// cuerpo, todas dicen que son de testUser.
func metadataRequests(fileID string) map[string]any {
	mar := []string{"mar"}
	return map[string]any{
		api.PathFileAddTags:           api.TagsRequest{User: testUser, FileID: fileID, Tags: mar},
		api.PathFileRemoveTags:        api.TagsRequest{User: testUser, FileID: fileID, Tags: mar},
		api.PathFileRename:            api.RenameRequest{User: testUser, FileID: fileID, Name: "otro.jpg"},
		api.PathFileDelete:            api.DeleteRequest{User: testUser, FileID: fileID},
		api.PathFileQuery:             api.QueryRequest{User: testUser, Query: "playa"},
		api.PathFileList:              api.ListRequest{User: testUser},
		api.PathFileDeleteByQuery:     api.DeleteByQueryRequest{User: testUser, Query: "playa"},
		api.PathFileAddTagsByQuery:    api.TagsByQueryRequest{User: testUser, Query: "playa", Tags: mar},
		api.PathFileRemoveTagsByQuery: api.TagsByQueryRequest{User: testUser, Query: "playa", Tags: mar},
	}
}

func (s *system) raw(t *testing.T, client *http.Client, path, body string) (int, string) {
	t.Helper()
	resp, err := client.Post(s.url+path, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	answer, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, strings.TrimSpace(string(answer))
}

func (s *system) wantVersion(t *testing.T, path string, req any, want int) {
	t.Helper()
	var resp api.VersionResponse
	if err := s.callAs(testUser, path, req, &resp); err != nil || resp.Version != want {
		t.Fatalf("%s = versión %d, %v; quería la %d", path, resp.Version, err, want)
	}
}

func (s *system) wantBulk(t *testing.T, path string, req any, want map[string]int) {
	t.Helper()
	var resp api.BulkResponse
	if err := s.callAs(testUser, path, req, &resp); err != nil || !reflect.DeepEqual(resp.Done, want) {
		t.Fatalf("%s = %v, %v; quería %v", path, resp.Done, err, want)
	}
}

func (s *system) wantFiles(t *testing.T, path string, req any, want ...api.FileInfo) {
	t.Helper()
	slices.SortFunc(want, func(a, b api.FileInfo) int { return strings.Compare(a.FileID, b.FileID) })
	var resp api.FileInfosResponse
	if err := s.callAs(testUser, path, req, &resp); err != nil || !slices.EqualFunc(resp.Files, want, func(a, b api.FileInfo) bool {
		return reflect.DeepEqual(a, b)
	}) {
		t.Fatalf("%s = %+v, %v; quería %+v", path, resp.Files, err, want)
	}
}

func TestChangesOfAFile(t *testing.T) {
	s := start(t)
	id := s.mustPut(t, photo("r1"))

	s.wantVersion(t, api.PathFileAddTags, api.TagsRequest{FileID: id, Tags: []string{"Mar", "sol"}}, 2)
	s.wantVersion(t, api.PathFileRemoveTags, api.TagsRequest{FileID: id, Tags: []string{"playa"}}, 3)
	s.wantVersion(t, api.PathFileRename, api.RenameRequest{FileID: id, Name: "verano.jpg"}, 4)

	got, err := s.get(api.GetRequest{FileID: id})
	want := api.GetResponse{Name: "verano.jpg", Content: []byte("hola"), Tags: []string{"mar", "sol"}, Version: 4}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("get = %+v, %v; quería %+v", got, err, want)
	}

	s.wantVersion(t, api.PathFileDelete, api.DeleteRequest{FileID: id}, 5)
	_, err = s.get(api.GetRequest{FileID: id})
	wantName(t, err, api.FileNotFound)
	s.wantFiles(t, api.PathFileList, api.ListRequest{})
}

func TestQueryAndListDescribeTheFiles(t *testing.T) {
	s := start(t)
	photoID := s.mustPut(t, photo("r1"))
	textID := s.mustPut(t, api.PutRequest{RequestID: "r2", Name: "a.txt", Tags: []string{"doc", "playa"}, Content: []byte("x")})
	photoInfo := api.FileInfo{FileID: photoID, Name: "foto.jpg", Tags: []string{"playa"}, Version: 1}
	textInfo := api.FileInfo{FileID: textID, Name: "a.txt", Tags: []string{"doc", "playa"}, Version: 1}

	s.wantFiles(t, api.PathFileList, api.ListRequest{}, photoInfo, textInfo)
	s.wantFiles(t, api.PathFileQuery, api.QueryRequest{Query: "playa"}, photoInfo, textInfo)
	s.wantFiles(t, api.PathFileQuery, api.QueryRequest{Query: "playa AND NOT doc"}, photoInfo)
	query, empty := "doc", ""
	s.wantFiles(t, api.PathFileList, api.ListRequest{Query: &query}, textInfo)

	err := s.callAs(testUser, api.PathFileList, api.ListRequest{Query: &empty}, &api.FileInfosResponse{})
	wantName(t, err, api.InvalidQuery)
}

func TestClientsDoNotSeeTheHashOfTheContent(t *testing.T) {
	s := start(t)
	s.mustPut(t, photo("r1"))
	for path, body := range map[string]string{api.PathFileList: `{}`, api.PathFileQuery: `{"query":"playa"}`} {
		status, answer := s.raw(t, clientOf(testUser), path, body)
		if status != http.StatusOK || !strings.Contains(answer, "foto.jpg") || strings.Contains(answer, "hash") {
			t.Errorf("%s: %d %s", path, status, answer)
		}
	}
}

func TestChangesByQuery(t *testing.T) {
	s := start(t)
	a, b := s.mustPut(t, photo("r1")), s.mustPut(t, photo("r2"))
	s.wantVersion(t, api.PathFileAddTags, api.TagsRequest{FileID: b, Tags: []string{"mar"}}, 2)

	s.wantBulk(t, api.PathFileAddTagsByQuery,
		api.TagsByQueryRequest{Query: "playa", Tags: []string{"mar"}}, map[string]int{a: 2, b: 2})
	s.wantBulk(t, api.PathFileRemoveTagsByQuery,
		api.TagsByQueryRequest{Query: "mar", Tags: []string{"playa"}}, map[string]int{a: 3, b: 3})
	s.wantFiles(t, api.PathFileQuery, api.QueryRequest{Query: "playa"})
	s.wantBulk(t, api.PathFileDeleteByQuery,
		api.DeleteByQueryRequest{Query: "mar"}, map[string]int{a: 4, b: 4})
	s.wantFiles(t, api.PathFileList, api.ListRequest{})
}

func TestWithoutFilesTheAnswerIsEmptyAndNotNull(t *testing.T) {
	s := start(t)
	for _, c := range []struct{ path, body, want string }{
		{api.PathFileList, `{}`, `{"files":[]}`},
		{api.PathFileQuery, `{"query":"mar"}`, `{"files":[]}`},
		{api.PathFileDeleteByQuery, `{"query":"mar"}`, `{"done":{}}`},
		{api.PathFileAddTagsByQuery, `{"query":"mar","tags":["sol"]}`, `{"done":{}}`},
		{api.PathFileRemoveTagsByQuery, `{"query":"mar","tags":["sol"]}`, `{"done":{}}`},
	} {
		if status, answer := s.raw(t, clientOf(testUser), c.path, c.body); status != http.StatusOK || answer != c.want {
			t.Errorf("%s: %d %s, quería 200 %s", c.path, status, answer, c.want)
		}
	}
}

func TestARepeatedChangeIsNotAppliedAgain(t *testing.T) {
	s := start(t)
	id := s.mustPut(t, photo("r1"))
	add := api.TagsRequest{RequestID: "r2", FileID: id, Tags: []string{"mar"}}

	s.wantVersion(t, api.PathFileAddTags, add, 2)
	s.wantVersion(t, api.PathFileRemoveTags, api.TagsRequest{RequestID: "r3", FileID: id, Tags: []string{"mar"}}, 3)
	s.wantVersion(t, api.PathFileAddTags, add, 2)
	s.wantFiles(t, api.PathFileList, api.ListRequest{},
		api.FileInfo{FileID: id, Name: "foto.jpg", Tags: []string{"playa"}, Version: 3})
}

// Otro usuario escribe en el cuerpo que es testUser, pero cuenta con qué
// usuario entró: no ve ni cambia nada de testUser.
func TestTheUserComesFromTheLoginAndNotFromTheBody(t *testing.T) {
	s := start(t)
	id := s.mustPut(t, photo("r1"))

	for path, req := range metadataRequests(id) {
		var resp struct {
			Files []api.FileInfo `json:"files"`
			Done  map[string]int `json:"done"`
		}
		err := s.callAs(otherUser, path, req, &resp)
		switch path {
		case api.PathFileAddTags, api.PathFileRemoveTags, api.PathFileRename, api.PathFileDelete:
			wantName(t, err, api.FileNotFound)
		default:
			if err != nil || len(resp.Files) != 0 || len(resp.Done) != 0 {
				t.Errorf("%s: %+v, %v; quería una respuesta vacía", path, resp, err)
			}
		}
	}

	s.wantFiles(t, api.PathFileList, api.ListRequest{},
		api.FileInfo{FileID: id, Name: "foto.jpg", Tags: []string{"playa"}, Version: 1})
}

func TestEveryRouteNeedsALogin(t *testing.T) {
	s := start(t)
	requests := metadataRequests("f1")
	requests[api.PathFilePut] = photo("r1")
	requests[api.PathFileGet] = api.GetRequest{User: testUser, FileID: "f1"}
	requests[api.PathAuthCheck] = struct{}{}

	for path := range requests {
		status, answer := s.raw(t, http.DefaultClient, path, `{}`)
		if status != http.StatusUnauthorized || !strings.Contains(answer, api.Unauthorized) {
			t.Errorf("%s sin usuario: %d %s, quería 401 Unauthorized", path, status, answer)
		}
	}
	s.wantCalls(t)
}

func TestAuthCheckSaysWhoLoggedInWithoutAskingMeta(t *testing.T) {
	s := start(t)
	s.metaServer.Close()

	for _, user := range []string{testUser, otherUser} {
		status, answer := s.raw(t, clientOf(user), api.PathAuthCheck, "")
		if want := `{"user":"` + user + `"}`; status != http.StatusOK || answer != want {
			t.Errorf("auth/check de %s: %d %s, quería 200 %s", user, status, answer, want)
		}
	}
	s.wantCalls(t)
}

func TestMetadataRoutesPassOnTheErrors(t *testing.T) {
	s := start(t)
	id := s.mustPut(t, photo("r1"))
	bad := []string{"dos palabras"}

	for _, c := range []struct {
		path string
		req  any
		want string
	}{
		{api.PathFileAddTags, api.TagsRequest{FileID: id, Tags: bad}, api.InvalidTag},
		{api.PathFileRemoveTags, api.TagsRequest{FileID: id, Tags: bad}, api.InvalidTag},
		{api.PathFileRename, api.RenameRequest{FileID: "nada", Name: "x"}, api.FileNotFound},
		{api.PathFileDelete, api.DeleteRequest{FileID: "nada"}, api.FileNotFound},
		{api.PathFileQuery, api.QueryRequest{Query: "playa AND"}, api.InvalidQuery},
		{api.PathFileDeleteByQuery, api.DeleteByQueryRequest{Query: "NOT playa"}, api.InvalidQuery},
		{api.PathFileAddTagsByQuery, api.TagsByQueryRequest{Query: "playa", Tags: bad}, api.InvalidTag},
		{api.PathFileRemoveTagsByQuery, api.TagsByQueryRequest{Query: "("}, api.InvalidQuery},
	} {
		body, err := json.Marshal(c.req)
		if err != nil {
			t.Fatal(err)
		}
		status, answer := s.raw(t, clientOf(testUser), c.path, string(body))
		var failure api.ErrorResponse
		if err := json.Unmarshal([]byte(answer), &failure); err != nil || failure.Error != c.want || status != api.HTTPStatus(c.want) {
			t.Errorf("%s: %d %s, quería solo el error %s", c.path, status, answer, c.want)
		}
	}
}

func TestMetadataRoutesRejectABodyThatIsNotJSON(t *testing.T) {
	s := start(t)
	for path := range metadataRequests("f1") {
		status, answer := s.raw(t, clientOf(testUser), path, "esto no es json")
		if status != http.StatusBadRequest || !strings.Contains(answer, api.InvalidRequest) || strings.Count(answer, "\n") != 0 {
			t.Errorf("%s: %d %s, quería un solo 400 InvalidRequest", path, status, answer)
		}
	}
	s.wantCalls(t)
}

func TestMetadataRoutesWhenMetaDoesNotAnswer(t *testing.T) {
	gate := make(chan struct{})
	frozen := start(t, withTimeout(100*time.Millisecond))
	t.Cleanup(func() { close(gate) })
	frozen.intercept = func(http.Handler, http.ResponseWriter, *http.Request) { <-gate }
	down := start(t)
	down.metaServer.Close()

	for path, req := range metadataRequests("f1") {
		wantName(t, down.callAs(testUser, path, req, &struct{}{}), api.ServiceUnavailable)

		begin := time.Now()
		wantName(t, frozen.callAs(testUser, path, req, &struct{}{}), api.ServiceUnavailable)
		if waited := time.Since(begin); waited > 5*time.Second {
			t.Errorf("%s esperó %v a un meta congelado", path, waited)
		}
	}
}

func TestAFullGatewayDoesNotCheckPasswords(t *testing.T) {
	s := start(t, func(g *Gateway) { g.maxRequests = 0 })
	status, answer := s.raw(t, http.DefaultClient, api.PathFileList, `{}`)
	if status != http.StatusServiceUnavailable {
		t.Errorf("%d %s, quería 503: el límite va antes que la contraseña", status, answer)
	}
}

func TestTheLineOfAChangeSaysWhichRequestItWas(t *testing.T) {
	s := start(t)
	for path, hasFileID := range map[string]bool{
		api.PathFileAddTags:           true,
		api.PathFileRemoveTags:        true,
		api.PathFileRename:            true,
		api.PathFileDelete:            true,
		api.PathFileDeleteByQuery:     false,
		api.PathFileAddTagsByQuery:    false,
		api.PathFileRemoveTagsByQuery: false,
	} {
		want := map[string]any{"path": path, "request_id": "r" + path}
		if hasFileID {
			want["file_id"] = "f1"
		}
		line, _ := logOf(t, s.gateway.Handler(), path, map[string]any{"request_id": "r" + path, "file_id": "f1", "query": "playa"})
		wantFields(t, line, want)
	}
}

func TestAFailedLoginIsLoggedWithoutThePassword(t *testing.T) {
	s := start(t)
	line, raw := logOf(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.SetBasicAuth(testUser, "una-clave-mala")
		s.gateway.Handler().ServeHTTP(w, r)
	}), api.PathFileList, struct{}{})

	wantFields(t, line, map[string]any{"status": 401.0, "error": api.Unauthorized})
	if strings.Contains(raw, "una-clave-mala") || strings.Contains(raw, "Basic") {
		t.Errorf("el registro lleva la contraseña: %s", raw)
	}
}
