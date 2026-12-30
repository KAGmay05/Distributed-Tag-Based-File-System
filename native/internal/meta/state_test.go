package meta

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"reflect"
	"slices"
	"testing"
	"time"

	"tagfs/internal/api"
	"tagfs/internal/model"
)

var t0 = time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)

func intentCmd(fileID, hash string, at time.Time) Command {
	return Command{Op: OpIntent, Time: at, FileID: fileID, ContentHash: hash}
}

func createCmd(user, fileID string, tags ...string) Command {
	return Command{
		Op:          OpCreate,
		User:        user,
		Time:        t0,
		FileID:      fileID,
		Name:        "foto.jpg",
		Tags:        tags,
		ContentHash: "h1",
	}
}

func withRequestID(requestID string, cmd Command) Command {
	cmd.RequestID = requestID
	return cmd
}

func sameResult(a, b Result) bool {
	return reflect.DeepEqual(a, b)
}

func mustApply(t *testing.T, s *State, cmd Command) Result {
	t.Helper()
	result, err := s.Apply(cmd)
	if err != nil {
		t.Fatalf("Apply(%+v): %v", cmd, err)
	}
	return result
}

func mustCreate(t *testing.T, s *State, cmd Command) Result {
	t.Helper()
	mustApply(t, s, intentCmd(cmd.FileID, cmd.ContentHash, cmd.Time))
	return mustApply(t, s, cmd)
}

func mustGet(t *testing.T, s *State, user, fileID string) api.File {
	t.Helper()
	file, err := s.Get(user, fileID)
	if err != nil {
		t.Fatalf("Get(%q, %q): %v", user, fileID, err)
	}
	return file
}

func wantError(t *testing.T, err error, name string) {
	t.Helper()
	if got := model.NameOf(err); got != name {
		t.Fatalf("error %v, se esperaba %s", err, name)
	}
}

func wantInUse(t *testing.T, s *State, want ...string) {
	t.Helper()
	got := s.ContentInUse()
	if got == nil || !slices.Equal(got, want) {
		t.Fatalf("ContentInUse = %#v, se esperaba %q", got, want)
	}
}

func TestACreatedFileCanBeReadByItsOwner(t *testing.T) {
	s := NewState()

	result := mustCreate(t, s, createCmd("ana", "f1", "Foto", "2024", "foto"))
	if !sameResult(result, Result{FileID: "f1", Version: 1}) {
		t.Errorf("Apply = %+v, se esperaba f1 en la versión 1", result)
	}

	got := mustGet(t, s, "ana", "f1")
	want := api.File{FileID: "f1", Name: "foto.jpg", Tags: []string{"2024", "foto"}, ContentHash: "h1", Version: 1}
	if got.FileID != want.FileID || got.Name != want.Name || !slices.Equal(got.Tags, want.Tags) ||
		got.ContentHash != want.ContentHash || got.Version != want.Version {
		t.Errorf("Get = %+v, se esperaba %+v", got, want)
	}
}

func TestAFileWithoutTagsHasAnEmptyList(t *testing.T) {
	s := NewState()
	mustCreate(t, s, createCmd("ana", "f1"))

	// nil saldría como null en JSON; una lista vacía, como [].
	if tags := mustGet(t, s, "ana", "f1").Tags; tags == nil || len(tags) != 0 {
		t.Errorf("Tags = %#v, se esperaba una lista vacía", tags)
	}
}

func TestAnUnknownFileIsNotFound(t *testing.T) {
	_, err := NewState().Get("ana", "f1")
	wantError(t, err, api.FileNotFound)
}

func TestAnotherUserGetsTheSameErrorAsForAFileThatDoesNotExist(t *testing.T) {
	s := NewState()
	mustCreate(t, s, createCmd("ana", "f1"))

	_, fromAnotherUser := s.Get("bea", "f1")
	_, fromNowhere := NewState().Get("bea", "f1")

	wantError(t, fromAnotherUser, api.FileNotFound)
	if fromAnotherUser.Error() != fromNowhere.Error() {
		t.Errorf("mensajes distintos: %q y %q", fromAnotherUser, fromNowhere)
	}
}

func TestRepeatingTheSameCreateKeepsTheFileWithoutAnotherIntent(t *testing.T) {
	s := NewState()
	first := mustCreate(t, s, createCmd("ana", "f1", "foto"))
	again := mustApply(t, s, createCmd("ana", "f1", "foto"))

	if !sameResult(again, first) {
		t.Errorf("la repetición dio %+v, se esperaba %+v", again, first)
	}
}

func TestAnotherCreateWithTheSameFileIDConflictsAndChangesNothing(t *testing.T) {
	renamed := createCmd("ana", "f1", "foto")
	renamed.Name = "otra.jpg"

	for _, cmd := range []Command{renamed, createCmd("bea", "f1", "foto"), createCmd("ana", "f1", "viaje")} {
		s := NewState()
		mustCreate(t, s, createCmd("ana", "f1", "foto"))

		_, err := s.Apply(cmd)
		wantError(t, err, api.FileIDConflict)

		got := mustGet(t, s, "ana", "f1")
		if got.Name != "foto.jpg" || !slices.Equal(got.Tags, []string{"foto"}) {
			t.Errorf("tras %+v la ficha cambió: %+v", cmd, got)
		}
	}
}

func TestACreateWithAnInvalidTagChangesNothing(t *testing.T) {
	s := NewState()
	mustApply(t, s, intentCmd("f1", "h1", t0))

	_, err := s.Apply(createCmd("ana", "f1", "foto", "a b"))
	wantError(t, err, api.InvalidTag)

	_, err = s.Get("ana", "f1")
	wantError(t, err, api.FileNotFound)
}

func TestAMissingUserOrFileIDIsRejected(t *testing.T) {
	s := NewState()
	mustApply(t, s, intentCmd("f1", "h1", t0))

	_, err := s.Apply(createCmd("", "f1"))
	wantError(t, err, api.InvalidRequest)

	_, err = s.Apply(createCmd("ana", ""))
	wantError(t, err, api.InvalidRequest)

	_, err = s.Get("", "f1")
	wantError(t, err, api.InvalidRequest)
}

func TestAnUnknownOperationIsRejected(t *testing.T) {
	for _, op := range []string{"", "explode"} {
		cmd := createCmd("ana", "f1")
		cmd.Op = op

		_, err := NewState().Apply(cmd)
		wantError(t, err, api.InvalidRequest)
	}
}

func TestChangingWhatGetReturnsDoesNotChangeTheState(t *testing.T) {
	s := NewState()
	mustCreate(t, s, createCmd("ana", "f1", "foto"))

	mustGet(t, s, "ana", "f1").Tags[0] = "cambiada"

	if tags := mustGet(t, s, "ana", "f1").Tags; !slices.Equal(tags, []string{"foto"}) {
		t.Errorf("Tags = %q, se esperaba [foto]", tags)
	}
}

func TestACreateWithoutAnIntentIsRejectedAndChangesNothing(t *testing.T) {
	s := NewState()

	_, err := s.Apply(createCmd("ana", "f1"))
	wantError(t, err, api.IntentExpired)

	_, err = s.Get("ana", "f1")
	wantError(t, err, api.FileNotFound)
}

func TestAnIntentLastsTenMinutes(t *testing.T) {
	cases := map[time.Duration]string{
		intentTTL - time.Nanosecond: "",
		intentTTL:                   api.IntentExpired,
		intentTTL + time.Hour:       api.IntentExpired,
	}
	for after, want := range cases {
		s := NewState()
		mustApply(t, s, intentCmd("f1", "h1", t0))

		cmd := createCmd("ana", "f1")
		cmd.Time = t0.Add(after)
		_, err := s.Apply(cmd)

		if got := model.NameOf(err); got != want || (want == "" && err != nil) {
			t.Errorf("create %v después del aviso: error %v, se esperaba %q", after, err, want)
		}
	}
}

func TestRepeatingAnIntentStartsTheTenMinutesAgain(t *testing.T) {
	s := NewState()
	mustApply(t, s, intentCmd("f1", "h1", t0))
	mustApply(t, s, intentCmd("f1", "h1", t0.Add(5*time.Minute)))

	cmd := createCmd("ana", "f1")
	cmd.Time = t0.Add(12 * time.Minute)
	mustApply(t, s, cmd)
}

func TestACreateUsesUpItsIntent(t *testing.T) {
	s := NewState()
	mustCreate(t, s, createCmd("ana", "f1"))

	if _, ok := s.intents["f1"]; ok {
		t.Error("el aviso sigue guardado después del create")
	}
}

func TestACreateWithAnotherContentThanItsIntentIsRejected(t *testing.T) {
	s := NewState()
	mustApply(t, s, intentCmd("f1", "h2", t0))

	_, err := s.Apply(createCmd("ana", "f1"))
	wantError(t, err, api.InvalidRequest)

	_, err = s.Get("ana", "f1")
	wantError(t, err, api.FileNotFound)
	wantInUse(t, s, "h2")
}

func TestAnIntentNeedsAFileIDAndAHashButNoUser(t *testing.T) {
	s := NewState()

	_, err := s.Apply(intentCmd("", "h1", t0))
	wantError(t, err, api.InvalidRequest)

	_, err = s.Apply(intentCmd("f1", "", t0))
	wantError(t, err, api.InvalidRequest)

	mustApply(t, s, intentCmd("f1", "h1", t0))
}

func TestContentInUseHasTheHashesOfEveryUserAndOfTheIntents(t *testing.T) {
	s := NewState()
	wantInUse(t, s)

	mustCreate(t, s, createCmd("ana", "f1"))
	mustCreate(t, s, createCmd("bea", "f2"))
	mustApply(t, s, intentCmd("f3", "h0", t0))

	wantInUse(t, s, "h0", "h1")
}

func TestExpiredIntentsAreDroppedByTheNextCommand(t *testing.T) {
	s := NewState()
	mustApply(t, s, intentCmd("f1", "h1", t0))
	wantInUse(t, s, "h1")

	mustApply(t, s, intentCmd("f2", "h2", t0.Add(intentTTL)))
	wantInUse(t, s, "h2")
}

func TestRetryingAPutThroughAnotherGatewayGivesTheFirstFile(t *testing.T) {
	s := NewState()
	mustCreate(t, s, withRequestID("r1", createCmd("ana", "f1", "foto")))

	// El otro gateway genera otro file_id y manda su propio aviso.
	got := mustCreate(t, s, withRequestID("r1", createCmd("ana", "f2", "foto")))

	if !sameResult(got, Result{FileID: "f1", Version: 1}) {
		t.Errorf("el reintento dio %+v, se esperaba f1 en la versión 1", got)
	}
	_, err := s.Get("ana", "f2")
	wantError(t, err, api.FileNotFound)
}

func TestARepeatedRequestIDIsNotComparedWithTheFirstRequest(t *testing.T) {
	s := NewState()
	mustCreate(t, s, withRequestID("r1", createCmd("ana", "f1")))

	other := withRequestID("r1", createCmd("ana", "f1"))
	other.Name = "otra.jpg"
	got := mustApply(t, s, other)

	if !sameResult(got, Result{FileID: "f1", Version: 1}) {
		t.Errorf("Apply = %+v, se esperaba la respuesta del primero", got)
	}
	if name := mustGet(t, s, "ana", "f1").Name; name != "foto.jpg" {
		t.Errorf("Name = %q, se esperaba foto.jpg", name)
	}
}

func TestAnErrorIsRememberedToo(t *testing.T) {
	s := NewState()
	cmd := withRequestID("r1", createCmd("ana", "f1"))

	_, first := s.Apply(cmd)
	wantError(t, first, api.IntentExpired)

	mustApply(t, s, intentCmd("f1", "h1", t0))
	_, again := s.Apply(cmd)
	wantError(t, again, api.IntentExpired)
	if again.Error() != first.Error() {
		t.Errorf("mensajes distintos: %q y %q", again, first)
	}
	_, err := s.Get("ana", "f1")
	wantError(t, err, api.FileNotFound)

	mustApply(t, s, withRequestID("r2", cmd))
}

func TestTheSameRequestIDFromTwoUsersDoesNotMix(t *testing.T) {
	s := NewState()
	mustCreate(t, s, withRequestID("r1", createCmd("ana", "f1")))

	got := mustCreate(t, s, withRequestID("r1", createCmd("bea", "f2")))

	if got.FileID != "f2" {
		t.Errorf("bea recibió %+v, se esperaba su propio archivo f2", got)
	}
	mustGet(t, s, "bea", "f2")
}

func TestWithoutARequestIDNothingIsRemembered(t *testing.T) {
	s := NewState()

	_, err := s.Apply(createCmd("ana", "f1"))
	wantError(t, err, api.IntentExpired)
	mustCreate(t, s, createCmd("ana", "f1"))

	if len(s.results) != 0 {
		t.Errorf("results = %v, se esperaba vacío", s.results)
	}
}

func addTagsCmd(user, fileID string, tags ...string) Command {
	return Command{Op: OpAddTags, User: user, Time: t0, FileID: fileID, Tags: tags}
}

func removeTagsCmd(user, fileID string, tags ...string) Command {
	return Command{Op: OpRemoveTags, User: user, Time: t0, FileID: fileID, Tags: tags}
}

func renameCmd(user, fileID, name string) Command {
	return Command{Op: OpRename, User: user, Time: t0, FileID: fileID, Name: name}
}

func deleteCmd(user, fileID string) Command {
	return Command{Op: OpDelete, User: user, Time: t0, FileID: fileID}
}

func deleteByQueryCmd(user, query string) Command {
	return Command{Op: OpDeleteByQuery, User: user, Time: t0, Query: query}
}

func addTagsByQueryCmd(user, query string, tags ...string) Command {
	return Command{Op: OpAddTagsByQuery, User: user, Time: t0, Query: query, Tags: tags}
}

func removeTagsByQueryCmd(user, query string, tags ...string) Command {
	return Command{Op: OpRemoveTagsByQuery, User: user, Time: t0, Query: query, Tags: tags}
}

func fileIDs(files []api.File) []string {
	ids := make([]string, 0, len(files))
	for _, file := range files {
		ids = append(ids, file.FileID)
	}
	return ids
}

func wantQuery(t *testing.T, s *State, user, query string, want ...string) {
	t.Helper()
	files, err := s.Query(user, query)
	if err != nil {
		t.Fatalf("Query(%q, %q): %v", user, query, err)
	}
	if got := fileIDs(files); files == nil || !slices.Equal(got, want) {
		t.Fatalf("Query(%q, %q) = %q, se esperaba %q", user, query, got, want)
	}
}

func wantList(t *testing.T, s *State, user string, want ...string) {
	t.Helper()
	files, err := s.List(user, nil)
	if err != nil {
		t.Fatalf("List(%q): %v", user, err)
	}
	if got := fileIDs(files); files == nil || !slices.Equal(got, want) {
		t.Fatalf("List(%q) = %q, se esperaba %q", user, got, want)
	}
}

func wantDone(t *testing.T, s *State, cmd Command, want map[string]int) {
	t.Helper()
	if got := mustApply(t, s, cmd); !sameResult(got, Result{Done: want}) {
		t.Fatalf("Apply(%+v) = %+v, se esperaba %v", cmd, got, want)
	}
}

func wantFile(t *testing.T, s *State, user string, want api.File) {
	t.Helper()
	if got := mustGet(t, s, user, want.FileID); !reflect.DeepEqual(got, want) {
		t.Fatalf("Get = %+v, se esperaba %+v", got, want)
	}
}

func TestAddTagsRaisesTheVersionAndMakesTheFileQueryable(t *testing.T) {
	s := NewState()
	mustCreate(t, s, createCmd("ana", "f1", "foto"))

	got := mustApply(t, s, addTagsCmd("ana", "f1", "Urgente", "2024", "foto"))

	if !sameResult(got, Result{FileID: "f1", Version: 2}) {
		t.Errorf("Apply = %+v, se esperaba f1 en la versión 2", got)
	}
	wantFile(t, s, "ana", api.File{FileID: "f1", Name: "foto.jpg", Tags: []string{"2024", "foto", "urgente"}, ContentHash: "h1", Version: 2})
	for _, tag := range []string{"foto", "urgente", "2024"} {
		wantQuery(t, s, "ana", tag, "f1")
	}
}

func TestRemoveTagsRaisesTheVersionAndHidesTheFileFromThatTag(t *testing.T) {
	s := NewState()
	mustCreate(t, s, createCmd("ana", "f1", "foto", "urgente"))

	got := mustApply(t, s, removeTagsCmd("ana", "f1", "URGENTE", "nunca-la-tuvo"))

	if !sameResult(got, Result{FileID: "f1", Version: 2}) {
		t.Errorf("Apply = %+v, se esperaba f1 en la versión 2", got)
	}
	wantQuery(t, s, "ana", "urgente")
	wantQuery(t, s, "ana", "foto", "f1")

	mustApply(t, s, removeTagsCmd("ana", "f1", "foto"))
	if tags := mustGet(t, s, "ana", "f1").Tags; tags == nil || len(tags) != 0 {
		t.Errorf("Tags = %#v, se esperaba una lista vacía", tags)
	}
}

func TestRenameRaisesTheVersionAndKeepsTheRest(t *testing.T) {
	s := NewState()
	mustCreate(t, s, createCmd("ana", "f1", "foto"))

	got := mustApply(t, s, renameCmd("ana", "f1", "playa.jpg"))

	if !sameResult(got, Result{FileID: "f1", Version: 2}) {
		t.Errorf("Apply = %+v, se esperaba f1 en la versión 2", got)
	}
	wantFile(t, s, "ana", api.File{FileID: "f1", Name: "playa.jpg", Tags: []string{"foto"}, ContentHash: "h1", Version: 2})
	wantQuery(t, s, "ana", "foto", "f1")
}

func TestAChangeWithoutEffectKeepsTheVersion(t *testing.T) {
	for _, cmd := range []Command{
		addTagsCmd("ana", "f1", "FOTO"),
		addTagsCmd("ana", "f1"),
		removeTagsCmd("ana", "f1", "nunca-la-tuvo"),
		removeTagsCmd("ana", "f1"),
		renameCmd("ana", "f1", "foto.jpg"),
	} {
		s := NewState()
		mustCreate(t, s, createCmd("ana", "f1", "foto"))
		before := mustGet(t, s, "ana", "f1")

		if got := mustApply(t, s, cmd); !sameResult(got, Result{FileID: "f1", Version: 1}) {
			t.Errorf("Apply(%+v) = %+v, se esperaba la versión 1", cmd, got)
		}
		wantFile(t, s, "ana", before)
	}
}

func TestADeletedFileIsHiddenEverywhere(t *testing.T) {
	s := NewState()
	mustCreate(t, s, createCmd("ana", "f1", "foto"))

	if got := mustApply(t, s, deleteCmd("ana", "f1")); !sameResult(got, Result{FileID: "f1", Version: 2}) {
		t.Errorf("Apply = %+v, se esperaba f1 en la versión 2", got)
	}

	_, err := s.Get("ana", "f1")
	wantError(t, err, api.FileNotFound)
	wantList(t, s, "ana")
	wantQuery(t, s, "ana", "foto")
	wantInUse(t, s)
}

func TestADeletedFileCanBeDeletedAgainButNotChanged(t *testing.T) {
	s := NewState()
	mustCreate(t, s, createCmd("ana", "f1"))
	first := mustApply(t, s, deleteCmd("ana", "f1"))

	if again := mustApply(t, s, deleteCmd("ana", "f1")); !sameResult(again, first) {
		t.Errorf("la repetición dio %+v, se esperaba %+v", again, first)
	}
	for _, cmd := range []Command{
		addTagsCmd("ana", "f1", "foto"),
		removeTagsCmd("ana", "f1", "foto"),
		renameCmd("ana", "f1", "playa.jpg"),
	} {
		_, err := s.Apply(cmd)
		wantError(t, err, api.FileNotFound)
	}
}

func TestDeletingAFileKeepsTheSameContentOfAnotherUser(t *testing.T) {
	s := NewState()
	mustCreate(t, s, createCmd("ana", "f1"))
	mustCreate(t, s, createCmd("bea", "f2"))

	mustApply(t, s, deleteCmd("ana", "f1"))
	wantInUse(t, s, "h1")

	mustApply(t, s, deleteCmd("bea", "f2"))
	wantInUse(t, s)
}

func TestAnotherUserCannotChangeAFileNorKnowThatItExists(t *testing.T) {
	for _, cmd := range []Command{
		addTagsCmd("bea", "f1", "de-bea"),
		removeTagsCmd("bea", "f1", "foto"),
		renameCmd("bea", "f1", "de-bea.jpg"),
		deleteCmd("bea", "f1"),
	} {
		s := NewState()
		mustCreate(t, s, createCmd("ana", "f1", "foto"))
		before := mustGet(t, s, "ana", "f1")

		_, fromNowhere := NewState().Apply(cmd)
		wantError(t, fromNowhere, api.FileNotFound)

		_, whileAlive := s.Apply(cmd)
		wantError(t, whileAlive, api.FileNotFound)
		wantFile(t, s, "ana", before)

		mustApply(t, s, deleteCmd("ana", "f1"))
		_, whenDeleted := s.Apply(cmd)
		wantError(t, whenDeleted, api.FileNotFound)

		if whileAlive.Error() != fromNowhere.Error() || whenDeleted.Error() != fromNowhere.Error() {
			t.Errorf("%s: mensajes distintos: %q, %q y %q", cmd.Op, fromNowhere, whileAlive, whenDeleted)
		}
	}
}

func TestAChangeWithAnInvalidTagChangesNothing(t *testing.T) {
	s := NewState()
	mustCreate(t, s, createCmd("ana", "f1", "foto"))
	before := mustGet(t, s, "ana", "f1")

	for _, cmd := range []Command{
		addTagsCmd("ana", "f1", "valida", "dos palabras"),
		removeTagsCmd("ana", "f1", "foto", "and"),
	} {
		_, err := s.Apply(cmd)
		wantError(t, err, api.InvalidTag)
	}

	wantFile(t, s, "ana", before)
	wantQuery(t, s, "ana", "valida")
}

func TestAnInvalidTagIsReportedEvenIfTheFileDoesNotExist(t *testing.T) {
	s := NewState()
	for _, cmd := range []Command{addTagsCmd("ana", "nada", "a b"), removeTagsCmd("ana", "nada", "a b")} {
		_, err := s.Apply(cmd)
		wantError(t, err, api.InvalidTag)
	}
}

func TestQueryCombinesTags(t *testing.T) {
	s := NewState()
	mustCreate(t, s, createCmd("ana", "f3", "video", "2023"))
	mustCreate(t, s, createCmd("ana", "f2", "foto", "2024", "borrador"))
	mustCreate(t, s, createCmd("ana", "f1", "foto", "2024"))

	cases := map[string][]string{
		"FOTO":                            {"f1", "f2"},
		"foto AND borrador":               {"f2"},
		"foto AND NOT borrador":           {"f1"},
		"foto OR video":                   {"f1", "f2", "f3"},
		"(foto OR video) AND NOT 2023":    {"f1", "f2"},
		"foto AND (borrador OR NOT 2024)": {"f2"},
		"foto AND NOT foto":               {},
		"desconocida":                     {},
	}
	for query, want := range cases {
		wantQuery(t, s, "ana", query, want...)
		files, err := s.List("ana", &query)
		if err != nil || !slices.Equal(fileIDs(files), want) {
			t.Errorf("List(%q) = %q, %v, se esperaba %q", query, fileIDs(files), err, want)
		}
	}
}

func TestTheSameTagOfTwoUsersDoesNotMix(t *testing.T) {
	s := NewState()
	mustCreate(t, s, createCmd("ana", "f1", "foto"))
	mustCreate(t, s, createCmd("bea", "f2", "foto", "viaje"))

	wantQuery(t, s, "ana", "foto", "f1")
	wantQuery(t, s, "bea", "foto", "f2")
	wantQuery(t, s, "ana", "foto OR viaje", "f1")
	wantList(t, s, "ana", "f1")
	wantList(t, s, "bea", "f2")
	wantList(t, s, "eva")

	mustApply(t, s, deleteCmd("ana", "f1"))
	wantQuery(t, s, "bea", "foto", "f2")
}

func TestListDescribesEveryLiveFileInOrder(t *testing.T) {
	s := NewState()
	for _, fileID := range []string{"f3", "f1", "f4", "f2"} {
		mustCreate(t, s, createCmd("ana", fileID, "foto"))
	}
	mustApply(t, s, deleteCmd("ana", "f4"))
	mustApply(t, s, renameCmd("ana", "f2", "playa.jpg"))

	files, err := s.List("ana", nil)
	if err != nil {
		t.Fatal(err)
	}
	want := []api.File{
		{FileID: "f1", Name: "foto.jpg", Tags: []string{"foto"}, ContentHash: "h1", Version: 1},
		{FileID: "f2", Name: "playa.jpg", Tags: []string{"foto"}, ContentHash: "h1", Version: 2},
		{FileID: "f3", Name: "foto.jpg", Tags: []string{"foto"}, ContentHash: "h1", Version: 1},
	}
	if !reflect.DeepEqual(files, want) {
		t.Errorf("List = %+v, se esperaba %+v", files, want)
	}
}

func TestAnInvalidQueryIsRejected(t *testing.T) {
	s := NewState()
	for _, query := range []string{"", "foto AND", "(foto", "NOT foto", "foto OR NOT borrador"} {
		_, err := s.Query("ana", query)
		wantError(t, err, api.InvalidQuery)
		_, err = s.List("ana", &query)
		wantError(t, err, api.InvalidQuery)
	}
}

func TestReadingWithoutAUserIsRejected(t *testing.T) {
	s := NewState()
	_, err := s.Query("", "foto")
	wantError(t, err, api.InvalidRequest)
	_, err = s.List("", nil)
	wantError(t, err, api.InvalidRequest)
}

func TestALateRetryOfAChangeDoesNotApplyItAgain(t *testing.T) {
	s := NewState()
	mustCreate(t, s, createCmd("ana", "f1"))
	add := withRequestID("r1", addTagsCmd("ana", "f1", "foto"))

	first := mustApply(t, s, add)
	mustApply(t, s, withRequestID("r2", removeTagsCmd("ana", "f1", "foto")))
	again := mustApply(t, s, add)

	if !sameResult(again, first) {
		t.Errorf("el reintento dio %+v, se esperaba %+v", again, first)
	}
	wantQuery(t, s, "ana", "foto")
	if version := mustGet(t, s, "ana", "f1").Version; version != 3 {
		t.Errorf("Version = %d, se esperaba 3", version)
	}
}

func TestTheIndexKeepsNothingThatIsNoLongerUsed(t *testing.T) {
	s := NewState()
	mustCreate(t, s, createCmd("ana", "f1", "foto", "viaje"))

	mustApply(t, s, removeTagsCmd("ana", "f1", "viaje"))
	want := map[string]map[string]map[string]bool{"ana": {"foto": {"f1": true}}}
	if !reflect.DeepEqual(s.index, want) {
		t.Errorf("index = %v, se esperaba %v", s.index, want)
	}

	mustApply(t, s, deleteCmd("ana", "f1"))
	if len(s.index) != 0 {
		t.Errorf("index = %v, se esperaba vacío", s.index)
	}
}

// randomCommands mezcla todas las operaciones de dos personas. El tiempo avanza,
// algunos avisos se quedan sin create y caducan, y una de cada diez peticiones
// repite otra anterior.
func randomCommands(seed int64, steps int) []Command {
	random := rand.New(rand.NewSource(seed))
	users := []string{"ana", "bea"}
	tags := []string{"foto", "viaje", "2024", "borrador"}
	now := time.Date(2026, 12, 14, 10, 0, 0, 123456789, time.FixedZone("", -5*60*60))
	var commands []Command

	for step := range steps {
		now = now.Add(time.Duration(random.Int63n(int64(30 * time.Second))))
		if step%10 == 9 {
			again := commands[random.Intn(len(commands))]
			again.Time = now
			commands = append(commands, again)
			continue
		}

		user := users[random.Intn(len(users))]
		fileID := fmt.Sprintf("f%d", random.Intn(10+step/10))
		some := tags[:random.Intn(len(tags)+1)]
		query := fmt.Sprintf("%s AND NOT %s", tags[random.Intn(len(tags))], tags[random.Intn(len(tags))])
		var cmd Command
		switch random.Intn(16) {
		case 0, 1, 2, 3, 4, 5:
			intent := intentCmd(fileID, "h1", now)
			commands = append(commands, intent)
			if random.Intn(5) == 0 {
				continue
			}
			cmd = createCmd(user, fileID, some...)
		case 6, 7:
			cmd = addTagsCmd(user, fileID, some...)
		case 8, 9:
			cmd = removeTagsCmd(user, fileID, some...)
		case 10, 11:
			cmd = renameCmd(user, fileID, fmt.Sprintf("%d.jpg", step))
		case 12:
			cmd = deleteCmd(user, fileID)
		case 13:
			cmd = addTagsByQueryCmd(user, query, some...)
		case 14:
			cmd = removeTagsByQueryCmd(user, query, some...)
		case 15:
			cmd = deleteByQueryCmd(user, query)
		}
		cmd.Time = now
		commands = append(commands, withRequestID(fmt.Sprintf("r%d", step), cmd))
	}
	return commands
}

func stateAsJSON(t *testing.T, s *State) string {
	t.Helper()
	data, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func TestTheIndexAlwaysMatchesTheFiles(t *testing.T) {
	s := NewState()
	for i, cmd := range randomCommands(1, 2000) {
		s.Apply(cmd)

		rebuilt := NewState()
		for _, rec := range s.files {
			rebuilt.addToIndex(rec)
		}
		if !reflect.DeepEqual(s.index, rebuilt.index) {
			t.Fatalf("tras %d, %+v, el índice es %v, se esperaba %v", i, cmd, s.index, rebuilt.index)
		}
	}
}

func TestDeleteByQueryDeletesOnlyTheMatchingFiles(t *testing.T) {
	s := NewState()
	mustCreate(t, s, createCmd("ana", "f1", "foto", "2024"))
	mustCreate(t, s, createCmd("ana", "f2", "foto", "2024", "borrador"))
	mustCreate(t, s, createCmd("ana", "f3", "video", "2024"))

	wantDone(t, s, deleteByQueryCmd("ana", "FOTO AND NOT borrador"), map[string]int{"f1": 2})

	_, err := s.Get("ana", "f1")
	wantError(t, err, api.FileNotFound)
	wantList(t, s, "ana", "f2", "f3")
	wantQuery(t, s, "ana", "2024", "f2", "f3")
}

func TestAddTagsByQueryAlsoReportsTheFilesThatAlreadyHadThem(t *testing.T) {
	s := NewState()
	mustCreate(t, s, createCmd("ana", "f1", "foto"))
	mustCreate(t, s, createCmd("ana", "f2", "foto", "revisada"))
	mustCreate(t, s, createCmd("ana", "f3", "video"))

	wantDone(t, s, addTagsByQueryCmd("ana", "foto", "Revisada"), map[string]int{"f1": 2, "f2": 1})

	wantQuery(t, s, "ana", "revisada", "f1", "f2")
	if version := mustGet(t, s, "ana", "f3").Version; version != 1 {
		t.Errorf("f3 está en la versión %d, se esperaba 1", version)
	}
}

func TestRemoveTagsByQueryCanRemoveTheTagItSearchesFor(t *testing.T) {
	s := NewState()
	mustCreate(t, s, createCmd("ana", "f1", "doc", "borrador"))
	mustCreate(t, s, createCmd("ana", "f2", "borrador"))
	mustCreate(t, s, createCmd("ana", "f3", "doc"))

	wantDone(t, s, removeTagsByQueryCmd("ana", "borrador", "BORRADOR"), map[string]int{"f1": 2, "f2": 2})

	wantQuery(t, s, "ana", "borrador")
	wantQuery(t, s, "ana", "doc", "f1", "f3")
	wantDone(t, s, removeTagsByQueryCmd("ana", "borrador", "borrador"), map[string]int{})
}

func TestAChangeByQueryOnlyTouchesTheFilesOfItsUser(t *testing.T) {
	for _, cmd := range []Command{
		deleteByQueryCmd("bea", "foto"),
		addTagsByQueryCmd("bea", "foto", "de-bea"),
		removeTagsByQueryCmd("bea", "foto", "foto"),
	} {
		s := NewState()
		mustCreate(t, s, createCmd("ana", "f1", "foto"))
		mustCreate(t, s, createCmd("bea", "f2", "foto"))
		before := mustGet(t, s, "ana", "f1")

		wantDone(t, s, cmd, map[string]int{"f2": 2})

		wantFile(t, s, "ana", before)
		wantQuery(t, s, "ana", "foto", "f1")
	}
}

func TestAChangeByQueryWithoutMatchesAnswersAnEmptyMap(t *testing.T) {
	s := NewState()
	mustCreate(t, s, createCmd("ana", "f1", "foto"))
	before := mustGet(t, s, "ana", "f1")

	for _, cmd := range []Command{
		deleteByQueryCmd("ana", "desconocida"),
		addTagsByQueryCmd("ana", "foto AND desconocida", "nueva"),
		removeTagsByQueryCmd("ana", "foto AND NOT foto", "foto"),
	} {
		wantDone(t, s, cmd, map[string]int{})
	}
	wantFile(t, s, "ana", before)
}

func TestAChangeByQueryWithAnInvalidQueryOrTagChangesNothing(t *testing.T) {
	s := NewState()
	mustCreate(t, s, createCmd("ana", "f1", "foto"))
	before := mustGet(t, s, "ana", "f1")

	for _, query := range []string{"", "foto AND", "NOT foto", "foto OR NOT borrador"} {
		for _, cmd := range []Command{
			deleteByQueryCmd("ana", query),
			addTagsByQueryCmd("ana", query, "nueva"),
			removeTagsByQueryCmd("ana", query, "foto"),
		} {
			_, err := s.Apply(cmd)
			wantError(t, err, api.InvalidQuery)
		}
	}
	for _, query := range []string{"foto", "desconocida"} {
		for _, cmd := range []Command{
			addTagsByQueryCmd("ana", query, "nueva", "and"),
			removeTagsByQueryCmd("ana", query, "foto", "dos palabras"),
		} {
			_, err := s.Apply(cmd)
			wantError(t, err, api.InvalidTag)
		}
	}
	wantFile(t, s, "ana", before)
}

func TestALateRetryOfAChangeByQueryDoesNotReachNewFiles(t *testing.T) {
	s := NewState()
	mustCreate(t, s, createCmd("ana", "f1", "foto"))
	cmd := withRequestID("r1", deleteByQueryCmd("ana", "foto"))
	wantDone(t, s, cmd, map[string]int{"f1": 2})

	mustCreate(t, s, createCmd("ana", "f2", "foto"))

	wantDone(t, s, cmd, map[string]int{"f1": 2})
	wantList(t, s, "ana", "f2")
}

func TestChangingAResultDoesNotChangeTheRememberedOne(t *testing.T) {
	s := NewState()
	mustCreate(t, s, createCmd("ana", "f1", "foto"))
	cmd := withRequestID("r1", addTagsByQueryCmd("ana", "foto", "nueva"))

	for range 3 {
		got := mustApply(t, s, cmd)
		if !sameResult(got, Result{Done: map[string]int{"f1": 2}}) {
			t.Fatalf("Apply = %+v, se esperaba f1 en la versión 2", got)
		}
		got.Done["f1"] = 99
	}
}

func TestTheStateAsJSONHasAllItsParts(t *testing.T) {
	s := NewState()
	mustCreate(t, s, withRequestID("r1", createCmd("ana", "f1", "foto")))
	mustApply(t, s, intentCmd("f2", "h2", t0))
	_, err := s.Apply(withRequestID("r1", deleteCmd("bea", "f1")))
	wantError(t, err, api.FileNotFound)

	want := `{` +
		`"files":{"f1":{"file_id":"f1","owner":"ana","name":"foto.jpg","tags":["foto"],"content_hash":"h1","version":1,"deleted":false}},` +
		`"index":{"ana":{"foto":{"f1":true}}},` +
		`"intents":{"f2":{"content_hash":"h2","expires_at":"2026-12-14T10:10:00Z"}},` +
		`"results":{` +
		`"ana":{"r1":{"result":{"file_id":"f1","version":1}}},` +
		`"bea":{"r1":{"result":{},"error":"FileNotFound","message":"el archivo \"f1\" no existe"}}}` +
		`}`
	if got := stateAsJSON(t, s); got != want {
		t.Errorf("JSON = %s\nse esperaba %s", got, want)
	}
}

func TestTwoCopiesThatApplyTheSameCommandsEndUpEqual(t *testing.T) {
	leader, follower := NewState(), NewState()

	for i, cmd := range randomCommands(2, 2000) {
		data, err := json.Marshal(cmd)
		if err != nil {
			t.Fatal(err)
		}
		var received Command
		if err := json.Unmarshal(data, &received); err != nil {
			t.Fatal(err)
		}

		want, wantErr := leader.Apply(cmd)
		got, gotErr := follower.Apply(received)
		if !sameResult(got, want) || fmt.Sprint(gotErr) != fmt.Sprint(wantErr) {
			t.Fatalf("comando %d, %+v: una copia dio %+v, %v y la otra %+v, %v", i, cmd, want, wantErr, got, gotErr)
		}
		if i%50 == 0 && stateAsJSON(t, leader) != stateAsJSON(t, follower) {
			t.Fatalf("las copias son distintas tras el comando %d", i)
		}
	}

	if a, b := stateAsJSON(t, leader), stateAsJSON(t, follower); a != b {
		t.Errorf("las copias son distintas:\n%s\n%s", a, b)
	}
}

func TestRepeatingEveryRequestChangesNothing(t *testing.T) {
	commands := randomCommands(3, 2000)
	s := NewState()
	for _, cmd := range commands {
		s.Apply(cmd)
	}
	before := stateAsJSON(t, s)

	end := commands[len(commands)-1].Time
	for _, cmd := range commands {
		if cmd.RequestID != "" {
			cmd.Time = end
			s.Apply(cmd)
		}
	}

	if after := stateAsJSON(t, s); after != before {
		t.Errorf("repetir las peticiones cambió el estado:\n%s\n%s", before, after)
	}
}
