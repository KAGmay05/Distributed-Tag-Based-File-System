package meta

import (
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
	if result != (Result{FileID: "f1", Version: 1}) {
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

	if again != first {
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

	if got != (Result{FileID: "f1", Version: 1}) {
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

	if got != (Result{FileID: "f1", Version: 1}) {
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
