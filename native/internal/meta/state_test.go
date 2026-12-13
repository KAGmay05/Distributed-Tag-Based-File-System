package meta

import (
	"slices"
	"testing"

	"tagfs/internal/api"
	"tagfs/internal/model"
)

func createCmd(user, fileID string, tags ...string) Command {
	return Command{
		Op:          OpCreate,
		User:        user,
		FileID:      fileID,
		Name:        "foto.jpg",
		Tags:        tags,
		ContentHash: "h1",
	}
}

func mustApply(t *testing.T, s *State, cmd Command) Result {
	t.Helper()
	result, err := s.Apply(cmd)
	if err != nil {
		t.Fatalf("Apply(%+v): %v", cmd, err)
	}
	return result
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

func TestACreatedFileCanBeReadByItsOwner(t *testing.T) {
	s := NewState()

	result := mustApply(t, s, createCmd("ana", "f1", "Foto", "2024", "foto"))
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
	mustApply(t, s, createCmd("ana", "f1"))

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
	mustApply(t, s, createCmd("ana", "f1"))

	_, fromAnotherUser := s.Get("bea", "f1")
	_, fromNowhere := NewState().Get("bea", "f1")

	wantError(t, fromAnotherUser, api.FileNotFound)
	if fromAnotherUser.Error() != fromNowhere.Error() {
		t.Errorf("mensajes distintos: %q y %q", fromAnotherUser, fromNowhere)
	}
}

func TestRepeatingTheSameCreateKeepsTheFile(t *testing.T) {
	s := NewState()
	first := mustApply(t, s, createCmd("ana", "f1", "foto"))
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
		mustApply(t, s, createCmd("ana", "f1", "foto"))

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

	_, err := s.Apply(createCmd("ana", "f1", "foto", "a b"))
	wantError(t, err, api.InvalidTag)

	_, err = s.Get("ana", "f1")
	wantError(t, err, api.FileNotFound)
}

func TestAMissingUserOrFileIDIsRejected(t *testing.T) {
	s := NewState()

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
	mustApply(t, s, createCmd("ana", "f1", "foto"))

	mustGet(t, s, "ana", "f1").Tags[0] = "cambiada"

	if tags := mustGet(t, s, "ana", "f1").Tags; !slices.Equal(tags, []string{"foto"}) {
		t.Errorf("Tags = %q, se esperaba [foto]", tags)
	}
}
