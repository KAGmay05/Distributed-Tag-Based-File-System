package model

import (
	"fmt"
	"slices"
	"testing"

	"tagfs/internal/api"
)

func TestAnyListOfTagsIsNormalized(t *testing.T) {
	for _, tags := range [][]string{
		{"Foto", "2024"},
		{"FOTO", "2024"},
		{"foto", "2024", "Foto"}, // la repetida se guarda una sola vez
	} {
		got, err := NormalizeTags(tags)
		if err != nil {
			t.Fatalf("NormalizeTags(%q): %v", tags, err)
		}
		if want := []string{"2024", "foto"}; !slices.Equal(got, want) {
			t.Errorf("NormalizeTags(%q) = %q, se esperaba %q", tags, got, want)
		}
	}
}

func TestNoTagsIsValidAndGivesAnEmptyList(t *testing.T) {
	for _, tags := range [][]string{nil, {}} {
		got, err := NormalizeTags(tags)
		if err != nil {
			t.Fatalf("NormalizeTags(%q): %v", tags, err)
		}
		// nil saldría como null en JSON; una lista vacía, como [].
		if got == nil || len(got) != 0 {
			t.Errorf("NormalizeTags(%q) = %#v, se esperaba una lista vacía", tags, got)
		}
	}
}

func TestValidTagsAreLowercased(t *testing.T) {
	cases := map[string]string{
		"foto":     "foto",
		"FOTO":     "foto",
		"Año-2024": "año-2024",
		"c++":      "c++",
		"or_2":     "or_2",
		// Contienen una palabra reservada, pero no lo son.
		"notas":   "notas",
		"android": "android",
	}
	for tag, want := range cases {
		got, err := NormalizeTag(tag)
		if err != nil {
			t.Errorf("NormalizeTag(%q): %v", tag, err)
		} else if got != want {
			t.Errorf("NormalizeTag(%q) = %q, se esperaba %q", tag, got, want)
		}
	}
}

func TestTagsThatCouldNotBeQueriedAreRejected(t *testing.T) {
	for _, tag := range []string{
		"", "a b", "a\tb", " foto", "a(b", "a)b", "and", "OR", "Not",
		"a b", // espacio de no separación: también es un espacio
	} {
		got, err := NormalizeTag(tag)
		if name := NameOf(err); name != api.InvalidTag {
			t.Errorf("NormalizeTag(%q) = %q, %v; se esperaba %s", tag, got, err, api.InvalidTag)
		}
	}
}

func TestARequestCannotCarryTooManyTags(t *testing.T) {
	tags := make([]string, maxTags+1)
	for i := range tags {
		tags[i] = fmt.Sprintf("t%d", i)
	}

	if got, err := NormalizeTags(tags[:maxTags]); err != nil || len(got) != maxTags {
		t.Errorf("%d etiquetas dieron %d, %v", maxTags, len(got), err)
	}
	if _, err := NormalizeTags(tags); NameOf(err) != api.InvalidTag {
		t.Errorf("%d etiquetas: error %v, se esperaba %s", len(tags), err, api.InvalidTag)
	}
}

func TestOneInvalidTagRejectsTheWholeList(t *testing.T) {
	got, err := NormalizeTags([]string{"valida", "dos palabras"})

	if name := NameOf(err); name != api.InvalidTag {
		t.Errorf("error %v, se esperaba %s", err, api.InvalidTag)
	}
	if got != nil {
		t.Errorf("devolvió %q, no se esperaba ninguna etiqueta", got)
	}
}
