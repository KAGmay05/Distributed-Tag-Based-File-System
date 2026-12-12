package model

import (
	"errors"
	"fmt"
	"net/http"
	"testing"

	"tagfs/internal/api"
)

func TestNameOfFindsTheContractErrorEvenWhenWrapped(t *testing.T) {
	err := Errorf(api.InvalidTag, "etiqueta no válida: %q", "a b")
	wrapped := fmt.Errorf("al crear la ficha: %w", err)

	for _, got := range []error{err, wrapped} {
		if name := NameOf(got); name != api.InvalidTag {
			t.Errorf("NameOf(%v) = %q, se esperaba %q", got, name, api.InvalidTag)
		}
	}
}

func TestAnErrorOutsideTheContractHasNoName(t *testing.T) {
	err := errors.New("disco lleno")

	if name := NameOf(err); name != "" {
		t.Errorf("NameOf = %q, se esperaba vacío", name)
	}
	if status := api.HTTPStatus(NameOf(err)); status != http.StatusInternalServerError {
		t.Errorf("código %d, se esperaba 500", status)
	}
}

func TestTheMessageNamesTheError(t *testing.T) {
	err := Errorf(api.FileNotFound, "el archivo %q no existe", "f1")

	if got, want := err.Error(), `FileNotFound: el archivo "f1" no existe`; got != want {
		t.Errorf("Error() = %q, se esperaba %q", got, want)
	}
}
