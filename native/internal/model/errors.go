package model

import (
	"errors"
	"fmt"
)

type Error struct {
	Name    string
	Message string
}

func (e *Error) Error() string {
	return e.Name + ": " + e.Message
}

func Errorf(name, format string, args ...any) error {
	return &Error{Name: name, Message: fmt.Sprintf(format, args...)}
}

func NameOf(err error) string {
	var contractError *Error
	if errors.As(err, &contractError) {
		return contractError.Name
	}
	return ""
}
