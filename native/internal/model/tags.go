package model

import (
	"slices"
	"strings"
	"unicode"

	"tagfs/internal/api"
)

const maxTags = 100

var reservedWords = map[string]bool{"and": true, "or": true, "not": true}

func NormalizeTag(tag string) (string, error) {
	normalized := strings.ToLower(tag)
	if normalized == "" || reservedWords[normalized] || strings.ContainsFunc(normalized, isSeparator) {
		return "", Errorf(api.InvalidTag, "etiqueta no válida: %q", tag)
	}
	return normalized, nil
}

func NormalizeTags(tags []string) ([]string, error) {
	if len(tags) > maxTags {
		return nil, Errorf(api.InvalidTag, "demasiadas etiquetas en una petición: %d, el máximo es %d", len(tags), maxTags)
	}
	normalized := make([]string, 0, len(tags))
	for _, tag := range tags {
		valid, err := NormalizeTag(tag)
		if err != nil {
			return nil, err
		}
		normalized = append(normalized, valid)
	}
	slices.Sort(normalized)
	return slices.Compact(normalized), nil
}

func isSeparator(r rune) bool {
	return unicode.IsSpace(r) || r == '(' || r == ')'
}
