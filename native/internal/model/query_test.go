package model

import (
	"reflect"
	"strings"
	"testing"

	"tagfs/internal/api"
)

var a, b, c = Tag{Name: "a"}, Tag{Name: "b"}, Tag{Name: "c"}

func and(items ...Expr) Expr { return And{Items: items} }
func or(items ...Expr) Expr  { return Or{Items: items} }
func not(item Expr) Expr     { return Not{Item: item} }

func TestParseBuildsTheExpectedTree(t *testing.T) {
	cases := []struct {
		text string
		want Expr
	}{
		{"a", a},
		{"a AND b AND c", and(a, b, c)},
		{"a OR b OR c", or(a, b, c)},
		{"a OR b AND c", or(a, and(b, c))},
		{"(a OR b) AND c", and(or(a, b), c)},
		{"a AND NOT b", and(a, not(b))},
		{"NOT b AND a", and(not(b), a)},
		{"a AND NOT (b OR c)", and(a, not(or(b, c)))},
		{"((a))", a},
		{"a and not b", and(a, not(b))},
		{"(a)AND(b)", and(a, b)},
		{"A Or B", or(a, b)},
		{"a AND\tb", and(a, b)},
	}
	for _, tc := range cases {
		got, err := ParseQuery(tc.text)
		if err != nil {
			t.Errorf("ParseQuery(%q): %v", tc.text, err)
		} else if !reflect.DeepEqual(got, tc.want) {
			t.Errorf("ParseQuery(%q) = %#v, se esperaba %#v", tc.text, got, tc.want)
		}
	}
}

func TestParseRejectsSyntaxErrors(t *testing.T) {
	for _, text := range []string{
		"", "   ", "(", ")", "()", "a b", "a AND", "AND a", "a OR OR b", "(a", "a)", "NOT",
	} {
		expectInvalidQuery(t, text)
	}
}

func TestParseRejectsExcessiveNesting(t *testing.T) {
	expectInvalidQuery(t, strings.Repeat("(", 5000)+"a"+strings.Repeat(")", 5000))
	expectInvalidQuery(t, strings.Repeat("NOT ", 5000)+"a")
}

func TestParseAcceptsReasonableNesting(t *testing.T) {
	text := strings.Repeat("(", 50) + "a" + strings.Repeat(")", 50)

	got, err := ParseQuery(text)
	if err != nil || got != a {
		t.Errorf("ParseQuery con 50 paréntesis = %#v, %v; se esperaba %#v", got, err, a)
	}
}

func TestALongQueryIsNotDeep(t *testing.T) {
	// 200 grupos uno detrás de otro: es larga, pero solo tiene dos niveles.
	text := strings.Repeat("(a) OR ", 200) + "(b AND NOT c)"

	got, err := ParseQuery(text)
	if err != nil {
		t.Fatalf("ParseQuery con 200 grupos: %v", err)
	}
	top, ok := got.(Or)
	if !ok || len(top.Items) != 201 || !reflect.DeepEqual(top.Items[200], and(b, not(c))) {
		t.Errorf("ParseQuery con 200 grupos dio un árbol distinto del esperado")
	}
}

func TestEveryValidTagCanBeQueried(t *testing.T) {
	for _, tag := range []string{"foto", "año-2024", "c++", "notas", "android", "or_2", "FOTO"} {
		normalized, err := NormalizeTag(tag)
		if err != nil {
			t.Fatalf("NormalizeTag(%q): %v", tag, err)
		}
		got, err := ParseQuery(tag)
		if err != nil || got != (Tag{Name: normalized}) {
			t.Errorf("ParseQuery(%q) = %#v, %v; se esperaba la etiqueta %q", tag, got, err, normalized)
		}
	}
}

func expectInvalidQuery(t *testing.T, text string) {
	t.Helper()
	got, err := ParseQuery(text)
	if NameOf(err) != api.InvalidQuery {
		shown := text
		if len(shown) > 40 {
			shown = shown[:40] + "..."
		}
		t.Errorf("ParseQuery(%q) = %#v, %v; se esperaba %s", shown, got, err, api.InvalidQuery)
	}
}
