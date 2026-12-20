package model

import (
	"maps"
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

func TestParseRejectsAQueryThatWouldBlockMeta(t *testing.T) {
	// n etiquetas unidas por OR son 2n-1 símbolos.
	longest := strings.Repeat("a OR ", maxQueryTokens/2-1) + "a"
	if _, err := ParseQuery(longest); err != nil {
		t.Errorf("una consulta de %d símbolos no se aceptó: %v", maxQueryTokens-1, err)
	}
	expectInvalidQuery(t, longest+" OR a")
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

func TestParseRejectsQueriesWithoutPositivePart(t *testing.T) {
	for _, text := range []string{"NOT a", "NOT (a OR b)", "NOT a AND NOT b", "a OR NOT b", "NOT NOT a"} {
		expectInvalidQuery(t, text)
	}
}

func TestMatchesEvaluatesAgainstRealTags(t *testing.T) {
	cases := []struct {
		text string
		tags []string
		want bool
	}{
		{"a", []string{"a"}, true},
		{"a", []string{"b"}, false},
		{"a AND b", []string{"a", "b"}, true},
		{"a AND b", []string{"a"}, false},
		{"a OR b", []string{"b"}, true},
		{"a OR b", []string{"c"}, false},
		{"a AND NOT b", []string{"a"}, true},
		{"a AND NOT b", []string{"a", "b"}, false},
		{"a AND (b OR NOT c)", []string{"a"}, true},
		{"a AND (b OR NOT c)", []string{"a", "c"}, false},
	}
	for _, tc := range cases {
		if got := Matches(mustParse(t, tc.text), tc.tags); got != tc.want {
			t.Errorf("Matches(%q, %q) = %v, se esperaba %v", tc.text, tc.tags, got, tc.want)
		}
	}
}

func TestCandidatesCombineTheIndex(t *testing.T) {
	cases := []struct {
		text string
		want map[string]bool
	}{
		{"a", set("f1", "f2")},
		{"a AND b", set("f2")},
		{"a OR b", set("f1", "f2", "f3")},
		{"a AND (b OR c)", set("f2")},
		{"a OR b AND c", set("f1", "f2")},
		{"desconocida", set()},
		// NOT nunca resta: quien decide es Matches.
		{"a AND NOT b", set("f1", "f2")},
		{"a AND (b OR NOT c)", set("f1", "f2")},
	}
	for _, tc := range cases {
		got := Candidates(mustParse(t, tc.text), lookupIn(testIndex()))
		if !maps.Equal(got, tc.want) {
			t.Errorf("Candidates(%q) = %v, se esperaba %v", tc.text, got, tc.want)
		}
	}
}

func TestCandidatesDoNotChangeTheIndex(t *testing.T) {
	index := testIndex()

	for _, text := range []string{"a AND b", "a OR b", "a AND b AND c", "(a OR b) AND c"} {
		Candidates(mustParse(t, text), lookupIn(index))
	}

	if !reflect.DeepEqual(index, testIndex()) {
		t.Errorf("el índice cambió: %v", index)
	}
}

func TestCandidatesNeverLeaveOutAFileThatMatches(t *testing.T) {
	files := map[string][]string{
		"f1": {"a"}, "f2": {"a", "b", "c"}, "f3": {"b"}, "f4": {"c"},
		"f5": {"a", "c"}, "f6": {"b", "c"}, "f7": {},
	}
	index := map[string]map[string]bool{}
	for fileID, tags := range files {
		for _, tag := range tags {
			if index[tag] == nil {
				index[tag] = map[string]bool{}
			}
			index[tag][fileID] = true
		}
	}

	for _, text := range []string{
		"a", "a AND b", "a OR b AND c", "a AND NOT b", "NOT b AND (a OR c)",
		"a AND (b OR NOT c)", "(a OR b) AND NOT (b AND c)", "c AND NOT a AND NOT b",
	} {
		expr := mustParse(t, text)
		found := Candidates(expr, lookupIn(index))
		for fileID, tags := range files {
			if Matches(expr, tags) && !found[fileID] {
				t.Errorf("%q: %s cumple la consulta pero no está entre los candidatos", text, fileID)
			}
		}
	}
}

func testIndex() map[string]map[string]bool {
	return map[string]map[string]bool{
		"a": set("f1", "f2"),
		"b": set("f2", "f3"),
		"c": set("f2", "f4"),
	}
}

func lookupIn(index map[string]map[string]bool) func(string) map[string]bool {
	return func(tag string) map[string]bool { return index[tag] }
}

func set(fileIDs ...string) map[string]bool {
	found := map[string]bool{}
	for _, fileID := range fileIDs {
		found[fileID] = true
	}
	return found
}

func mustParse(t *testing.T, text string) Expr {
	t.Helper()
	expr, err := ParseQuery(text)
	if err != nil {
		t.Fatalf("ParseQuery(%q): %v", text, err)
	}
	return expr
}
