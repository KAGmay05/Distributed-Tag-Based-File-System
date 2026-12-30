package model

import (
	"fmt"
	"slices"
	"strings"

	"tagfs/internal/api"
)

const (
	maxQueryDepth  = 100
	maxQueryTokens = 1000
)

type Expr interface {
	isExpr()
}

type Tag struct {
	Name string
}

type Not struct {
	Item Expr
}

type And struct {
	Items []Expr
}

type Or struct {
	Items []Expr
}

func (Tag) isExpr() {}
func (Not) isExpr() {}
func (And) isExpr() {}
func (Or) isExpr()  {}

var parentheses = strings.NewReplacer("(", " ( ", ")", " ) ")

func tokenize(text string) []string {
	return strings.Fields(parentheses.Replace(text))
}

func ParseQuery(text string) (Expr, error) {
	tokens := tokenize(text)
	if len(tokens) > maxQueryTokens {
		return nil, invalidQuery("la consulta es demasiado larga: %d símbolos, el máximo es %d", len(tokens), maxQueryTokens)
	}
	p := &parser{tokens: tokens}
	expr, err := p.or()
	if err != nil {
		return nil, err
	}
	if token, ok := p.peek(); ok {
		return nil, invalidQuery("símbolo inesperado: %q", token)
	}
	if !isBounded(expr) {
		return nil, invalidQuery("la consulta necesita una parte positiva: %q", text)
	}
	return expr, nil
}

func isBounded(expr Expr) bool {
	switch e := expr.(type) {
	case Tag:
		return true
	case And:
		for _, item := range e.Items {
			if isBounded(item) {
				return true
			}
		}
		return false
	case Or:
		for _, item := range e.Items {
			if !isBounded(item) {
				return false
			}
		}
		return true
	}
	return false
}

func Matches(expr Expr, tags []string) bool {
	switch e := expr.(type) {
	case Tag:
		return slices.Contains(tags, e.Name)
	case Not:
		return !Matches(e.Item, tags)
	case And:
		for _, item := range e.Items {
			if !Matches(item, tags) {
				return false
			}
		}
		return true
	case Or:
		for _, item := range e.Items {
			if Matches(item, tags) {
				return true
			}
		}
		return false
	}
	panic(fmt.Sprintf("expresión desconocida: %#v", expr))
}

func Candidates(expr Expr, lookup func(tag string) map[string]bool) map[string]bool {
	switch e := expr.(type) {
	case Tag:
		found := make(map[string]bool)
		for fileID := range lookup(e.Name) {
			found[fileID] = true
		}
		return found
	case Or:
		union := make(map[string]bool)
		for _, item := range e.Items {
			for fileID := range Candidates(item, lookup) {
				union[fileID] = true
			}
		}
		return union
	case And:
		var common map[string]bool
		for _, item := range e.Items {
			if !isBounded(item) {
				continue
			}
			found := Candidates(item, lookup)
			if common == nil {
				common = found
				continue
			}
			for fileID := range common {
				if !found[fileID] {
					delete(common, fileID)
				}
			}
		}
		return common
	}
	panic(fmt.Sprintf("Candidates necesita una consulta que haya pasado por ParseQuery: %#v", expr))
}

type parser struct {
	tokens   []string
	position int
	depth    int
}

func (p *parser) or() (Expr, error) {
	if err := p.enter(); err != nil {
		return nil, err
	}
	defer p.leave()
	items, err := p.sequence("or", p.and)
	if err != nil {
		return nil, err
	}
	if len(items) == 1 {
		return items[0], nil
	}
	return Or{Items: items}, nil
}

func (p *parser) and() (Expr, error) {
	items, err := p.sequence("and", p.not)
	if err != nil {
		return nil, err
	}
	if len(items) == 1 {
		return items[0], nil
	}
	return And{Items: items}, nil
}

func (p *parser) not() (Expr, error) {
	if !p.accept("not") {
		return p.atom()
	}
	if err := p.enter(); err != nil {
		return nil, err
	}
	defer p.leave()
	item, err := p.not()
	if err != nil {
		return nil, err
	}
	return Not{Item: item}, nil
}

func (p *parser) atom() (Expr, error) {
	token, ok := p.next()
	if !ok {
		return nil, invalidQuery("la consulta está incompleta")
	}
	if token == "(" {
		expr, err := p.or()
		if err != nil {
			return nil, err
		}
		if closing, _ := p.next(); closing != ")" {
			return nil, invalidQuery("falta un ')'")
		}
		return expr, nil
	}
	name, err := NormalizeTag(token)
	if err != nil {
		return nil, invalidQuery("símbolo inesperado: %q", token)
	}
	return Tag{Name: name}, nil
}

func (p *parser) sequence(keyword string, next func() (Expr, error)) ([]Expr, error) {
	first, err := next()
	if err != nil {
		return nil, err
	}
	items := []Expr{first}
	for p.accept(keyword) {
		item, err := next()
		if err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, nil
}

func (p *parser) peek() (string, bool) {
	if p.position < len(p.tokens) {
		return p.tokens[p.position], true
	}
	return "", false
}

func (p *parser) next() (string, bool) {
	token, ok := p.peek()
	if ok {
		p.position++
	}
	return token, ok
}

func (p *parser) accept(keyword string) bool {
	token, ok := p.peek()
	if ok && strings.ToLower(token) == keyword {
		p.position++
		return true
	}
	return false
}

func (p *parser) enter() error {
	p.depth++
	if p.depth > maxQueryDepth {
		return invalidQuery("la consulta está demasiado anidada")
	}
	return nil
}

func (p *parser) leave() {
	p.depth--
}

func invalidQuery(format string, args ...any) error {
	return Errorf(api.InvalidQuery, format, args...)
}
