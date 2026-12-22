package repository

import (
	"reflect"
	"strconv"
	"strings"

	"github.com/goliatone/go-errors"
)

func legacyModelError() error {
	return errors.NewValidation("repository configuration invalid", errors.FieldError{
		Field: "model", Message: "encrypt declarations require a checked repository",
	})
}

// Classify types, never values. A nil embedding still contributes fields.
// Follow mapped structs (including named embeds and relations) once per type.
func blocksLegacyModel(t reflect.Type) bool {
	seen := make(map[reflect.Type]bool)
	var visit func(reflect.Type) bool
	visit = func(t reflect.Type) bool {
		if t == nil || seen[t] {
			return false
		}
		seen[t] = true
		switch t.Kind() {
		case reflect.Pointer, reflect.Slice, reflect.Array, reflect.Map:
			return visit(t.Elem())
		case reflect.Struct:
			for i := range t.NumField() {
				f := t.Field(i)
				if (!f.IsExported() && !f.Anonymous) || f.Tag.Get("bun") == "-" {
					continue
				}
				if blocksLegacyTag(string(f.Tag)) || visit(f.Type) {
					return true
				}
			}
		}
		return false
	}
	return visit(t)
}

// StructTag.Lookup stops at the first match. Inspect the complete declaration
// so a skip cannot mask a duplicate, malformed or escaped value. Do not parse
// unrelated tags on models that have no mention of the reserved key.
func blocksLegacyTag(raw string) bool {
	if !strings.Contains(raw, "encrypt") {
		return false
	}
	seen := false
	for raw = strings.TrimLeft(raw, " "); raw != ""; raw = strings.TrimLeft(raw, " ") {
		key, rest, ok := strings.Cut(raw, ":")
		if !ok || key == "" || strings.ContainsAny(key, " \t\n\r\"") || !strings.HasPrefix(rest, "\"") {
			return true
		}
		quoted, err := strconv.QuotedPrefix(rest)
		if err != nil {
			return true
		}
		raw = rest[len(quoted):]
		if raw != "" && raw[0] != ' ' {
			return true
		}
		if key == "encrypt" {
			if seen || quoted != `"-"` {
				return true
			}
			seen = true
		}
	}
	return false
}

// Only interface-typed repositories can change concrete models after setup.
// Check the actual records, including every bulk element, before any mutation.
func (r *repo[T]) deniesLegacy(records ...T) bool {
	if r.legacyBlocked || reflect.TypeFor[T]().Kind() != reflect.Interface {
		return r.legacyBlocked
	}
	if len(records) == 0 && r.handlers.NewRecord != nil {
		return blocksLegacyModel(reflect.TypeOf(r.handlers.NewRecord()))
	}
	for _, record := range records {
		if blocksLegacyModel(reflect.TypeOf(record)) {
			return true
		}
	}
	return false
}

// Do not invoke a factory for a blocked type. For interface models, inspect
// the same record that Bun will receive, even if the factory changes types.
func (r *repo[T]) legacyRecord() (T, error) {
	var zero T
	if r.legacyBlocked {
		return zero, legacyModelError()
	}
	record := r.handlers.NewRecord()
	if r.deniesLegacy(record) {
		return zero, legacyModelError()
	}
	return record, nil
}
