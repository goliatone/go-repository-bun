package repository

import (
	"database/sql"
	"encoding/json"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
)

// StorageMapping names the main SQLite table and the logical model version.
// Fields contains one entry per protected leaf in the generated descriptor.
type StorageMapping struct {
	Table, Model, DefaultPolicy string
	Fields                      []StorageField
}

// StorageField keeps logical identity independent of the physical column.
// Unique opts into namespace-wide uniqueness for an exact.v1 index.
type StorageField struct {
	Path, ID, Column, Normalizer string
	Max                          int
	Unique                       bool
}

type storageColumn struct {
	path                      []int
	field                     string
	name, kind, index, policy string
	nullable, unique          bool
	max                       int
}

type storagePlan struct {
	secret     storageColumn
	projection string
	table      string

	columns                                 []storageColumn
	id, namespace, group, revision, deleted string
	schema                                  ProtectedSchema
}

var policyPattern = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_.-]{0,254}$`)

func validLogicalID(s string) bool {
	return s != "" && len(s) <= 255 && utf8.ValidString(s) && strings.TrimSpace(s) == s && !strings.ContainsRune(s, 0)
}

func validColumn(s string) bool {
	return len(s) <= 255 && sqlIdentifierPattern.MatchString(s)
}

// Only value models and flat generated rows are supported. Reject model
// callbacks before handing anything to Bun's model registry.
func plainModel(t reflect.Type) bool {
	if t.Kind() != reflect.Struct {
		return false
	}
	ptr := reflect.PointerTo(t)
	for i := range ptr.NumMethod() {
		name := ptr.Method(i).Name
		if strings.HasPrefix(name, "Before") || strings.HasPrefix(name, "After") || name == "AppendQuery" || name == "Scan" || name == "Value" {
			return false
		}
	}
	return true
}

type storageBuilder struct {
	plan          storagePlan
	row           map[string]reflect.StructField
	fields        map[string]StorageField
	names         map[string]bool
	defaultPolicy string
	signature     [][3]string
}

func buildStorage[T, R any](mapping StorageMapping) (*storagePlan, error) {
	model, row := reflect.TypeFor[T](), reflect.TypeFor[R]()
	if !plainModel(model) || !plainModel(row) || model == row {
		return nil, Unsupported
	}
	fields, err := mapping.byPath()
	if err != nil {
		return nil, err
	}
	b := storageBuilder{
		plan:          storagePlan{table: mapping.Table},
		row:           make(map[string]reflect.StructField),
		fields:        fields,
		names:         make(map[string]bool),
		defaultPolicy: mapping.DefaultPolicy,
	}
	for i := range row.NumField() {
		f := row.Field(i)
		if f.Anonymous || !f.IsExported() {
			return nil, Config
		}
		b.row[f.Name] = f
	}
	if err = b.walk(model, "", make(map[reflect.Type]bool)); err != nil {
		return nil, err
	}
	if b.plan.id == "" || b.plan.group == "" || len(b.fields) != 0 {
		return nil, Config
	}
	if b.plan.namespace == "" {
		b.plan.namespace = "namespace"
		if !b.take("Namespace", reflect.TypeFor[string](), "namespace") {
			return nil, Config
		}
		b.plan.columns = append(b.plan.columns, storageColumn{name: "namespace", field: "Namespace", kind: "TEXT"})
	}
	if len(b.row) != 0 {
		return nil, Config
	}
	return b.finish(mapping, model, row)
}
func (b *storageBuilder) finish(mapping StorageMapping, model, row reflect.Type) (*storagePlan, error) {
	var err error
	secret, ok := model.FieldByName(b.plan.secret.field)
	if !ok {
		return nil, Config
	}
	b.plan.secret.path = secret.Index
	var projection []string
	for _, col := range b.plan.columns {
		projection = append(projection, quotedColumn(col.name))
		if col.index != "" {
			projection = append(projection, quotedColumn(col.index))
		}
	}
	b.plan.projection = strings.Join(projection, ", ")
	b.plan.schema, err = b.plan.describe(mapping, model, row, b.signature)
	return &b.plan, err
}

func (mapping StorageMapping) byPath() (map[string]StorageField, error) {
	if !validColumn(mapping.Table) || strings.HasPrefix(strings.ToLower(mapping.Table), "sqlite_") || strings.EqualFold(mapping.Table, markerTable) || !validLogicalID(mapping.Model) || len(mapping.Fields) == 0 {
		return nil, Config
	}
	fields := make(map[string]StorageField)
	ids := make(map[string]bool)
	for _, m := range mapping.Fields {
		if !validLogicalID(m.ID) || ids[m.ID] || !validColumn(m.Column) || m.Max < 1 || m.Max > 1<<20 {
			return nil, Config
		}
		if _, exists := fields[m.Path]; exists {
			return nil, Config
		}
		fields[m.Path] = m
		ids[m.ID] = true
	}
	return fields, nil
}

// take accounts for every physical column exactly once, including companions.
// Generated row tags may contain only the column name, never Bun expressions.
func (b *storageBuilder) take(name string, t reflect.Type, column string) bool {
	f, ok := b.row[name]
	if !ok || f.Type != t || string(f.Tag) != `bun:"`+column+`"` {
		return false
	}
	delete(b.row, name)
	if column == "-" {
		return t == reflect.TypeFor[bool]()
	}
	key := strings.ToLower(column)
	if !validColumn(column) || b.names[key] {
		return false
	}
	b.names[key] = true
	return true
}

func (b *storageBuilder) walk(t reflect.Type, prefix string, stack map[reflect.Type]bool) error {
	if stack[t] || !plainModel(t) {
		return Unsupported
	}
	stack[t] = true
	defer delete(stack, t)
	for i := range t.NumField() {
		f := t.Field(i)
		if !f.IsExported() {
			return Unsupported
		}
		path := prefix + f.Name
		b.signature = append(b.signature, [3]string{path, f.Type.String(), string(f.Tag)})
		if f.Anonymous {
			if blocksLegacyTag(string(f.Tag)) || f.Tag.Get("bun") != "" {
				return Config
			}
			nested := f.Type
			if nested.Kind() == reflect.Pointer {
				nested = nested.Elem()
			}
			if err := b.walk(nested, path+".", stack); err != nil {
				return err
			}
			continue
		}
		col, err := b.column(path, f)
		if err != nil {
			return err
		}
		col.field = f.Name
		if col.policy != "" {
			b.plan.secret = col
		}
		b.plan.columns = append(b.plan.columns, col)
	}
	return nil
}

func (b *storageBuilder) column(path string, f reflect.StructField) (storageColumn, error) {
	var c storageColumn
	tag, valid := protectedTag(string(f.Tag))
	if !valid {
		return c, Config
	}
	c.name = f.Tag.Get("bun")
	m, protected := b.fields[path]
	if protected != (tag != "" && tag != "-") {
		return c, Config
	}
	if protected {
		delete(b.fields, path)
		return b.protected(f, m, tag)
	}
	if c.name == "-" {
		return c, Config
	}
	if c.name == "" {
		c.name = strings.ToLower(f.Name)
	}
	return b.ordinary(path, f, c)
}

func (b *storageBuilder) ordinary(path string, f reflect.StructField, c storageColumn) (storageColumn, error) {
	t := f.Type
	switch f.Name {
	case "ID", "Group", "Namespace", "Revision", "DeletedAt":
		if path != f.Name {
			return c, Config
		}
	}
	switch f.Name {
	case "ID":
		if !isUUIDType(t) {
			return c, Config
		}
		c.kind = "BLOB"
		b.plan.id = c.name
	case "Group", "Namespace":
		if t != reflect.TypeFor[*string]() {
			return c, Config
		}
		t = reflect.TypeFor[string]()
		c.kind = "TEXT"
		if f.Name == "Group" {
			b.plan.group = c.name
		} else {
			b.plan.namespace = c.name
		}
	case "Revision":
		if t != reflect.TypeFor[int64]() {
			return c, Config
		}
		b.plan.revision = c.name
		c.kind = "INTEGER"
	case "DeletedAt":
		if t != reflect.TypeFor[*time.Time]() {
			return c, Config
		}
		b.plan.deleted = c.name
		c.kind, c.nullable = "TEXT", true
	default:
		c.kind, c.nullable = storageType(t)
		if c.kind == "" {
			return c, Unsupported
		}
	}
	if !b.take(f.Name, t, c.name) {
		return c, Config
	}
	return c, nil
}

func isUUIDType(t reflect.Type) bool {
	return t == reflect.TypeFor[[16]byte]() || t == reflect.TypeFor[uuid.UUID]()
}

func storageType(t reflect.Type) (string, bool) {
	switch t {
	case reflect.TypeFor[string](), reflect.TypeFor[time.Time]():
		return "TEXT", false
	case reflect.TypeFor[*string](), reflect.TypeFor[sql.NullString](), reflect.TypeFor[*time.Time]():
		return "TEXT", true
	case reflect.TypeFor[[]byte](), reflect.TypeFor[json.RawMessage]():
		return "BLOB", true
	}
	return "", false
}

// Read the whole struct tag. A duplicate following a skip or an escaped
// spelling must not become a second interpretation of the generated mapping.
func protectedTag(raw string) (string, bool) {
	var value string
	for raw = strings.TrimLeft(raw, " "); raw != ""; raw = strings.TrimLeft(raw, " ") {
		key, rest, ok := strings.Cut(raw, ":")
		if !ok || key == "" || strings.ContainsAny(key, " \t\n\r\"") || !strings.HasPrefix(rest, "\"") {
			return "", false
		}
		q, err := strconv.QuotedPrefix(rest)
		if err != nil {
			return "", false
		}
		raw = rest[len(q):]
		if raw != "" && raw[0] != ' ' {
			return "", false
		}
		if key == "encrypt" {
			if value != "" || len(q) == 2 || strings.Contains(q, "\\") {
				return "", false
			}
			value = q[1 : len(q)-1]
		}
	}
	return value, true
}

func (b *storageBuilder) protected(f reflect.StructField, m StorageField, tag string) (storageColumn, error) {
	kind, nullable := storageType(f.Type)
	c := storageColumn{name: m.Column, kind: "BLOB", nullable: nullable, max: m.Max, unique: m.Unique}
	// The frozen generated selection mask has one data flag. Refuse an
	// unrepresentable selection instead of silently omitting a protected leaf.
	_, selectable := reflect.TypeFor[Selection]().FieldByName(f.Name)
	if !selectable || f.Name == "Clear" || f.Name == "Owner" || f.Name == "Callback" || kind == "" {
		return c, Unsupported
	}
	if declared := f.Tag.Get("bun"); declared != "" && declared != m.Column {
		return c, Config
	}
	searchable, err := b.readOptions(&c, tag)
	if err != nil {
		return c, err
	}
	if !policyPattern.MatchString(c.policy) || !b.take("Assign"+f.Name, reflect.TypeFor[bool](), "-") || !b.take(f.Name, reflect.TypeFor[[]byte](), m.Column) {
		return c, Config
	}
	return b.companion(f, m, c, searchable)
}

func (b *storageBuilder) readOptions(c *storageColumn, tag string) (bool, error) {
	parts := strings.Split(tag, ",")
	if parts[0] != "true" {
		return false, Config
	}
	searchable := false
	for _, part := range parts[1:] {
		key, v, has := strings.Cut(part, "=")
		switch {
		case key == "searchable" && !has && !searchable:
			searchable = true
		case key == "key" && c.policy == "" && policyPattern.MatchString(v):
			c.policy = v
		case key == "index" && c.index == "" && validColumn(v):
			c.index = v
		default:
			return false, Config
		}
	}
	if c.policy == "" {
		c.policy = b.defaultPolicy
	}

	return searchable, nil
}

func (b *storageBuilder) companion(f reflect.StructField, m StorageField, c storageColumn, searchable bool) (storageColumn, error) {
	if !searchable {
		if c.index != "" || m.Normalizer != "" || m.Unique {
			return c, Config
		}
		return c, nil
	}
	if c.index == "" {
		c.index = c.name + "_idx"
	}
	if m.Normalizer != "exact.v1" || (f.Type != reflect.TypeFor[string]() && f.Type != reflect.TypeFor[*string]() && f.Type != reflect.TypeFor[sql.NullString]()) || !b.take(f.Name+"Index", reflect.TypeFor[[]byte](), c.index) {
		return c, Config
	}
	return c, nil
}
