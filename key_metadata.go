package repository

import (
	"context"
	"reflect"
	"strings"

	"github.com/google/uuid"
	"github.com/uptrace/bun"
	"github.com/uptrace/bun/schema"
)

type keyed[T, K any] struct {
	*reader[T]
	parts     []keyPart
	generate  func() (K, error)
	protected []*schema.Field
}

type keyPart struct {
	field     *schema.Field
	keyIndex  int
	allowZero bool
}

// NewKeyed maps K to the complete primary key of struct T. Use the identical
// scalar type for one column. For composite keys, tag every exported key
// field with its exact bun column name. Field order in K is immaterial.
// Neither the model nor the key may declare protected fields.
func NewKeyed[T, K any](db *bun.DB, options KeyOptions[K]) (Keyed[T, K], error) {
	r, err := newReader[T](db, options.Scopes)
	if err != nil {
		return nil, err
	}
	key := reflect.TypeFor[K]()
	if blocksLegacyModel(key) {
		return nil, ErrInvalidKey
	}
	pks := r.table.PKs
	if len(pks) == 0 || (options.Generate != nil && (len(pks) > 1 || len(options.AllowZero) > 0)) {
		return nil, ErrInvalidKey
	}
	parts, err := bindKey(pks, key, options.AllowZero)
	if err != nil {
		return nil, err
	}
	protected := append([]*schema.Field(nil), pks...)
	for _, s := range r.scopes {
		if f := r.columns[s.Column]; !f.IsPK {
			protected = append(protected, f)
		}
	}
	return &keyed[T, K]{reader: r, parts: parts, generate: options.Generate, protected: protected}, nil
}

func bindKey(pks []*schema.Field, key reflect.Type, allowZero []string) ([]keyPart, error) {
	indexes := make(map[string]int)
	if len(pks) > 1 {
		if key.Kind() != reflect.Struct || key.NumField() != len(pks) {
			return nil, ErrInvalidKey
		}
		for i := 0; i < key.NumField(); i++ {
			f := key.Field(i)
			name, _, _ := strings.Cut(f.Tag.Get("bun"), ",")
			if _, dup := indexes[name]; dup || !f.IsExported() || !sqlIdentifierPattern.MatchString(name) {
				return nil, ErrInvalidKey
			}
			indexes[name] = i
		}
	}
	zeros := make(map[string]bool)
	for _, name := range allowZero {
		if zeros[name] {
			return nil, ErrInvalidKey
		}
		zeros[name] = true
	}
	parts := make([]keyPart, 0, len(pks))
	for _, f := range pks {
		typ := key
		index := -1
		if len(pks) > 1 {
			i, ok := indexes[f.Name]
			if !ok {
				return nil, ErrInvalidKey
			}
			index, typ = i, key.Field(i).Type
		}
		if !validKeyField(f, typ, zeros[f.Name]) {
			return nil, ErrInvalidKey
		}
		parts = append(parts, keyPart{f, index, zeros[f.Name]})
		delete(zeros, f.Name)
	}
	if len(zeros) != 0 {
		return nil, ErrInvalidKey
	}
	return parts, nil
}

func validKeyField(f *schema.Field, typ reflect.Type, allowZero bool) bool {
	if len(f.Index) != 1 || f.StructField.Type != typ || f.AutoIncrement || f.Identity || isExpression(typ) {
		return false
	}
	if integer(typ) {
		return !allowZero || (!f.NullZero && f.SQLDefault == "")
	}
	return !allowZero && (typ.Kind() == reflect.String || typ == reflect.TypeFor[uuid.UUID]())
}

func integer(typ reflect.Type) bool {
	return typ.Kind() >= reflect.Int && typ.Kind() <= reflect.Uint64
}

func (p keyPart) valid(v reflect.Value) bool {
	if v.Kind() == reflect.String {
		return strings.TrimSpace(v.String()) != ""
	}
	return p.allowZero || !v.IsZero()
}

func (r *keyed[T, K]) conditions(ctx context.Context, op ScopeOperation, key K) (restrictions, error) {
	predicates, err := r.ownership(ctx, op)
	if err != nil {
		return nil, err
	}
	for _, p := range r.parts {
		v := reflect.ValueOf(key)
		if p.keyIndex >= 0 {
			v = v.Field(p.keyIndex)
		}
		if !p.valid(v) {
			return nil, ErrInvalidKey
		}
		predicates = append(predicates, restriction{p.field.Name, v.Interface()})
	}
	return predicates, nil
}

func (r *keyed[T, K]) prepare(ctx context.Context, record *T) error {
	owners, err := r.ownership(ctx, ScopeOperationInsert)
	if err != nil {
		return err
	}
	row := reflect.ValueOf(record).Elem()
	for _, owner := range owners {
		v := r.columns[owner.column].Value(row)
		if ownerValue(v) != owner.value {
			return ErrRequiredScope
		}
	}
	for _, p := range r.parts {
		v := p.field.Value(row)
		if r.generate != nil && v.IsZero() {
			key, e := r.generate()
			if e != nil {
				return e
			}
			v.Set(reflect.ValueOf(key))
		}
		if !p.valid(v) {
			return ErrInvalidKey
		}
	}
	return nil
}

func ownerValue(v reflect.Value) string {
	if id, ok := v.Interface().(uuid.UUID); ok {
		value, _ := nonNilUUIDString(id)
		return value
	}
	return v.String()
}
