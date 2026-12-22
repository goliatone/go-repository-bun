package repository

import (
	"bytes"
	"context"
	"database/sql"
	"reflect"
	"time"

	"github.com/google/uuid"
)

// Keep a separate snapshot so a mapper cannot change what the verifier
// compares. Nil is SQL NULL and must not compare equal to an empty BLOB.
type storedPair struct{ value, index []byte }

func (p *storagePlan) pair(row any) storedPair {
	v := reflect.ValueOf(row)
	out := storedPair{value: bytes.Clone(v.FieldByName(p.secret.field).Bytes())}
	if p.secret.index != "" {
		out.index = bytes.Clone(v.FieldByName(p.secret.field + "Index").Bytes())
	}
	return out
}

func (p *storagePlan) validPair(pair storedPair) bool {
	if pair.value == nil {
		return p.secret.nullable && pair.index == nil
	}
	if len(pair.value) == 0 || len(pair.value) > p.secret.max+4096 {
		return false
	}
	if p.secret.index == "" {
		return pair.index == nil
	}
	return len(pair.index) == 32
}

// Observe the generated mapper's own authenticated open and exact index
// computation. Only the mapper knows how to construct the logical binding.
type pairCodec struct {
	FieldCodec
	policy                 string
	pair                   storedPair
	opened, sealed, failed bool
}

func (c *pairCodec) SealField(ctx context.Context, policy string, b, v []byte) ([]byte, error) {
	if policy != c.policy || c.sealed || c.opened {
		c.failed = true
		return nil, Invalid
	}
	out, err := c.FieldCodec.SealField(ctx, policy, b, v)
	c.sealed = true
	c.failed = c.failed || err != nil || out == nil
	c.pair.value = bytes.Clone(out)
	return out, err
}
func (c *pairCodec) OpenField(ctx context.Context, policy string, b, v []byte) ([]byte, error) {
	if policy != c.policy || c.opened || c.sealed {
		c.failed = true
		return nil, Invalid
	}
	out, err := c.FieldCodec.OpenField(ctx, policy, b, v)
	c.opened = true
	c.failed = c.failed || err != nil || v == nil
	c.pair.value = bytes.Clone(v)
	return out, err
}
func (c *pairCodec) IndexField(ctx context.Context, policy string, lookup []byte) ([]byte, error) {
	if policy != c.policy || c.pair.index != nil {
		c.failed = true
		return nil, Invalid
	}
	out, err := c.FieldCodec.IndexField(ctx, policy, lookup)
	c.failed = c.failed || err != nil || len(out) != 32
	c.pair.index = bytes.Clone(out)
	return out, err
}

func (r *protectedRepo[T, R]) checkPolicy(ctx context.Context) error {
	c := r.plan.secret
	return r.codec.CheckPolicy(ctx, c.policy, c.index != "")
}

func (r *protectedRepo[T, R]) encode(ctx context.Context, w protectedWrite[T]) (R, error) {
	var zero R
	if err := r.checkPolicy(ctx); err != nil {
		return zero, err
	}
	probe := &pairCodec{FieldCodec: r.codec, policy: r.plan.secret.policy}
	scope := w.predicate.scope
	input := w.value
	detachFields(reflect.ValueOf(&input).Elem())
	row, err := r.mapper.Encode(ctx, probe, scope, input, w.selection)
	if err != nil {
		return zero, err
	}
	if err = ctx.Err(); err != nil {
		return zero, err
	}
	v := reflect.ValueOf(&row).Elem()
	if rowID(v) != w.id || v.FieldByName("Assign"+r.plan.secret.field).Bool() != w.selection.MRN {
		return zero, Invalid
	}
	if !stampOwner(v.FieldByName("Namespace"), scope.Namespace) || !stampOwner(v.FieldByName("Group"), scope.Group) {
		return zero, Denied
	}
	pair := r.plan.pair(row)
	if probe.failed || probe.opened || !reflect.DeepEqual(probe.pair, pair) {
		return zero, Invalid
	}
	if !r.assignmentMatches(w, pair) {
		return zero, Invalid
	}
	return row, nil
}

func (r *protectedRepo[T, R]) assignmentMatches(w protectedWrite[T], pair storedPair) bool {
	if !w.selection.MRN {
		return pair.value == nil && pair.index == nil
	}
	if !r.plan.validPair(pair) {
		return false
	}
	null, ok := r.plan.domainNull(w.value)
	return (ok || w.selection.Clear) && (w.selection.Clear || null) == (pair.value == nil)
}

// The enrolled shape admits pointers, byte slices and acyclic embedded
// structs. Detach their backing storage before invoking the application mapper.
func detachFields(model reflect.Value) {
	for i := range model.NumField() {
		field := model.Field(i)
		switch field.Kind() {
		case reflect.Pointer:
			if field.IsNil() {
				continue
			}
			copied := reflect.New(field.Type().Elem())
			copied.Elem().Set(field.Elem())
			field.Set(copied)
			field = field.Elem()
		case reflect.Slice:
			field.SetBytes(bytes.Clone(field.Bytes()))
		}
		if model.Type().Field(i).Anonymous {
			detachFields(field)
		}
	}
}

func stampOwner(field reflect.Value, want string) bool {
	if field.String() != "" && field.String() != want {
		return false
	}
	field.SetString(want)
	return true
}

func (p *storagePlan) domainNull(model any) (bool, bool) {
	field, err := reflect.ValueOf(model).FieldByIndexErr(p.secret.path)
	if err != nil {
		return false, false
	}
	switch field.Kind() {
	case reflect.Pointer, reflect.Slice:
		return field.IsNil(), true
	case reflect.Struct:
		if value, ok := field.Interface().(sql.NullString); ok {
			return !value.Valid, true
		}
	}
	return false, true
}

func (r *protectedRepo[T, R]) verifyRow(ctx context.Context, w protectedWrite[T], row R, expected storedPair) (T, error) {
	want := rowExpectation{w.predicate.scope, w.id, w.revision + 1, w.deletedAt}
	result, err := r.decodeRow(ctx, row, want, expected)
	if err != nil || expected.value == nil || !w.selection.MRN {
		return result, err
	}
	a := reflect.ValueOf(result).FieldByIndex(r.plan.secret.path)
	b := reflect.ValueOf(w.value).FieldByIndex(r.plan.secret.path)
	if !reflect.DeepEqual(a.Interface(), b.Interface()) {
		var zero T
		return zero, Invalid
	}
	return result, nil
}

type rowExpectation struct {
	scope     Scope
	id        uuid.UUID
	revision  int64
	deletedAt time.Time
}

func (r *protectedRepo[T, R]) decodeRow(ctx context.Context, row R, want rowExpectation, expected storedPair) (T, error) {
	var zero T
	v := reflect.ValueOf(row)
	scope := want.scope
	if rowID(v) != want.id || v.FieldByName("Namespace").String() != scope.Namespace || v.FieldByName("Group").String() != scope.Group {
		return zero, Invalid
	}
	if !r.plan.stateMatches(v, want.revision, want.deletedAt) {
		return zero, Invalid
	}
	if !r.plan.validPair(expected) || !reflect.DeepEqual(r.plan.pair(row), expected) {
		return zero, Invalid
	}
	probe := &pairCodec{FieldCodec: r.codec, policy: r.plan.secret.policy}
	result, err := r.mapper.Decode(ctx, probe, scope, row)
	if err != nil {
		return zero, err
	}
	if err = ctx.Err(); err != nil {
		return zero, err
	}
	if probe.failed || probe.sealed || !reflect.DeepEqual(probe.pair, expected) {
		return zero, Invalid
	}
	if !r.decodedMatches(want, result, expected) {
		return zero, Invalid
	}
	return result, nil
}

func (p *storagePlan) stateMatches(v reflect.Value, revision int64, deleted time.Time) bool {
	if p.revision != "" && v.FieldByName("Revision").Int() != revision {
		return false
	}
	if p.deleted == "" {
		return true
	}
	field := v.FieldByName("DeletedAt")
	if deleted.IsZero() {
		return field.IsNil()
	}
	stamp, ok := field.Interface().(*time.Time)
	return ok && stamp != nil && stamp.Equal(deleted)
}

func (r *protectedRepo[T, R]) decodedMatches(w rowExpectation, result T, expected storedPair) bool {
	v := reflect.ValueOf(result)
	scope := w.scope
	if rowID(v) != w.id || !r.plan.stateMatches(v, w.revision, w.deletedAt) {
		return false
	}
	group := v.FieldByName("Group")
	if group.IsNil() || group.Elem().String() != scope.Group {
		return false
	}
	ns := v.FieldByName("Namespace")
	if ns.IsValid() && (ns.IsNil() || ns.Elem().String() != scope.Namespace) {
		return false
	}
	null, ok := r.plan.domainNull(result)
	return ok && null == (expected.value == nil)
}
