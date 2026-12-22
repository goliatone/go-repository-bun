package repository

import (
	"context"
	"math"
	"reflect"
	"strings"
	"time"

	"github.com/google/uuid"
)

// SingleScope turns trusted authorization results into one mandatory scope.
// Never pick the first of several possible owners.
func SingleScope(scopes ...Scope) (Scope, error) {
	if len(scopes) != 1 || !validOwner(scopes[0].Namespace) || !validOwner(scopes[0].Group) {
		return Scope{}, Denied
	}
	return scopes[0], nil
}

func validOwner(s string) bool {
	return validLogicalID(s) && s != "*" && !strings.ContainsAny(s, "\r\n\t")
}

// No expression, connector, callback or client-supplied column enters the
// predicate. IDs are UUID bytes, not criteria that can change the Bun query.
type protectedPredicate struct {
	scope Scope
	where string
	args  []any
}

func (p *storagePlan) predicate(scope Scope, op string, id uuid.UUID, revision int64) (protectedPredicate, error) {
	if _, err := SingleScope(scope); err != nil {
		return protectedPredicate{}, err
	}
	switch op {
	case "create", "update", "delete", "get_by_id", "verify_deleted":
		if id == uuid.Nil {
			return protectedPredicate{}, Invalid
		}
	case "get", "list", "count":
		if id != uuid.Nil {
			return protectedPredicate{}, Unsupported
		}
	default:
		return protectedPredicate{}, Unsupported
	}
	terms := []string{quotedColumn(p.namespace) + " = ?", quotedColumn(p.group) + " = ?"}
	args := []any{scope.Namespace, scope.Group}
	if id != uuid.Nil {
		terms = append(terms, quotedColumn(p.id)+" = ?")
		args = append(args, id[:])
	}
	if p.revision != "" && (op == "update" || op == "delete") {
		if revision <= 0 {
			return protectedPredicate{}, Invalid
		}
		terms = append(terms, quotedColumn(p.revision)+" = ?")
		args = append(args, revision)
	} else if revision != 0 {
		return protectedPredicate{}, Unsupported
	}
	if p.deleted != "" {
		if op == "verify_deleted" {
			terms = append(terms, quotedColumn(p.deleted)+" IS NOT NULL")
		} else {
			terms = append(terms, quotedColumn(p.deleted)+" IS NULL")
		}
	}
	return protectedPredicate{scope: scope, where: strings.Join(terms, " AND "), args: args}, nil
}

func (r *protectedRepo[T, R]) resolve(ctx context.Context, op string) (Scope, error) {
	if ctx == nil {
		return Scope{}, Config
	}
	if err := ctx.Err(); err != nil {
		return Scope{}, err
	}
	// Legacy named scopes and escape flags cannot be safely translated.
	if scopeConfigFromContext(ctx) != nil {
		return Scope{}, Unsupported
	}
	scope, err := r.scope(ctx, op)
	if err != nil {
		return Scope{}, err
	}
	if err = ctx.Err(); err != nil {
		return Scope{}, err
	}
	return SingleScope(scope)
}

type protectedWrite[T any] struct {
	deletedAt time.Time
	id        uuid.UUID
	revision  int64
	value     T
	predicate protectedPredicate
	selection Selection
}

func (p *storagePlan) validateSelection(op string, sel Selection) error {
	if (op != "create" && op != "update" && op != "delete") || sel.Callback {
		return Unsupported
	}
	if sel.Owner {
		return Denied
	}
	if sel.Clear && (!sel.MRN || !p.secret.nullable) {
		return Invalid
	}
	if op == "create" && !sel.MRN && !p.secret.nullable {
		return Invalid
	}
	return nil
}

// Work on a value copy. The checked model shape uses pointers for optional
// ownership input. Only nil denotes omission. Never overwrite a supplied owner.
func (r *protectedRepo[T, R]) prepareWrite(ctx context.Context, op string, v T, sel Selection) (protectedWrite[T], error) {
	var zero protectedWrite[T]
	if err := r.plan.validateSelection(op, sel); err != nil {
		return zero, err
	}
	scope, err := r.resolve(ctx, op)
	if err != nil {
		return zero, err
	}
	model := reflect.ValueOf(&v).Elem()
	if !ownerMatches(model.FieldByName("Group"), scope.Group) || !ownerMatches(model.FieldByName("Namespace"), scope.Namespace) {
		return zero, Denied
	}
	if r.plan.deleted != "" && !model.FieldByName("DeletedAt").IsNil() {
		return zero, Denied
	}
	return r.identify(op, v, scope, sel)
}

func (r *protectedRepo[T, R]) identify(op string, v T, scope Scope, sel Selection) (protectedWrite[T], error) {
	var zero protectedWrite[T]
	model := reflect.ValueOf(&v).Elem()
	field := model.FieldByName("ID")
	id := rowID(model)
	var err error
	if op == "create" && id == uuid.Nil {
		id, err = uuid.NewRandom()
		if err != nil {
			return zero, err
		}
		field.Set(reflect.ValueOf(id).Convert(field.Type()))
	}
	var revision int64
	if r.plan.revision != "" {
		revision = model.FieldByName("Revision").Int()
		if revision == math.MaxInt64 {
			return zero, Invalid
		}
	}
	pred, err := r.plan.predicate(scope, op, id, revision)
	if err != nil {
		return zero, err
	}
	return protectedWrite[T]{id: id, revision: revision, value: v, predicate: pred, selection: sel}, nil
}

func ownerMatches(field reflect.Value, want string) bool {
	return !field.IsValid() || field.IsNil() || field.Elem().String() == want
}
