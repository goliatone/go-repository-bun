package repository

import (
	"context"
	"database/sql"
	"reflect"

	"github.com/google/uuid"
	"github.com/uptrace/bun"
)

// ProtectedPage accepts one mapped, ordinary Go field name. ID breaks ties.
// List defaults to 25 rows. Get takes one row at the requested offset.
type ProtectedPage struct {
	Limit, Offset int
	OrderBy       string
	Descending    bool
}

func (p *storagePlan) page(pages []ProtectedPage) (ProtectedPage, string, error) {
	var page ProtectedPage
	if len(pages) > 1 {
		return page, "", Unsupported
	}
	if len(pages) == 1 {
		page = pages[0]
	}
	if page.Limit < 0 || page.Offset < 0 {
		return page, "", Invalid
	}
	if page.Limit == 0 {
		page.Limit = legacyDefaultListLimit
	}
	id := quotedColumn(p.id)
	if page.OrderBy == "" {
		page.OrderBy = "ID"
	}
	for _, c := range p.columns {
		if c.field != page.OrderBy || c.policy != "" || c.name == p.group || c.name == p.namespace || c.name == p.deleted {
			continue
		}
		order := " ORDER BY " + quotedColumn(c.name)
		if page.Descending {
			order += " DESC"
		}
		if c.name != p.id {
			order += ", " + id
		}
		return page, order, nil
	}
	return page, "", Unsupported
}

type readSource interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

type scopedRead struct {
	source readSource
	scope  Scope
	query  statement
}

// Only the Tx entry points supply a handle. An explicitly nil handle must
// fail closed instead of accidentally reading outside the caller's transaction.
func (r *protectedRepo[T, R]) prepareRead(ctx context.Context, op string, id uuid.UUID, tx []bun.IDB) (scopedRead, error) {
	var read scopedRead
	var err error
	read.source = r.db.DB
	if len(tx) != 0 {
		read.source, err = borrowedTx(r.db, tx[0])
		if err != nil {
			return read, err
		}
	}
	read.scope, err = r.resolve(ctx, op)
	if err != nil {
		return read, err
	}
	if op == "find_equal" {
		op = "get"
	} // The digest condition is mandatory in findEqual.
	pred, err := r.plan.predicate(read.scope, op, id, 0)
	if err != nil {
		return read, err
	}
	read.query = r.plan.reload(pred)
	return read, r.checkPolicy(ctx)
}

func (r *protectedRepo[T, R]) readRows(ctx context.Context, read scopedRead, bound int, visit func(R) error) (err error) {
	q := read.query
	rows, err := read.source.QueryContext(ctx, q.text, q.args...)
	if err != nil {
		return storageFailure(ctx, err)
	}
	defer func() {
		if e := rows.Close(); err == nil && e != nil {
			err = storageFailure(ctx, e)
		}
	}()
	for n := 0; rows.Next(); n++ {
		if bound > 0 && n >= bound {
			return ErrProtectedOverflow
		}
		var row R
		if err = r.scanRow(ctx, rows, &row); err != nil {
			return err
		}
		if err = visit(row); err != nil {
			return err
		}
	}
	if err = rows.Err(); err != nil {
		return storageFailure(ctx, err)
	}
	return ctx.Err()
}

func (r *protectedRepo[T, R]) decodeVisible(ctx context.Context, s Scope, id uuid.UUID, row R) (T, error) {
	v := reflect.ValueOf(row)
	want := rowExpectation{scope: s, id: rowID(v)}
	if want.id == uuid.Nil || (id != uuid.Nil && id != want.id) {
		var zero T
		return zero, Invalid
	}
	if r.plan.revision != "" {
		want.revision = v.FieldByName("Revision").Int()
	}
	return r.decodeRow(ctx, row, want, r.plan.pair(row))
}

func (r *protectedRepo[T, R]) Get(ctx context.Context, pages ...ProtectedPage) (T, error) {
	return r.get(ctx, "get", "", pages)
}
func (r *protectedRepo[T, R]) GetTx(ctx context.Context, tx bun.IDB, pages ...ProtectedPage) (T, error) {
	return r.get(ctx, "get", "", pages, tx)
}
func (r *protectedRepo[T, R]) GetByID(ctx context.Context, id string) (T, error) {
	return r.get(ctx, "get_by_id", id, nil)
}
func (r *protectedRepo[T, R]) GetByIDTx(ctx context.Context, tx bun.IDB, id string) (T, error) {
	return r.get(ctx, "get_by_id", id, nil, tx)
}

func (r *protectedRepo[T, R]) get(ctx context.Context, op, key string, pages []ProtectedPage, tx ...bun.IDB) (T, error) {
	var zero, result T
	var id uuid.UUID
	page, order, err := r.plan.page(pages)
	if err != nil {
		return zero, err
	}
	if op == "get_by_id" {
		id, err = uuid.Parse(key)
		if err != nil || id == uuid.Nil {
			return zero, Invalid
		}
	}
	read, err := r.prepareRead(ctx, op, id, tx)
	if err != nil {
		return zero, err
	}
	read.query.text += order + " LIMIT 1 OFFSET ?"
	read.query.args = append(read.query.args, page.Offset)
	found := false
	err = r.readRows(ctx, read, 1, func(row R) error {
		found = true
		v, e := r.decodeVisible(ctx, read.scope, id, row)
		result = v
		return e
	})
	if err != nil {
		return zero, err
	}
	if !found {
		return zero, NewRecordNotFound()
	}
	return result, nil
}

func (r *protectedRepo[T, R]) List(ctx context.Context, pages ...ProtectedPage) ([]T, int, error) {
	return r.list(ctx, "list", pages)
}
func (r *protectedRepo[T, R]) ListTx(ctx context.Context, tx bun.IDB, pages ...ProtectedPage) ([]T, int, error) {
	return r.list(ctx, "list", pages, tx)
}
func (r *protectedRepo[T, R]) Count(ctx context.Context) (int, error) {
	_, n, err := r.list(ctx, "count", nil)
	return n, err
}
func (r *protectedRepo[T, R]) CountTx(ctx context.Context, tx bun.IDB) (int, error) {
	_, n, err := r.list(ctx, "count", nil, tx)
	return n, err
}

// A single cursor keeps the window and total in one snapshot. Every row
// contributing to the total must authenticate, even outside the window.
func (r *protectedRepo[T, R]) list(ctx context.Context, op string, pages []ProtectedPage, tx ...bun.IDB) ([]T, int, error) {
	page, order, err := r.plan.page(pages)
	if err != nil {
		return nil, 0, err
	}
	read, err := r.prepareRead(ctx, op, uuid.Nil, tx)
	if err != nil {
		return nil, 0, err
	}
	if op == "list" {
		read.query.text += order
	}
	values := []T{}
	total := 0
	err = r.readRows(ctx, read, 0, func(row R) error {
		value, e := r.decodeVisible(ctx, read.scope, uuid.Nil, row)
		if e != nil {
			return e
		}
		if op == "list" && total >= page.Offset && len(values) < page.Limit {
			values = append(values, value)
		}
		total++
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	return values, total, nil
}
