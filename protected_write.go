package repository

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"time"

	"github.com/uptrace/bun"
)

const (
	ErrProtectedConflict = protectedError("repository: protected row missing or revision changed")
	ErrProtectedStorage  = protectedError("repository: protected storage operation failed")
)

func storageFailure(ctx context.Context, err error) error {
	if e := ctx.Err(); e != nil {
		return e
	}
	if errors.Is(err, sql.ErrTxDone) {
		return sql.ErrTxDone
	}
	if mapped := MapSQLiteErrors(err); mapped != nil {
		return mapped
	}
	return ErrProtectedStorage
}

func (r *protectedRepo[T, R]) Create(ctx context.Context, v T) (T, error) {
	return r.write(ctx, v, writeOptions{create: true})
}
func (r *protectedRepo[T, R]) CreateTx(ctx context.Context, tx bun.IDB, v T) (T, error) {
	return r.write(ctx, v, writeOptions{create: true, borrowed: true, tx: tx})
}
func (r *protectedRepo[T, R]) CreateSelected(ctx context.Context, v T, s Selection) (T, error) {
	return r.write(ctx, v, writeOptions{create: true, selected: &s})
}
func (r *protectedRepo[T, R]) CreateSelectedTx(ctx context.Context, tx bun.IDB, v T, s Selection) (T, error) {
	return r.write(ctx, v, writeOptions{create: true, selected: &s, borrowed: true, tx: tx})
}
func (r *protectedRepo[T, R]) Update(ctx context.Context, v T) (T, error) {
	return r.write(ctx, v, writeOptions{})
}
func (r *protectedRepo[T, R]) UpdateTx(ctx context.Context, tx bun.IDB, v T) (T, error) {
	return r.write(ctx, v, writeOptions{borrowed: true, tx: tx})
}
func (r *protectedRepo[T, R]) UpdateSelected(ctx context.Context, v T, s Selection) (T, error) {
	return r.write(ctx, v, writeOptions{selected: &s})
}
func (r *protectedRepo[T, R]) UpdateSelectedTx(ctx context.Context, tx bun.IDB, v T, s Selection) (T, error) {
	return r.write(ctx, v, writeOptions{selected: &s, borrowed: true, tx: tx})
}
func (r *protectedRepo[T, R]) Delete(ctx context.Context, v T) error {
	return r.remove(ctx, v, writeOptions{})
}
func (r *protectedRepo[T, R]) DeleteTx(ctx context.Context, tx bun.IDB, v T) error {
	return r.remove(ctx, v, writeOptions{borrowed: true, tx: tx})
}

type writeOptions struct {
	create, borrowed bool
	selected         *Selection
	tx               bun.IDB
}

func borrowedTx(db *bun.DB, source bun.IDB) (*sql.Tx, error) {
	var tx bun.Tx
	switch v := source.(type) {
	case bun.Tx:
		tx = v
	case *bun.Tx:
		if v == nil {
			return nil, Denied
		}
		tx = *v
	default:
		return nil, Denied
	}
	if tx.Tx == nil || tx.NewSelect().DB() != db {
		return nil, Denied
	}
	return tx.Tx, nil
}

// Only the owner begins, commits or rolls back. Keep results private until
// commit succeeds, and propagate every borrowed failure to the outer owner.
func (o writeOptions) run(ctx context.Context, db *bun.DB, work func(*sql.Tx) error) error {
	if o.borrowed {
		tx, err := borrowedTx(db, o.tx)
		if err != nil {
			return err
		}
		if err = work(tx); err != nil {
			return err
		}
		return ctx.Err()
	}
	var operationErr error
	err := db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		operationErr = work(tx.Tx)
		if operationErr == nil {
			operationErr = ctx.Err()
		}
		return operationErr
	})
	if operationErr != nil {
		return operationErr
	}
	if err != nil {
		return storageFailure(ctx, err)
	}
	return nil
}

func (r *protectedRepo[T, R]) write(ctx context.Context, v T, o writeOptions) (T, error) {
	var zero, result T
	op := "update"
	if o.create {
		op = "create"
	}
	sel := Selection{MRN: true}
	if o.selected != nil {
		sel = *o.selected
	}
	w, err := r.prepareWrite(ctx, op, v, sel)
	if err != nil {
		return zero, err
	}
	if o.borrowed {
		if _, err = borrowedTx(r.db, o.tx); err != nil {
			return zero, err
		}
	}
	row, err := r.encode(ctx, w)
	if err != nil {
		return zero, err
	}
	q, err := r.writeStatement(row, w, o)
	if err != nil {
		return zero, err
	}
	err = o.run(ctx, r.db, func(tx *sql.Tx) error {
		expected := r.plan.pair(row)
		if !o.create && !sel.MRN {
			prior, readErr := r.prior(ctx, tx, w)
			if readErr != nil {
				return readErr
			}
			expected = r.plan.pair(prior)
		}
		var verifyErr error
		result, verifyErr = r.verifyMutation(ctx, tx, w, q, expected)
		return verifyErr
	})
	if err != nil {
		return zero, err
	}
	return result, nil
}

func (r *protectedRepo[T, R]) writeStatement(row R, w protectedWrite[T], o writeOptions) (statement, error) {
	a := r.plan.assignments(reflect.ValueOf(row), o.create, o.selected != nil, w.selection.MRN)
	return r.plan.mutation(a, o.create, w.predicate)
}

func (r *protectedRepo[T, R]) verifyMutation(ctx context.Context, tx *sql.Tx, w protectedWrite[T], q statement, expected storedPair) (T, error) {
	var zero T
	returned, err := r.one(ctx, tx, q)
	if errors.Is(err, sql.ErrNoRows) {
		return zero, r.noMatch()
	}
	if err != nil {
		return zero, err
	}
	if _, err = r.verifyRow(ctx, w, returned, expected); err != nil {
		return zero, err
	}
	// SQLite RETURNING precedes AFTER triggers. Do not reuse the old revision
	// guard: inspect the current revision of the scoped ID after the statement.
	op := "get_by_id"
	if !w.deletedAt.IsZero() {
		op = "verify_deleted"
	}
	pred, err := r.plan.predicate(w.predicate.scope, op, w.id, 0)
	if err != nil {
		return zero, err
	}
	final, err := r.one(ctx, tx, r.plan.reload(pred))
	if errors.Is(err, sql.ErrNoRows) {
		return zero, Invalid
	}
	if err != nil {
		return zero, err
	}
	return r.verifyRow(ctx, w, final, expected)
}

func (r *protectedRepo[T, R]) remove(ctx context.Context, v T, o writeOptions) error {
	w, err := r.prepareWrite(ctx, "delete", v, Selection{})
	if err != nil {
		return err
	}
	return o.run(ctx, r.db, func(tx *sql.Tx) error {
		if r.plan.deleted != "" {
			return r.softDelete(ctx, tx, w)
		}
		if e := r.checkPolicy(ctx); e != nil {
			return e
		}
		q := "DELETE FROM " + r.plan.tableSQL() + " WHERE " + w.predicate.where
		res, e := tx.ExecContext(ctx, q, w.predicate.args...)
		if e != nil {
			return storageFailure(ctx, e)
		}
		n, e := res.RowsAffected()
		if e != nil {
			return storageFailure(ctx, e)
		}
		if n == 0 {
			return r.noMatch()
		}
		if n != 1 {
			return Invalid
		}
		// Check for a restored scoped identity regardless of its new revision.
		pred, e := r.plan.predicate(w.predicate.scope, "get_by_id", w.id, 0)
		if e != nil {
			return e
		}
		var exists int
		e = tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM "+r.plan.tableSQL()+" WHERE "+pred.where+")", pred.args...).Scan(&exists)
		if e != nil {
			return storageFailure(ctx, e)
		}
		if exists != 0 {
			return Invalid
		}
		return nil
	})
}

func (r *protectedRepo[T, R]) softDelete(ctx context.Context, tx *sql.Tx, w protectedWrite[T]) error {
	if err := r.checkPolicy(ctx); err != nil {
		return err
	}
	prior, err := r.prior(ctx, tx, w)
	if err != nil {
		return err
	}
	w.deletedAt = time.Now().UTC()
	var a assignments
	a.add(r.plan.deleted, w.deletedAt.Format(time.RFC3339Nano))
	q, err := r.plan.mutation(a, false, w.predicate)
	if err != nil {
		return err
	}
	_, err = r.verifyMutation(ctx, tx, w, q, r.plan.pair(prior))
	return err
}
