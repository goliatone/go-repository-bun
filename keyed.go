package repository

import (
	"context"
	"database/sql"
	"math"
	"reflect"
	"slices"

	"github.com/uptrace/bun"
)

func (r *keyed[T, K]) Get(ctx context.Context, key K) (T, error) {
	return r.get(ctx, r.db, key)
}

func (r *keyed[T, K]) GetTx(ctx context.Context, tx bun.IDB, key K) (T, error) {
	if !isTransaction(r.db, tx) {
		var zero T
		return zero, ErrInvalidTransaction
	}
	return r.get(ctx, tx, key)
}

func (r *keyed[T, K]) get(ctx context.Context, db bun.IDB, key K) (T, error) {
	var zero T
	var rows []T
	conditions, err := r.conditions(ctx, ScopeOperationSelect, key)
	if err != nil {
		return zero, err
	}
	// Keep a single model for Bun hooks and scan at most two matches.
	q := db.NewSelect().Model(new(T)).Limit(2)
	conditions.apply(q.QueryBuilder(), r.table.Alias+".")
	if err = q.Scan(ctx, &rows); err != nil {
		return zero, MapDatabaseError(err, DetectDriver(r.db))
	}
	switch len(rows) {
	case 0:
		return zero, MapDatabaseError(sql.ErrNoRows, DetectDriver(r.db))
	case 1:
		return rows[0], nil
	default:
		return zero, ErrMultipleRows
	}
}

func (r *keyed[T, K]) Create(ctx context.Context, row T) (T, error) {
	return r.create(ctx, r.db, row)
}

func (r *keyed[T, K]) CreateTx(ctx context.Context, tx bun.IDB, row T) (T, error) {
	if !isTransaction(r.db, tx) {
		var zero T
		return zero, ErrInvalidTransaction
	}
	return r.create(ctx, tx, row)
}

func (r *keyed[T, K]) create(ctx context.Context, db bun.IDB, row T) (T, error) {
	var zero T
	if err := r.prepare(ctx, &row); err != nil {
		return zero, err
	}
	err := checked(ctx, r.db, db, 1, func(tx bun.IDB) (sql.Result, error) {
		// Capture immutable values before Bun runs model hooks. Keep hooks for
		// the remaining columns, including generated defaults.
		q := tx.NewInsert().Model(&row).Returning("*")
		v := reflect.ValueOf(row)
		for _, f := range r.protected {
			q.Value(f.Name, "?", v.FieldByIndex(f.Index).Interface())
		}
		result, err := q.Exec(ctx)
		if err != nil {
			return nil, err
		}
		// A model hook can also cause Bun to omit a column with a database
		// default. Verify RETURNING before the checked write can commit.
		if err = r.verifyIdentity(v, reflect.ValueOf(row)); err != nil {
			return nil, err
		}
		return result, nil
	})
	if err != nil {
		return zero, err
	}
	return row, nil
}

func (r *keyed[T, K]) verifyIdentity(before, after reflect.Value) error {
	for _, f := range r.protected {
		if before.FieldByIndex(f.Index).Equal(after.FieldByIndex(f.Index)) {
			continue
		}
		if f.IsPK {
			return ErrInvalidKey
		}
		return ErrRequiredScope
	}
	return nil
}

func (r *keyed[T, K]) Update(ctx context.Context, key K, patch Patch[T]) error {
	return r.update(ctx, r.db, key, patch)
}

func (r *keyed[T, K]) UpdateTx(ctx context.Context, tx bun.IDB, key K, patch Patch[T]) error {
	if !isTransaction(r.db, tx) {
		return ErrInvalidTransaction
	}
	return r.update(ctx, tx, key, patch)
}

func (r *keyed[T, K]) mutable(column string) bool {
	f := r.columns[column]
	return f != nil && !f.IsPK && !f.SkipUpdate() && f != r.table.SoftDeleteField &&
		!slices.ContainsFunc(r.scopes, func(s FieldScope) bool { return s.Column == column })
}

func (r *keyed[T, K]) validatePatch(patch Patch[T]) error {
	if len(patch.Columns) == 0 {
		return ErrInvalidPatch
	}
	seen := make(map[string]bool)
	for _, name := range patch.Columns {
		if !r.mutable(name) || seen[name] {
			return ErrInvalidPatch
		}
		seen[name] = true
	}
	if rev := patch.Revision; rev != nil {
		if seen[rev.Column] || !r.mutable(rev.Column) || !validRevision(r.columns[rev.Column].StructField.Type, rev.Expected) {
			return ErrInvalidPatch
		}
	}
	return nil
}

func validRevision(typ reflect.Type, expected int64) bool {
	if !integer(typ) || expected < 0 || expected == math.MaxInt64 {
		return false
	}
	if typ.Kind() >= reflect.Uint {
		return !typ.OverflowUint(uint64(expected) + 1)
	}
	return !typ.OverflowInt(expected + 1)
}

func (r *keyed[T, K]) update(ctx context.Context, db bun.IDB, key K, patch Patch[T]) error {
	conditions, err := r.conditions(ctx, ScopeOperationUpdate, key)
	if err != nil {
		return err
	}
	if err = r.validatePatch(patch); err != nil {
		return err
	}
	return checked(ctx, r.db, db, 1, func(tx bun.IDB) (sql.Result, error) {
		q := tx.NewUpdate().Model(&patch.Values).Column(patch.Columns...)
		if rev := patch.Revision; rev != nil {
			q.Column(rev.Column).Value(rev.Column, "? + 1", bun.Ident(rev.Column))
			q.Where("? = ?", bun.Ident(rev.Column), rev.Expected)
		}
		conditions.apply(q.QueryBuilder(), "")
		return q.Exec(ctx)
	})
}

func (r *keyed[T, K]) Delete(ctx context.Context, key K) error {
	return r.remove(ctx, r.db, key)
}

func (r *keyed[T, K]) DeleteTx(ctx context.Context, tx bun.IDB, key K) error {
	if !isTransaction(r.db, tx) {
		return ErrInvalidTransaction
	}
	return r.remove(ctx, tx, key)
}

func (r *keyed[T, K]) remove(ctx context.Context, db bun.IDB, key K) error {
	conditions, err := r.conditions(ctx, ScopeOperationDelete, key)
	if err != nil {
		return err
	}
	return checked(ctx, r.db, db, 1, func(tx bun.IDB) (sql.Result, error) {
		q := tx.NewDelete().Model((*T)(nil))
		conditions.apply(q.QueryBuilder(), "")
		return q.Exec(ctx)
	})
}
