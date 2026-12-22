package repository

import (
	"context"
	"database/sql"
	"errors"

	"github.com/uptrace/bun"
)

// A pool also satisfies bun.IDB. Require a real transaction from this DB so
// a Tx call can never silently commit on a different connection.
func isTransaction(db *bun.DB, handle bun.IDB) bool {
	switch tx := handle.(type) {
	case bun.Tx:
		return tx.Tx != nil && tx.NewSelect().DB() == db
	case *bun.Tx:
		return tx != nil && isTransaction(db, *tx)
	default:
		return false
	}
}

type mutation func(bun.IDB) (sql.Result, error)

// Call after validating the handle and arguments. Only the standalone path
// passes db itself. A borrowed transaction belongs entirely to its caller.
func checked(ctx context.Context, db *bun.DB, handle bun.IDB, expected int64, exec mutation) error {
	run := func(tx bun.IDB) error {
		result, err := exec(tx)
		if err != nil {
			return err
		}
		return SQLExpectedCount(result, expected)
	}
	var err error
	if handle == db {
		err = db.RunInTx(ctx, nil, func(_ context.Context, tx bun.Tx) error { return run(tx) })
	} else {
		err = run(handle)
	}
	// Preserve validation errors from a returned insert as non-driver errors.
	if errors.Is(err, ErrRequiredScope) || errors.Is(err, ErrInvalidKey) {
		return err
	}
	return MapDatabaseError(err, DetectDriver(db))
}
