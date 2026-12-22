package repository

import (
	"context"
	"database/sql"
	"reflect"
	"strings"

	"github.com/uptrace/bun"
)

type trustedSQL struct{ db *bun.DB }

// NewTrustedSQL grants access to unscoped SQL on db. Keep this capability
// separate from scoped readers and keyed repositories.
func NewTrustedSQL(db *bun.DB) (TrustedSQL, error) {
	if !initializedDB(db) {
		return nil, ErrInvalidModel
	}
	return &trustedSQL{db: db}, nil
}

// Bun can bind named parameters directly from a struct. Check arguments
// before formatting a statement or opening a transaction.
func validateStatement(query string, args []any) error {
	if strings.TrimSpace(query) == "" {
		return ErrInvalidStatement
	}
	for _, arg := range args {
		if blocksLegacyModel(reflect.TypeOf(arg)) {
			return ErrInvalidModel
		}
	}
	return nil
}

func (s *trustedSQL) Scan(ctx context.Context, dest any, query string, args ...any) error {
	return s.scan(ctx, s.db, false, dest, query, args)
}

func (s *trustedSQL) ScanTx(ctx context.Context, tx bun.IDB, dest any, query string, args ...any) error {
	if !isTransaction(s.db, tx) {
		return ErrInvalidTransaction
	}
	return s.scan(ctx, tx, false, dest, query, args)
}

func (s *trustedSQL) ScanOne(ctx context.Context, dest any, query string, args ...any) error {
	return s.scan(ctx, s.db, true, dest, query, args)
}

func (s *trustedSQL) ScanOneTx(ctx context.Context, tx bun.IDB, dest any, query string, args ...any) error {
	if !isTransaction(s.db, tx) {
		return ErrInvalidTransaction
	}
	return s.scan(ctx, tx, true, dest, query, args)
}

func (s *trustedSQL) scan(ctx context.Context, handle bun.IDB, one bool, dest any, query string, args []any) error {
	if err := validateStatement(query, args); err != nil {
		return err
	}
	target, err := scanTarget(s.db, dest, one)
	if err != nil {
		return err
	}
	staged, err := target.query(ctx, s.db, handle, query, args)
	if err != nil {
		return err
	}
	target.dest.Set(staged)
	return nil
}

func (s *trustedSQL) Exec(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return s.exec(ctx, s.db, query, args)
}

func (s *trustedSQL) ExecTx(ctx context.Context, tx bun.IDB, query string, args ...any) (sql.Result, error) {
	if !isTransaction(s.db, tx) {
		return nil, ErrInvalidTransaction
	}
	return s.exec(ctx, tx, query, args)
}

func (s *trustedSQL) exec(ctx context.Context, handle bun.IDB, query string, args []any) (sql.Result, error) {
	if err := validateStatement(query, args); err != nil {
		return nil, err
	}
	result, err := handle.NewRaw(query, args...).Exec(ctx)
	if err != nil {
		return nil, MapDatabaseError(err, DetectDriver(s.db))
	}
	return result, nil
}

func (s *trustedSQL) ExecExpected(ctx context.Context, expected int64, query string, args ...any) error {
	return s.execExpected(ctx, s.db, expected, query, args)
}

func (s *trustedSQL) ExecExpectedTx(ctx context.Context, tx bun.IDB, expected int64, query string, args ...any) error {
	if !isTransaction(s.db, tx) {
		return ErrInvalidTransaction
	}
	return s.execExpected(ctx, tx, expected, query, args)
}

func (s *trustedSQL) execExpected(ctx context.Context, handle bun.IDB, expected int64, query string, args []any) error {
	if expected < 0 {
		return ErrInvalidStatement
	}
	if err := validateStatement(query, args); err != nil {
		return err
	}
	return checked(ctx, s.db, handle, expected, func(tx bun.IDB) (sql.Result, error) {
		return tx.NewRaw(query, args...).Exec(ctx)
	})
}
