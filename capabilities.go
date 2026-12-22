package repository

import (
	"context"
	"database/sql"
	"errors"

	"github.com/uptrace/bun"
)

// Construction and argument errors are reported before executing a query.
var (
	ErrInvalidModel       = errors.New("repository: invalid model or database")
	ErrInvalidKey         = errors.New("repository: invalid key definition or value")
	ErrInvalidPatch       = errors.New("repository: invalid update columns or revision")
	ErrRequiredScope      = errors.New("repository: missing, unknown or mismatched required scope")
	ErrInvalidTransaction = errors.New("repository: expected a transaction from this database")
	ErrInvalidDestination = errors.New("repository: invalid scan destination")
	ErrMultipleRows       = errors.New("repository: expected one row, received more")
	ErrInvalidStatement   = errors.New("repository: empty SQL or invalid expected count")
)

// FieldScope requires matching WithScopeData(ctx, Name, value) on every operation.
// Column is a canonical string or UUID column of the model.
type FieldScope struct {
	Name   string
	Column string
}

// Reader reads a struct model without requiring any identity handlers.
// List has no implicit limit. Criteria must be trusted application code.
type Reader[T any] interface {
	List(context.Context, ...SelectCriteria) ([]T, int, error)
	ListTx(context.Context, bun.IDB, ...SelectCriteria) ([]T, int, error)
	Count(context.Context, ...SelectCriteria) (int, error)
	CountTx(context.Context, bun.IDB, ...SelectCriteria) (int, error)
}

// KeyOptions controls ownership and key assignment. Generate is optional and
// only runs on create for an absent scalar key. AllowZero names integer key
// columns for which zero is a valid assigned value.
type KeyOptions[K any] struct {
	Scopes    []FieldScope
	Generate  func() (K, error)
	AllowZero []string
}

// Revision guards a patch with an equality predicate and an atomic increment.
type Revision struct {
	Column   string
	Expected int64
}

// Patch assigns exactly Columns from Values, including zero values.
// The optional revision column must be separate from Columns.
type Patch[T any] struct {
	Values   T
	Columns  []string
	Revision *Revision
}

// Keyed identifies a struct model by the entire Bun primary key.
// Get reports ErrMultipleRows if the database violates key uniqueness.
// Every Tx method borrows a transaction. Return errors to its owner for rollback.
type Keyed[T, K any] interface {
	Reader[T]
	Get(context.Context, K) (T, error)
	GetTx(context.Context, bun.IDB, K) (T, error)
	Create(context.Context, T) (T, error)
	CreateTx(context.Context, bun.IDB, T) (T, error)
	Update(context.Context, K, Patch[T]) error
	UpdateTx(context.Context, bun.IDB, K, Patch[T]) error
	Delete(context.Context, K) error
	DeleteTx(context.Context, bun.IDB, K) error
}

// TrustedSQL runs fixed, application-owned SQL. It never applies scopes.
// Include authorization predicates explicitly and bind all data as arguments.
// Direct arguments and scan destinations must not declare protected fields.
// The caller must keep protected data out of SQL and untagged values.
// Scan accepts a slice pointer. ScanOne requires exactly one scalar or struct.
// Each projection column must map to a distinct Bun field, even on an empty result.
// ExecExpected owns a transaction. Its Tx variant requires outer rollback on error.
type TrustedSQL interface {
	Scan(context.Context, any, string, ...any) error
	ScanTx(context.Context, bun.IDB, any, string, ...any) error
	ScanOne(context.Context, any, string, ...any) error
	ScanOneTx(context.Context, bun.IDB, any, string, ...any) error
	Exec(context.Context, string, ...any) (sql.Result, error)
	ExecTx(context.Context, bun.IDB, string, ...any) (sql.Result, error)
	ExecExpected(context.Context, int64, string, ...any) error
	ExecExpectedTx(context.Context, bun.IDB, int64, string, ...any) error
}
