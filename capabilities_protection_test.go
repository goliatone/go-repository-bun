package repository

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCapabilitiesRejectProtectedModels(t *testing.T) {
	type row struct {
		ID      string            `bun:"id,pk"`
		Contact *protectedContact `bun:"embed:contact_"`
	}
	type plain struct {
		Group string `bun:"group_id,pk"`
		ID    string `bun:"id,pk" encrypt:"-"`
	}
	type key struct {
		Group string `bun:"group_id"`
		ID    string `bun:"id" encrypt:"true"`
	}
	db := checkedDB(t, nil).DB()
	calls := watchSQLite(t, db)
	t.Run("reader", func(t *testing.T) {
		r, err := NewReader[row](db)
		require.ErrorIs(t, err, ErrInvalidModel)
		require.Nil(t, r)
	})
	t.Run("keyed model", func(t *testing.T) {
		r, err := NewKeyed[row](db, KeyOptions[string]{})
		require.ErrorIs(t, err, ErrInvalidModel)
		require.Nil(t, r)
	})
	t.Run("key definition", func(t *testing.T) {
		r, err := NewKeyed[plain](db, KeyOptions[key]{})
		require.ErrorIs(t, err, ErrInvalidKey)
		require.Nil(t, r)
	})
	_, err := NewReader[plain](db)
	require.NoError(t, err)
	require.Zero(t, calls.Load())
}

type taggedScanner struct {
	Value string `encrypt:""`
}

func (s *taggedScanner) Scan(any) error {
	s.Value = "changed"
	return nil
}

func TestTrustedSQLRejectsProtectedModels(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	db := checkedDB(t, nil).DB()
	calls := watchSQLite(t, db)
	q, err := NewTrustedSQL(db)
	require.NoError(t, err)
	rows := []*protectedContact{{Email: "original"}}
	scanner := taggedScanner{Value: "original"}
	arg := &protectedContact{Email: "sample"}
	var scalar string
	t.Run("destinations", func(t *testing.T) {
		require.ErrorIs(t, q.Scan(ctx, &rows, "SELECT 'new' AS email"), ErrInvalidDestination)
		require.ErrorIs(t, q.ScanOne(ctx, &scanner, "SELECT 'new'"), ErrInvalidDestination)
	})
	t.Run("arguments", func(t *testing.T) {
		require.ErrorIs(t, q.ScanOne(ctx, &scalar, "SELECT ?email", arg), ErrInvalidModel)
		_, execErr := q.Exec(ctx, "SELECT ?email", arg)
		require.ErrorIs(t, execErr, ErrInvalidModel)
		require.ErrorIs(t, q.ExecExpected(ctx, 0, "SELECT ?email", arg), ErrInvalidModel)
	})
	require.Zero(t, calls.Load())

	tx, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { require.NoError(t, tx.Rollback()) }()
	before := calls.Load()
	require.ErrorIs(t, q.ScanTx(ctx, tx, &rows, "SELECT 'new' AS email"), ErrInvalidDestination)
	require.ErrorIs(t, q.ScanOneTx(ctx, tx, &scanner, "SELECT 'new'"), ErrInvalidDestination)
	require.ErrorIs(t, q.ScanOneTx(ctx, tx, &scalar, "SELECT ?email", arg), ErrInvalidModel)
	_, err = q.ExecTx(ctx, tx, "SELECT ?email", arg)
	require.ErrorIs(t, err, ErrInvalidModel)
	require.ErrorIs(t, q.ExecExpectedTx(ctx, tx, 0, "SELECT ?email", arg), ErrInvalidModel)
	require.Equal(t, before, calls.Load())
	require.Equal(t, "original", scanner.Value)
	require.Equal(t, "original", rows[0].Email)
	require.Empty(t, scalar)

	var allowed struct {
		Email string `encrypt:"-"`
	}
	require.NoError(t, q.ScanOneTx(ctx, tx, &allowed, "SELECT ? AS email", "ok"))
	require.Equal(t, "ok", allowed.Email)
}
