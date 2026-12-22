package repository

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/mattn/go-sqlite3"
	"github.com/stretchr/testify/require"
	"github.com/uptrace/bun"
)

// Protected statements use database/sql directly, so Bun hook counts alone
// cannot prove that an ownership rejection happened before SQL preparation.
func watchSQLite(t *testing.T, database *bun.DB) *atomic.Int64 {
	t.Helper()
	calls := new(atomic.Int64)
	conn, err := database.DB.Conn(context.Background())
	require.NoError(t, err)
	require.NoError(t, conn.Raw(func(raw any) error {
		driver, ok := raw.(*sqlite3.SQLiteConn)
		if !ok {
			return Config
		}
		driver.RegisterAuthorizer(func(_ int, _, _, _ string) int {
			calls.Add(1)
			return sqlite3.SQLITE_OK
		})
		return nil
	}))
	// checkedDB limits this in-memory database to the single connection.
	require.NoError(t, conn.Close())
	return calls
}

type protectedHook struct {
	queries []string
	args    int
}

func (h *protectedHook) BeforeQuery(ctx context.Context, event *bun.QueryEvent) context.Context {
	h.queries = append(h.queries, event.Query)
	h.args += len(event.QueryArgs)
	return ctx
}
func (*protectedHook) AfterQuery(context.Context, *bun.QueryEvent) {}

func TestProtectedSQLBoundary(t *testing.T) {
	withWriters(t, func(t *testing.T, f writeCase) {
		ctx := context.Background()
		calls := watchSQLite(t, f.db)
		hook := new(protectedHook)
		f.db.AddQueryHook(hook)
		other := "B"
		v := patientInput()
		v.Group = &other
		_, err := f.r.Create(ctx, v)
		require.ErrorIs(t, err, Denied)
		_, err = f.r.Update(ctx, v)
		require.ErrorIs(t, err, Denied)
		_, err = f.r.UpdateSelected(ctx, v, Selection{MRN: true})
		require.ErrorIs(t, err, Denied)
		v.Group = nil
		for _, sel := range []Selection{{Owner: true}, {Owner: true, Clear: true}} {
			_, err = f.r.UpdateSelected(ctx, v, sel)
			require.ErrorIs(t, err, Denied)
		}
		require.Zero(t, calls.Load())
		tx, err := f.db.BeginTx(ctx, nil)
		require.NoError(t, err)
		before := calls.Load()
		_, err = f.r.CreateSelectedTx(ctx, tx, v, Selection{Owner: true})
		require.ErrorIs(t, err, Denied)
		require.Equal(t, before, calls.Load())
		got, err := f.r.CreateSelectedTx(ctx, &tx, v, Selection{MRN: true})
		require.NoError(t, err)
		require.Equal(t, v.MRN, got.MRN)
		require.Greater(t, calls.Load(), before)
		require.NoError(t, tx.Commit())
		got, err = f.r.Update(ctx, got)
		require.NoError(t, err)
		_, err = f.r.FindEqual(ctx, MRNField, *got.MRN)
		require.NoError(t, err)
		require.NoError(t, f.r.Delete(ctx, got))
		// Prove the hook is live without rendering a protected value.
		_, err = f.db.ExecContext(ctx, "SELECT 1")
		require.NoError(t, err)
		rendered := strings.Join(hook.queries, "\n")
		require.Contains(t, rendered, "SELECT 1")
		require.NotContains(t, rendered, *v.MRN)
		require.NotContains(t, rendered, "patients")
		require.Zero(t, hook.args)
	})
}
