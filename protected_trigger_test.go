package repository

import (
	"context"
	"database/sql"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/uptrace/bun"
)

func TestProtectedWriteAfterTriggers(t *testing.T) {
	for _, event := range []string{"INSERT", "UPDATE"} {
		for name, action := range map[string]string{
			"ciphertext": "UPDATE patients SET sealed_mrn=x'01'",
			"digest":     "UPDATE patients SET mrn_idx=zeroblob(32)",
			"split":      "UPDATE patients SET mrn_idx=NULL",
			"bothNULL":   "UPDATE patients SET mrn_idx=NULL,sealed_mrn=NULL",
			"revision":   "UPDATE patients SET revision=revision+1",
			"owner":      "UPDATE patients SET owner_group='B'",
			"namespace":  "UPDATE patients SET namespace='site-B'",
			"id":         "UPDATE patients SET id=randomblob(16)",
			"missing":    "DELETE FROM patients",
		} {
			t.Run(event+"/"+name, func(t *testing.T) {
				withWriters(t, func(t *testing.T, f writeCase) {
					ctx := context.Background()
					var original storedPair
					v := patientInput()
					if event == "UPDATE" {
						var err error
						v, err = f.r.Create(ctx, v)
						require.NoError(t, err)
						original = readPair(t, f.db.DB)
						v.Note = "must roll back"
					}
					_, err := f.db.DB.ExecContext(ctx, "CREATE TRIGGER change_row AFTER "+event+" ON patients BEGIN "+action+" WHERE id=NEW.id; END")
					require.NoError(t, err)
					var result checkedPatient
					if event == "INSERT" {
						result, err = f.r.Create(ctx, v)
					} else {
						result, err = f.r.Update(ctx, v)
					}
					require.Error(t, err)
					require.Zero(t, result)
					if event == "INSERT" {
						countPatients(t, f.db.DB, 0)
					} else {
						requireOriginal(t, f, original)
					}
				})
			})
		}
	}
}

func requireOriginal(t *testing.T, f writeCase, original storedPair) {
	t.Helper()
	require.Equal(t, original, readPair(t, f.db.DB))
	var note string
	var revision int64
	require.NoError(t, f.db.DB.QueryRowContext(context.Background(), "SELECT note,revision FROM patients WHERE namespace='site-A' AND owner_group='A' AND deleted_at IS NULL").Scan(&note, &revision))
	require.Equal(t, "ordinary", note)
	require.Equal(t, int64(1), revision)
}

func TestProtectedWriteBorrowedRollback(t *testing.T) {
	withWriters(t, func(t *testing.T, f writeCase) {
		ctx := context.Background()
		v, err := f.r.Create(ctx, patientInput())
		require.NoError(t, err)
		original := readPair(t, f.db.DB)
		_, err = f.db.DB.ExecContext(ctx, `CREATE TRIGGER change_index AFTER UPDATE ON patients BEGIN UPDATE patients SET mrn_idx=zeroblob(32) WHERE id=NEW.id; END`)
		require.NoError(t, err)
		v.Note = "changed"
		result, err := f.r.UpdateSelected(ctx, v, Selection{})
		require.ErrorIs(t, err, Invalid)
		require.Zero(t, result)
		requireOriginal(t, f, original)
		for _, pointer := range []bool{false, true} {
			tx, beginErr := f.db.BeginTx(ctx, nil)
			require.NoError(t, beginErr)
			var borrowed bun.IDB = tx
			if pointer {
				borrowed = &tx
			}
			before := f.db.DBStats().Queries
			prior, createErr := f.r.CreateTx(ctx, borrowed, patientInput())
			require.NoError(t, createErr)
			require.NotZero(t, prior.ID)
			failed, updateErr := f.r.UpdateSelectedTx(ctx, borrowed, v, Selection{})
			require.ErrorIs(t, updateErr, Invalid)
			require.Zero(t, failed)
			require.Equal(t, before, f.db.DBStats().Queries)
			var n int
			require.NoError(t, tx.Tx.QueryRowContext(ctx, "SELECT count(*) FROM patients").Scan(&n))
			require.Equal(t, 2, n)
			require.NoError(t, tx.Rollback())
			countPatients(t, f.db.DB, 1)
			requireOriginal(t, f, original)
		}
		require.ErrorIs(t, f.r.Delete(ctx, v), Invalid)
		requireOriginal(t, f, original)
	})
}

// SQLite delays the FK check until COMMIT. Both verifications must succeed
// and the caller must still see an error and a zero result.
func TestProtectedWriteCommitFailure(t *testing.T) {
	withWriters(t, func(t *testing.T, f writeCase) {
		ctx := context.Background()
		for _, q := range []string{
			"PRAGMA foreign_keys=ON",
			"CREATE TABLE parent(id INTEGER PRIMARY KEY)",
			"CREATE TABLE child(id INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED)",
			"CREATE TRIGGER orphan AFTER INSERT ON patients BEGIN INSERT INTO child VALUES (7); END",
		} {
			_, err := f.db.DB.ExecContext(ctx, q)
			require.NoError(t, err)
		}
		result, err := f.r.Create(ctx, patientInput())
		require.Error(t, err)
		require.Zero(t, result)
		require.Equal(t, 2, f.mapper.decodeCalls)
		countPatients(t, f.db.DB, 0)
	})
}

func TestProtectedWriteSQLAndDefaults(t *testing.T) {
	withWriters(t, func(t *testing.T, f writeCase) {
		ctx := context.Background()
		// The insert projection predates this ordinary server-generated value.
		_, err := f.db.DB.ExecContext(ctx, `CREATE TRIGGER ordinary_default AFTER INSERT ON patients BEGIN UPDATE patients SET note='default' WHERE id=NEW.id; END`)
		require.NoError(t, err)
		v, err := f.r.CreateSelected(ctx, patientInput(), Selection{})
		require.NoError(t, err)
		require.Nil(t, v.MRN)
		require.Equal(t, "default", v.Note)
		require.Equal(t, int64(1), v.Revision)
		v.MRN = patientInput().MRN
		r, ok := f.r.(*protectedRepo[checkedPatient, checkedRow])
		require.True(t, ok)
		w, err := r.prepareWrite(ctx, "update", v, Selection{MRN: true})
		require.NoError(t, err)
		row, err := r.encode(ctx, w)
		require.NoError(t, err)
		q, err := r.writeStatement(row, w, writeOptions{})
		require.NoError(t, err)
		set, _, ok := strings.Cut(q.text, " WHERE ")
		require.True(t, ok)
		for _, column := range []string{"namespace", "owner_group", `"id"`, "deleted_at"} {
			require.NotContains(t, set, column)
		}
		require.Contains(t, set, "sealed_mrn")
		require.Contains(t, set, "mrn_idx")
		require.NotContains(t, q.text, *v.MRN)
		for _, arg := range q.args {
			require.NotEqual(t, *v.MRN, arg)
			require.NotEqual(t, []byte(*v.MRN), arg)
		}
		tx, err := f.db.BeginTx(ctx, nil)
		require.NoError(t, err)
		updated, err := r.UpdateTx(ctx, tx, v)
		require.NoError(t, err)
		require.NoError(t, r.DeleteTx(ctx, &tx, updated))
		require.NoError(t, tx.Rollback())
		_, err = r.UpdateTx(ctx, tx, v)
		require.ErrorIs(t, err, sql.ErrTxDone)
	})
}
