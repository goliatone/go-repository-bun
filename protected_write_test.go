package repository

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/uptrace/bun"
)

// Synthetic recorder only. SQLite receives an opaque token, never the input.
type writeRecorder struct {
	entries               map[string]recordedValue
	seals, opens, indexes int
}
type recordedValue struct{ binding, value []byte }

func (c *writeRecorder) CheckPolicy(ctx context.Context, _ string, _ bool) error { return ctx.Err() }
func (c *writeRecorder) SealField(_ context.Context, _ string, b, v []byte) ([]byte, error) {
	c.seals++
	token := uuid.New()
	c.entries[string(token[:])] = recordedValue{bytes.Clone(b), bytes.Clone(v)}
	return token[:], nil
}
func (c *writeRecorder) OpenField(_ context.Context, _ string, b, v []byte) ([]byte, error) {
	c.opens++
	e, ok := c.entries[string(v)]
	if !ok || !bytes.Equal(e.binding, b) {
		return nil, Invalid
	}
	return bytes.Clone(e.value), nil
}
func (c *writeRecorder) IndexField(_ context.Context, _ string, v []byte) ([]byte, error) {
	c.indexes++
	digest := sha256.Sum256(v)
	return digest[:], nil
}

type writeMapper struct {
	checkedBinding
	encodeErr   error
	failDecode  int
	decodeCalls int
	cancel      context.CancelFunc
	skipIndex   bool
}

func (m *writeMapper) Encode(ctx context.Context, c FieldCodec, s Scope, v checkedPatient, sel Selection) (checkedRow, error) {
	if m.encodeErr != nil {
		if v.MRN != nil {
			*v.MRN = "mapper mutation"
		}
		return checkedRow{}, m.encodeErr
	}
	row := checkedRow{ID: v.ID, Note: v.Note, Revision: v.Revision, AssignMRN: sel.MRN}
	if !sel.MRN || sel.Clear || v.MRN == nil {
		return row, nil
	}
	var err error
	row.MRN, err = c.SealField(ctx, "identity", append(v.ID[:], s.Namespace...), []byte(*v.MRN))
	if err != nil {
		return checkedRow{}, err
	}
	row.MRNIndex, err = c.IndexField(ctx, "identity", []byte(*v.MRN))
	return row, err
}
func (m *writeMapper) Decode(ctx context.Context, c FieldCodec, s Scope, row checkedRow) (checkedPatient, error) {
	m.decodeCalls++
	v := checkedPatient{ID: row.ID, Group: &row.Group, Revision: row.Revision, Note: row.Note, DeletedAt: row.DeletedAt}
	if m.decodeCalls == m.failDecode {
		return v, Invalid
	}
	if m.cancel != nil {
		m.cancel()
	}
	if row.MRN == nil {
		return v, nil
	}
	raw, err := c.OpenField(ctx, "identity", append(row.ID[:], s.Namespace...), row.MRN)
	if err != nil {
		return v, err
	}
	text := string(raw)
	v.MRN = &text
	if !m.skipIndex {
		idx, e := c.IndexField(ctx, "identity", raw)
		if e != nil || !bytes.Equal(idx, row.MRNIndex) {
			return v, Invalid
		}
	}
	return v, nil
}

type writeCase struct {
	db     *bun.DB
	mapper *writeMapper
	code   *writeRecorder
	r      ProtectedRepository[checkedPatient]
}

func withWriters(t *testing.T, run func(*testing.T, writeCase)) {
	t.Helper()
	for i, name := range []string{"client", "bare"} {
		t.Run(name, func(t *testing.T) {
			client := checkedDB(t, nil)
			code := &writeRecorder{entries: make(map[string]recordedValue)}
			client.FieldCodec = code
			m := &writeMapper{}
			b := checkedStorage()
			b.Mapper = m
			var r ProtectedRepository[checkedPatient]
			var err error
			if i == 0 {
				r, err = NewRepositoryFromClient(context.Background(), client, checkedHandlers, b, checkedScope)
			} else {
				r, err = NewProtectedRepository(context.Background(), client.DB(), code, checkedHandlers, b, checkedScope)
			}
			require.NoError(t, err)
			run(t, writeCase{client.DB(), m, code, r})
		})
	}
}
func patientInput() checkedPatient {
	value := "synthetic-secret-0012a"
	return checkedPatient{MRN: &value, Note: "ordinary"}
}
func countPatients(t *testing.T, db *sql.DB, want int) {
	t.Helper()
	var total int
	require.NoError(t, db.QueryRowContext(context.Background(), "SELECT count(*) FROM patients").Scan(&total))
	require.Equal(t, want, total)
}
func readPair(t *testing.T, db *sql.DB) storedPair {
	t.Helper()
	var p storedPair
	require.NoError(t, db.QueryRowContext(context.Background(), "SELECT sealed_mrn,mrn_idx FROM patients").Scan(&p.value, &p.index))
	return p
}

func TestProtectedWriteLifecycle(t *testing.T) {
	withWriters(t, func(t *testing.T, f writeCase) {
		ctx := context.Background()
		input := patientInput()
		created, err := f.r.Create(ctx, input)
		require.NoError(t, err)
		require.Equal(t, patientInput(), input)
		require.NotZero(t, created.ID)
		require.Equal(t, int64(1), created.Revision)
		require.Equal(t, "A", *created.Group)
		require.Equal(t, input.MRN, created.MRN)
		require.Equal(t, 2, f.code.opens)
		require.Equal(t, 3, f.code.indexes)
		pair := readPair(t, f.db.DB)
		require.NotContains(t, string(pair.value), *input.MRN)
		require.Len(t, pair.index, 32)
		created.Note = ""
		created.MRN = nil
		omitted, err := f.r.UpdateSelected(ctx, created, Selection{})
		require.NoError(t, err)
		require.Equal(t, pair, readPair(t, f.db.DB))
		require.Equal(t, input.MRN, omitted.MRN)
		require.Empty(t, omitted.Note)
		require.Equal(t, int64(2), omitted.Revision)
		require.Equal(t, 1, f.code.seals)
		empty := ""
		omitted.MRN = &empty
		omitted.Note = "unselected"
		selected, err := f.r.UpdateSelected(ctx, omitted, Selection{MRN: true})
		require.NoError(t, err)
		require.Empty(t, selected.Note)
		require.NotNil(t, selected.MRN)
		require.Empty(t, *selected.MRN)
		require.NotNil(t, readPair(t, f.db.DB).value)
		cleared, err := f.r.UpdateSelected(ctx, selected, Selection{MRN: true, Clear: true})
		require.NoError(t, err)
		require.Nil(t, cleared.MRN)
		require.Equal(t, storedPair{}, readPair(t, f.db.DB))
		cleared.MRN = input.MRN
		cleared.Note = "changed"
		final, err := f.r.Update(ctx, cleared)
		require.NoError(t, err)
		require.Equal(t, "changed", final.Note)
		require.Equal(t, int64(5), final.Revision)
		stale, err := f.r.Update(ctx, cleared)
		require.ErrorIs(t, err, ErrProtectedConflict)
		require.Zero(t, stale)
		require.ErrorIs(t, f.r.Delete(ctx, cleared), ErrProtectedConflict)
		require.NoError(t, f.r.Delete(ctx, final))
		require.ErrorIs(t, f.r.Delete(ctx, final), ErrProtectedConflict)
		var revision int
		require.NoError(t, f.db.DB.QueryRowContext(context.Background(), "SELECT revision FROM patients WHERE deleted_at IS NOT NULL").Scan(&revision))
		require.Equal(t, 6, revision)
	})
}

func TestProtectedWriteDenials(t *testing.T) {
	withWriters(t, func(t *testing.T, f writeCase) {
		ctx := context.Background()
		before := f.db.DBStats().Queries
		a, b := "A", "B"
		v := patientInput()
		v.Group = &b
		_, err := f.r.Create(ctx, v)
		require.ErrorIs(t, err, Denied)
		v.ID = uuid.New()
		v.Revision = 1
		_, err = f.r.Update(ctx, v)
		require.ErrorIs(t, err, Denied)
		_, err = f.r.UpdateSelected(ctx, v, Selection{})
		require.ErrorIs(t, err, Denied)
		require.ErrorIs(t, f.r.Delete(ctx, v), Denied)
		v.Group = &a
		for _, sel := range []Selection{{Owner: true}, {Owner: true, Clear: true}} {
			_, err = f.r.UpdateSelected(ctx, v, sel)
			require.ErrorIs(t, err, Denied)
		}
		_, err = f.r.UpdateSelected(ctx, v, Selection{Callback: true})
		require.ErrorIs(t, err, Unsupported)
		foreign := checkedDB(t, nil)
		tx, err := foreign.DB().Begin()
		require.NoError(t, err)
		defer func() { require.NoError(t, tx.Rollback()) }()
		for _, other := range []bun.IDB{tx, &tx, f.db, (*bun.Tx)(nil), bun.Tx{}, nil} {
			_, err = f.r.UpdateTx(ctx, other, v)
			require.ErrorIs(t, err, Denied)
			require.ErrorIs(t, f.r.DeleteTx(ctx, other, v), Denied)
		}
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		_, err = f.r.Create(canceled, patientInput())
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, before, f.db.DBStats().Queries)
		require.Zero(t, f.code.seals)
		countPatients(t, f.db.DB, 0)
	})
}

func TestProtectedWriteFailure(t *testing.T) {
	withWriters(t, func(t *testing.T, f writeCase) {
		ctx := context.Background()
		f.mapper.encodeErr = Invalid
		input := patientInput()
		v, err := f.r.Create(ctx, input)
		require.Equal(t, patientInput(), input)
		require.ErrorIs(t, err, Invalid)
		require.Zero(t, v)
		f.mapper.encodeErr = nil
		for _, n := range []int{1, 2} {
			f.mapper.decodeCalls = 0
			f.mapper.failDecode = n
			v, err = f.r.Create(ctx, patientInput())
			require.ErrorIs(t, err, Invalid)
			require.Zero(t, v)
			countPatients(t, f.db.DB, 0)
		}
		f.mapper.failDecode = 0
		f.mapper.skipIndex = true
		v, err = f.r.Create(ctx, patientInput())
		require.ErrorIs(t, err, Invalid)
		require.Zero(t, v)
		countPatients(t, f.db.DB, 0)
		f.mapper.skipIndex = false
		canceled, cancel := context.WithCancel(ctx)
		defer cancel()
		f.mapper.cancel = cancel
		v, err = f.r.Create(canceled, patientInput())
		require.ErrorIs(t, err, context.Canceled)
		require.Zero(t, v)
	})
}
