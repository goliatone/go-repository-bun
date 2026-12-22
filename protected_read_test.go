package repository

import (
	"context"
	"database/sql"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// Match the synthetic recorder's Encode and Decode. The adopter fixture
// separately exercises the generated namespace-aware lookup.
func (m *writeMapper) IndexMRN(ctx context.Context, c FieldCodec, _, value string) ([]byte, error) {
	return c.IndexField(ctx, "identity", []byte(value))
}

func (f writeCase) seed(t *testing.T, note, value string) checkedPatient {
	t.Helper()
	v, err := f.r.Create(context.Background(), checkedPatient{Note: note, MRN: &value})
	require.NoError(t, err)
	return v
}

func TestProtectedReadScopeAndTotals(t *testing.T) {
	withWriters(t, func(t *testing.T, f writeCase) {
		ctx := context.Background()
		first := f.seed(t, "a", "0012a")
		pair := readPair(t, f.db.DB)
		raw, err := f.code.OpenField(ctx, "identity", append(first.ID[:], "site-A"...), pair.value)
		require.NoError(t, err)
		second := f.seed(t, "b", "0012A")
		gone := f.seed(t, "c", "0012a")
		require.NoError(t, f.r.Delete(ctx, gone))
		for _, scope := range []Scope{{"site-A", "B"}, {"site-B", "A"}} {
			b := checkedStorage()
			b.Mapper = f.mapper
			other, e := NewProtectedRepository(ctx, f.db, f.code, checkedHandlers, b, func(context.Context, string) (Scope, error) { return scope, nil })
			require.NoError(t, e)
			hidden, e := other.Create(ctx, checkedPatient{MRN: first.MRN})
			require.NoError(t, e)
			_, e = f.r.GetByID(ctx, uuid.UUID(hidden.ID).String())
			require.True(t, IsRecordNotFound(e))
		}
		got, err := f.r.GetByID(ctx, uuid.UUID(first.ID).String())
		require.NoError(t, err)
		require.Equal(t, first, got)
		require.Equal(t, string(raw), *got.MRN)
		_, err = f.r.GetByID(ctx, uuid.UUID(gone.ID).String())
		require.True(t, IsRecordNotFound(err))
		page := ProtectedPage{OrderBy: "Note", Descending: true, Limit: 1}
		got, err = f.r.Get(ctx, page)
		require.NoError(t, err)
		require.Equal(t, second, got)
		page.Offset = 1
		list, n, err := f.r.List(ctx, page)
		require.NoError(t, err)
		require.Equal(t, []checkedPatient{first}, list)
		require.Equal(t, 2, n)
		total, err := f.r.Count(ctx)
		require.NoError(t, err)
		require.Equal(t, n, total)
		page.Offset = 2
		list, n, err = f.r.List(ctx, page)
		require.NoError(t, err)
		require.Equal(t, []checkedPatient{}, list)
		require.Equal(t, 2, n)
		got, err = f.r.FindEqual(ctx, MRNField, "0012a")
		require.NoError(t, err)
		require.Equal(t, first, got)
	})
}

func TestProtectedReadFailsWholeResult(t *testing.T) {
	withWriters(t, func(t *testing.T, f writeCase) {
		ctx := context.Background()
		first := f.seed(t, "a", "0012a")
		pair := readPair(t, f.db.DB)
		second := f.seed(t, "b", "other")
		_, err := f.db.DB.ExecContext(ctx, "UPDATE patients SET mrn_idx=? WHERE id=?", pair.index, second.ID[:])
		require.NoError(t, err)
		for _, limit := range []int{1, 2} {
			before := f.code.opens
			list, n, e := f.r.List(ctx, ProtectedPage{OrderBy: "Note", Limit: limit})
			require.ErrorIs(t, e, Invalid)
			require.Nil(t, list)
			require.Zero(t, n)
			require.Equal(t, before+2, f.code.opens)
		}
		n, err := f.r.Count(ctx)
		require.ErrorIs(t, err, Invalid)
		require.Zero(t, n)
		got, err := f.r.FindEqual(ctx, MRNField, *first.MRN)
		require.ErrorIs(t, err, Invalid)
		require.Zero(t, got)
		_, err = f.db.DB.ExecContext(ctx, "UPDATE patients SET sealed_mrn=? WHERE id=?", pair.value, second.ID[:])
		require.NoError(t, err)
		got, err = f.r.GetByID(ctx, uuid.UUID(second.ID).String())
		require.ErrorIs(t, err, Invalid)
		require.Zero(t, got)
	})
}

func TestProtectedReadExactAndBounded(t *testing.T) {
	withWriters(t, func(t *testing.T, f writeCase) {
		ctx := context.Background()
		_, err := f.r.Create(ctx, checkedPatient{})
		require.NoError(t, err)
		empty := f.seed(t, "", "")
		got, err := f.r.FindEqual(ctx, MRNField, "")
		require.NoError(t, err)
		require.Equal(t, empty, got)
		f.seed(t, "", "0012a")
		for _, other := range []string{"12a", "0012A", "0012a "} {
			got, err = f.r.FindEqual(ctx, MRNField, other)
			require.True(t, IsRecordNotFound(err))
			require.Zero(t, got)
		}
		f.seed(t, "", "0012a")
		before := f.code.opens
		got, err = f.r.FindEqual(ctx, MRNField, "0012a")
		require.ErrorIs(t, err, ErrProtectedAmbiguous)
		require.Zero(t, got)
		require.Equal(t, before+2, f.code.opens)
		f.seed(t, "", "0012a")
		before = f.code.opens
		got, err = f.r.FindEqual(ctx, MRNField, "0012a")
		require.ErrorIs(t, err, ErrProtectedOverflow)
		require.Zero(t, got)
		require.Equal(t, before, f.code.opens)
	})
}

func TestProtectedReadBorrowed(t *testing.T) {
	withWriters(t, func(t *testing.T, f writeCase) {
		ctx := context.Background()
		tx, err := f.db.BeginTx(ctx, nil)
		require.NoError(t, err)
		v, err := f.r.CreateTx(ctx, tx, patientInput())
		require.NoError(t, err)
		got, err := f.r.GetTx(ctx, tx)
		require.NoError(t, err)
		require.Equal(t, v, got)
		got, err = f.r.GetByIDTx(ctx, &tx, uuid.UUID(v.ID).String())
		require.NoError(t, err)
		require.Equal(t, v, got)
		page, n, err := f.r.ListTx(ctx, tx)
		require.NoError(t, err)
		require.Equal(t, 1, n)
		require.Equal(t, []checkedPatient{v}, page)
		count, err := f.r.CountTx(ctx, &tx)
		require.NoError(t, err)
		require.Equal(t, n, count)
		got, err = f.r.FindEqualTx(ctx, tx, MRNField, *v.MRN)
		require.NoError(t, err)
		require.Equal(t, v, got)
		f.mapper.skipIndex = true
		_, err = f.r.GetTx(ctx, tx)
		require.ErrorIs(t, err, Invalid)
		require.NoError(t, tx.Rollback())
		_, err = f.r.GetTx(ctx, tx)
		require.ErrorIs(t, err, sql.ErrTxDone)
		_, err = f.r.Get(ctx)
		require.True(t, IsRecordNotFound(err))
		other, err := checkedDB(t, nil).DB().BeginTx(ctx, nil)
		require.NoError(t, err)
		_, err = f.r.CountTx(ctx, other)
		require.ErrorIs(t, err, Denied)
		require.NoError(t, other.Rollback())
		_, err = f.r.GetTx(ctx, nil)
		require.ErrorIs(t, err, Denied)
	})
}

func TestProtectedReadRejectsUnsafeInputs(t *testing.T) {
	withWriters(t, func(t *testing.T, f writeCase) {
		ctx := context.Background()
		f.seed(t, "", "value")
		canceled, cancel := context.WithCancel(ctx)
		defer cancel()
		f.mapper.cancel = cancel
		page, n, err := f.r.List(canceled)
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, page)
		require.Zero(t, n)
		require.NoError(t, f.db.DB.Close())
		_, err = f.r.Count(WithoutDefaultScopes(ctx))
		require.ErrorIs(t, err, Unsupported)
		_, err = f.r.FindEqual(WithScopes(ctx, "or"), MRNField, "value")
		require.ErrorIs(t, err, Unsupported)
		for _, name := range []string{"Group", "Namespace", "DeletedAt", "MRN", "mrn_idx", "Note DESC"} {
			_, _, err = f.r.List(ctx, ProtectedPage{OrderBy: name})
			require.ErrorIs(t, err, Unsupported)
		}
		_, err = f.r.Get(ctx, ProtectedPage{Offset: -1})
		require.ErrorIs(t, err, Invalid)
		_, err = f.r.GetByID(ctx, "invalid")
		require.ErrorIs(t, err, Invalid)
		_, err = f.r.FindEqual(ctx, 0, "value")
		require.ErrorIs(t, err, Unsupported)
		_, err = f.r.FindEqual(ctx, MRNField, strings.Repeat("a", 1<<20+1))
		require.ErrorIs(t, err, Invalid)
	})
}

// This stand-in always returns the same bucket. Every stored pair is
// internally consistent, so only the decoded comparison distinguishes rows.
type sameBucket struct{ FieldCodec }

func (sameBucket) IndexField(context.Context, string, []byte) ([]byte, error) {
	return make([]byte, 32), nil
}

func TestProtectedReadVerifiesExactValue(t *testing.T) {
	ctx := context.Background()
	storeDB := checkedDB(t, nil).DB()
	codec := sameBucket{&writeRecorder{entries: make(map[string]recordedValue)}}
	b := checkedStorage()
	b.Mapper = &writeMapper{}
	var operations []string
	scope := func(ctx context.Context, op string) (Scope, error) {
		operations = append(operations, op)
		return checkedScope(ctx, op)
	}
	r, err := NewProtectedRepository(ctx, storeDB, codec, checkedHandlers, b, scope)
	require.NoError(t, err)
	for _, value := range []string{"0012A", "0012a"} {
		_, err = r.Create(ctx, checkedPatient{MRN: &value})
		require.NoError(t, err)
	}
	got, err := r.FindEqual(ctx, MRNField, "0012a")
	require.NoError(t, err)
	require.Equal(t, "0012a", *got.MRN)
	_, err = r.FindEqual(ctx, MRNField, "12a")
	require.True(t, IsRecordNotFound(err))
	require.Equal(t, []string{"create", "create", "find_equal", "find_equal"}, operations)
}
