package repository

import (
	"context"
	"database/sql"
	"reflect"
	"testing"

	goerrors "github.com/goliatone/go-errors"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/uptrace/bun"
	"github.com/uptrace/bun/dialect/sqlitedialect"
)

type protectedContact struct {
	Email string `encrypt:"true"`
}

type contactAlias = protectedContact

type protectedLegacyRow struct {
	*contactAlias
	ID   uuid.UUID `bun:"id,pk"`
	Name string    `encrypt:"-"`
}

func TestProtectedLegacyTags(t *testing.T) {
	for _, raw := range []string{
		"", `encrypt:"-"`, `json:"encrypt" bun:"encrypted"`,
		`json:"name" encrypt:"-" other:"a\"b"`, `myencrypt:"true"`,
	} {
		require.False(t, blocksLegacyTag(raw), raw)
	}
	for _, raw := range []string{
		`encrypt:"true"`, `encrypt:""`, `encrypt:"true`, `encrypt:true`,
		`encrypt:"-" encrypt:"true"`, `encrypt:"-" encrypt:"-"`,
		`encrypt:"-,searchable"`, `encrypt:"true,unknown"`, `encrypt:"\x2d"`,
		`json:"a"encrypt:"-"`, `encrypt:"-" broken`,
	} {
		require.True(t, blocksLegacyTag(raw), raw)
	}

	type recursive struct {
		Parent  *recursive
		Contact *contactAlias `bun:"embed:contact_"`
	}
	require.True(t, blocksLegacyModel(reflect.TypeFor[recursive]()))
	require.True(t, blocksLegacyModel(reflect.TypeFor[struct{ contactAlias }]()))
	require.False(t, blocksLegacyModel(reflect.TypeFor[struct {
		Unmapped *contactAlias `bun:"-"`
	}]()))
}

func TestProtectedLegacyDeniesBeforeSQL(t *testing.T) {
	sqldb, err := sql.Open("sqlite3", ":memory:")
	require.NoError(t, err)
	database := bun.NewDB(sqldb, sqlitedialect.New())
	t.Cleanup(func() { require.NoError(t, database.Close()) })
	tx, err := database.Begin()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, tx.Rollback()) })
	hook := &countHook{}
	database.AddQueryHook(hook)
	ctx := context.Background()
	h := ModelHandlers[*protectedLegacyRow]{
		NewRecord:         func() *protectedLegacyRow { panic("unexpected factory call") },
		GetID:             func(*protectedLegacyRow) uuid.UUID { panic("unexpected ID lookup") },
		SetID:             func(*protectedLegacyRow, uuid.UUID) { panic("unexpected ID mutation") },
		ResolveIdentifier: func(string) []IdentifierOption { panic("unexpected identifier lookup") },
	}
	option := func(*bun.DB) { panic("unexpected DB option") }
	resolver := WithRecordLookupResolver(func(*protectedLegacyRow) []SelectCriteria { panic("unexpected lookup") })
	require.Panics(t, func() { MustNewRepository(database, h) })
	require.Panics(t, func() { MustNewRepositoryWithOptions(database, h) })
	require.Panics(t, func() { MustNewRepositoryWithConfig(database, h, nil) })

	row := &protectedLegacyRow{}
	rows := []*protectedLegacyRow{row}
	id := uuid.NewString()
	check := func(result ...any) {
		t.Helper()
		denial, ok := result[len(result)-1].(error)
		require.True(t, ok)
		fields, ok := goerrors.GetValidationErrors(denial)
		require.True(t, ok, "expected model validation error, got %v", denial)
		require.NotEmpty(t, fields)
		require.Equal(t, "model", fields[0].Field)
		for _, v := range result[:len(result)-1] {
			require.Zero(t, v)
		}
	}

	for _, r := range []Repository[*protectedLegacyRow]{
		NewRepository(database, h),
		NewRepositoryWithOptions(database, h, option),
		NewRepositoryWithConfig(database, h, []Option{option}, resolver, WithAllowFullTableDelete(true)),
	} {
		validator, ok := r.(Validator)
		require.True(t, ok)
		check(validator.Validate())
		require.Panics(t, validator.MustValidate)
		check(r.Raw(ctx, "SELECT 1"))
		check(r.RawTx(ctx, tx, "SELECT 1"))
		check(r.Get(ctx))
		check(r.GetTx(ctx, tx))
		check(r.GetByID(ctx, id))
		check(r.GetByIDTx(ctx, tx, id))
		check(r.List(ctx))
		check(r.ListTx(ctx, tx))
		check(r.Count(ctx))
		check(r.CountTx(ctx, tx))
		check(r.GetByIdentifier(ctx, "email"))
		check(r.GetByIdentifierTx(ctx, tx, "email"))
		check(r.GetOrCreate(ctx, row))
		check(r.GetOrCreateTx(ctx, tx, row))
		check(r.Create(ctx, row))
		check(r.CreateTx(ctx, tx, row))
		check(r.CreateMany(ctx, rows))
		check(r.CreateManyTx(ctx, tx, nil))
		check(r.Update(ctx, row))
		check(r.UpdateTx(ctx, tx, row))
		check(r.UpdateMany(ctx, rows))
		check(r.UpdateManyTx(ctx, tx, nil))
		check(r.Upsert(ctx, row))
		check(r.UpsertTx(ctx, tx, row))
		check(r.UpsertMany(ctx, rows))
		check(r.UpsertManyTx(ctx, tx, nil))
		check(r.Delete(ctx, row))
		check(r.DeleteTx(ctx, tx, row))
		check(r.DeleteWhere(ctx))
		check(r.DeleteWhereTx(ctx, tx))
		check(r.DeleteMany(ctx))
		check(r.DeleteManyTx(ctx, tx))
		check(r.ForceDelete(ctx, row))
		check(r.ForceDeleteTx(ctx, tx, row))
		check(UpdateByIDWithMapPatch(ctx, r, id, nil, nil))
		check(UpdateByIDWithMapPatchTx(ctx, r, tx, id, nil, nil))
	}
	require.Zero(t, hook.before)
	require.Zero(t, *row)
}

func TestProtectedLegacyDynamicModels(t *testing.T) {
	var current any = &TestUser{}
	r := NewRepository(db, ModelHandlers[any]{
		NewRecord: func() any { return current },
		GetID:     func(any) uuid.UUID { panic("unexpected ID lookup") },
		SetID:     func(any, uuid.UUID) { panic("unexpected ID mutation") },
	})
	validator, ok := r.(Validator)
	require.True(t, ok)
	require.NoError(t, validator.Validate())
	current = &protectedLegacyRow{}
	require.Error(t, validator.Validate())
	ctx := context.Background()
	_, err := r.GetTx(ctx, nil)
	require.Error(t, err)
	_, err = r.RawTx(ctx, nil, "SELECT 1")
	require.Error(t, err)
	mixed := []any{&TestUser{}, current}
	_, err = r.CreateManyTx(ctx, nil, mixed)
	require.Error(t, err)
	_, err = r.UpsertManyTx(ctx, nil, mixed)
	require.Error(t, err)
}

func TestProtectedLegacySkipPreservesBulkAndPaging(t *testing.T) {
	type skipped struct {
		bun.BaseModel `bun:"table:legacy_skip_rows"`
		ID            uuid.UUID `bun:"id,pk"`
		Name          string    `encrypt:"-"`
	}
	ctx := context.Background()
	_, err := db.NewCreateTable().Model((*skipped)(nil)).Exec(ctx)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, dropErr := db.NewDropTable().Model((*skipped)(nil)).Exec(ctx)
		require.NoError(t, dropErr)
	})
	handlers := ModelHandlers[*skipped]{
		NewRecord: func() *skipped { return &skipped{} },
		GetID:     func(v *skipped) uuid.UUID { return v.ID },
		SetID:     func(v *skipped, id uuid.UUID) { v.ID = id },
	}
	legacy := MustNewRepository(db, handlers)
	rows := make([]*skipped, 26)
	for i := range rows {
		rows[i] = &skipped{Name: "visible"}
	}
	_, err = legacy.CreateMany(ctx, rows)
	require.NoError(t, err)
	page, total, err := legacy.List(ctx)
	require.NoError(t, err)
	require.Len(t, page, 25)
	require.Equal(t, 26, total)
	require.Equal(t, "visible", page[0].Name)
	unpaged := MustNewRepositoryWithConfig(db, handlers, nil)
	all, _, err := unpaged.List(ctx)
	require.NoError(t, err)
	require.Len(t, all, 26)
	_, err = unpaged.GetByID(ctx, uuid.NewString())
	require.True(t, IsRecordNotFound(err))
}
