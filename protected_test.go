package repository

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/uptrace/bun"
	"github.com/uptrace/bun/dialect/sqlitedialect"
)

type checkedPatient struct {
	ID        [16]byte
	Group     *string `bun:"owner_group"`
	MRN       *string `encrypt:"true,key=identity,searchable,index=mrn_idx"`
	Note      string  `encrypt:"-"`
	Revision  int64
	DeletedAt *time.Time `bun:"deleted_at"`
}
type checkedRow struct {
	ID        [16]byte   `bun:"id"`
	Namespace string     `bun:"namespace"`
	Group     string     `bun:"owner_group"`
	AssignMRN bool       `bun:"-"`
	MRN       []byte     `bun:"sealed_mrn"`
	MRNIndex  []byte     `bun:"mrn_idx"`
	Note      string     `bun:"note"`
	Revision  int64      `bun:"revision"`
	DeletedAt *time.Time `bun:"deleted_at"`
}

type checkedClient struct {
	FieldCodec // data operations panic if called during enrollment
	database   *bun.DB
	outage     error
	calls      int
}

func (c *checkedClient) DB() *bun.DB { return c.database }
func (c *checkedClient) CheckPolicy(_ context.Context, policy string, searchable bool) error {
	c.calls++
	if policy != "identity" || !searchable {
		return Config
	}
	return c.outage
}

type checkedBinding struct {
	Mapper[checkedPatient, checkedRow]
	stale, skip bool
}

func (b checkedBinding) Bind(ctx context.Context, c FieldCodec) error {
	if b.stale {
		return Config
	}
	if b.skip {
		return nil
	}
	return c.CheckPolicy(ctx, "identity", true)
}

func checkedStorage() StorageBinding[checkedPatient, checkedRow] {
	return StorageBinding[checkedPatient, checkedRow]{
		Mapper: checkedBinding{},
		Storage: StorageMapping{Table: "patients", Model: "patient.v1", Fields: []StorageField{
			{Path: "MRN", ID: "mrn.v1", Column: "sealed_mrn", Max: 1 << 20, Normalizer: "exact.v1"},
		}},
	}
}

func checkedDB(t *testing.T, change func(*ProtectedSchema)) *checkedClient {
	t.Helper()
	sqldb, err := sql.Open("sqlite3", ":memory:")
	require.NoError(t, err)
	sqldb.SetMaxOpenConns(1)
	database := bun.NewDB(sqldb, sqlitedialect.New())
	t.Cleanup(func() { require.NoError(t, database.Close()) })
	schema, err := DescribeProtectedStorage[checkedPatient, checkedRow](checkedStorage().Storage)
	require.NoError(t, err)
	if change != nil {
		change(&schema)
	}
	for _, ddl := range append([]string{StoreMarkerDDL, schema.TableSQL}, schema.IndexSQL...) {
		_, err = sqldb.ExecContext(context.Background(), ddl)
		require.NoError(t, err)
	}
	_, err = sqldb.ExecContext(context.Background(), `INSERT INTO bun_protected_stores VALUES ('patients',?)`, schema.Fingerprint)
	require.NoError(t, err)
	return &checkedClient{database: database}
}

var checkedHandlers = ModelHandlers[checkedPatient]{NewRecord: func() checkedPatient { return checkedPatient{} }}

func checkedScope(context.Context, string) (Scope, error) {
	return Scope{Namespace: "site-A", Group: "A"}, nil
}

func checkedRoutes(t *testing.T, c *checkedClient, m Mapper[checkedPatient, checkedRow], s ScopeProvider, want error) []ProtectedRepository[checkedPatient] {
	t.Helper()
	ctx := context.Background()
	a, e1 := NewRepositoryFromClient(ctx, c, checkedHandlers, m, s)
	b, e2 := NewProtectedRepository(ctx, c.DB(), c, checkedHandlers, m, s)
	if want != nil {
		require.ErrorIs(t, e1, want)
		require.ErrorIs(t, e2, want)
		require.Nil(t, a)
		require.Nil(t, b)
	} else {
		require.NoError(t, e1)
		require.NoError(t, e2)
		require.NotNil(t, a)
		require.NotNil(t, b)
	}
	return []ProtectedRepository[checkedPatient]{a, b}
}

func TestProtectedEnrollment(t *testing.T) {
	c := checkedDB(t, nil)
	binding := checkedStorage()
	checkedRoutes(t, c, binding, checkedScope, nil)
	require.Equal(t, 2, c.calls)
	before := c.DB().DBStats().Queries
	checkedRoutes(t, c, binding, nil, Config)
	checkedRoutes(t, c, checkedBinding{}, checkedScope, Config)
	binding.Mapper = checkedBinding{stale: true}
	checkedRoutes(t, c, binding, checkedScope, Config)
	binding.Mapper = checkedBinding{skip: true}
	checkedRoutes(t, c, binding, checkedScope, Config)
	binding = checkedStorage()
	c.outage = errors.New("policy unavailable")
	checkedRoutes(t, c, binding, checkedScope, c.outage)
	require.Equal(t, before, c.DB().DBStats().Queries)
	var missing *checkedClient
	ctx := context.Background()
	_, err := NewRepositoryFromClient(ctx, missing, checkedHandlers, binding, checkedScope)
	require.ErrorIs(t, err, Config)
	_, err = NewProtectedRepository(ctx, c.DB(), missing, checkedHandlers, binding, checkedScope)
	require.ErrorIs(t, err, Config)
	_, err = NewProtectedRepository(ctx, new(bun.DB), c, checkedHandlers, binding, checkedScope)
	require.ErrorIs(t, err, Config)
	h := checkedHandlers
	h.ResolveIdentifier = func(string) []IdentifierOption { panic("resolver") }
	_, err = NewRepositoryFromClient(ctx, c, h, binding, checkedScope)
	require.ErrorIs(t, err, Unsupported)
}

func TestProtectedSchemaDrift(t *testing.T) {
	for name, change := range map[string]func(*ProtectedSchema){
		"marker":        func(s *ProtectedSchema) { s.Fingerprint = "stale" },
		"missing index": func(s *ProtectedSchema) { s.IndexSQL = nil },
		"partial index": func(s *ProtectedSchema) { s.IndexSQL[0] += " WHERE 0" },
		"wrong key":     func(s *ProtectedSchema) { s.IndexSQL[0] = strings.ReplaceAll(s.IndexSQL[0], `"namespace"`, `"note"`) },
		"wrong width":   func(s *ProtectedSchema) { s.TableSQL = strings.ReplaceAll(s.TableSQL, "=32", "=16") },
		"type": func(s *ProtectedSchema) {
			s.TableSQL = strings.ReplaceAll(s.TableSQL, `"sealed_mrn" BLOB`, `"sealed_mrn" TEXT`)
		},
		"unsafe default": func(s *ProtectedSchema) {
			s.TableSQL = strings.ReplaceAll(s.TableSQL, `"sealed_mrn" BLOB`, `"sealed_mrn" BLOB DEFAULT x'00'`)
		},
		"ownership collation": func(s *ProtectedSchema) {
			s.TableSQL = strings.ReplaceAll(s.TableSQL, `"owner_group" TEXT`, `"owner_group" TEXT COLLATE NOCASE`)
		},
	} {
		t.Run(name, func(t *testing.T) { checkedRoutes(t, checkedDB(t, change), checkedStorage(), checkedScope, Config) })
	}
}

func TestProtectedMappingDrift(t *testing.T) {
	for _, modify := range []func(*StorageMapping){
		func(s *StorageMapping) { s.Table = "patients; DROP TABLE patients" },
		func(s *StorageMapping) { s.Fields = nil },
		func(s *StorageMapping) { s.Fields[0].Path = "Note" },
		func(s *StorageMapping) { s.Fields[0].Column = "owner_group" },
		func(s *StorageMapping) { s.Fields[0].Max = 0 },
		func(s *StorageMapping) { s.Fields[0].Normalizer = "casefold" },
	} {
		s := checkedStorage().Storage
		modify(&s)
		_, err := DescribeProtectedStorage[checkedPatient, checkedRow](s)
		require.ErrorIs(t, err, Config)
	}
	type stale struct {
		ID    [16]byte
		Group *string `bun:"owner_group"`
		MRN   *string
	}
	_, err := DescribeProtectedStorage[stale, checkedRow](checkedStorage().Storage)
	require.ErrorIs(t, err, Config)
	type wrongID struct{ ID int }
	_, err = DescribeProtectedStorage[wrongID, checkedRow](checkedStorage().Storage)
	require.ErrorIs(t, err, Config)
}

func TestProtectedMandatoryScope(t *testing.T) {
	c := checkedDB(t, nil)
	ctx := context.Background()
	target := Scope{Namespace: "site-A", Group: "A"}
	authorized := []Scope{target}
	resolve := func(_ context.Context, op string) (Scope, error) {
		require.Contains(t, []string{"create", "update"}, op)
		return SingleScope(authorized...)
	}
	for _, repo := range checkedRoutes(t, c, checkedStorage(), resolve, nil) {
		before := c.DB().DBStats().Queries
		r, ok := repo.(*protectedRepo[checkedPatient, checkedRow])
		require.True(t, ok)
		a, b := "A", "B"
		v := checkedPatient{ID: uuid.New(), Group: &b, Revision: 1}
		for _, call := range []func(context.Context, checkedPatient) (checkedPatient, error){repo.Create, repo.Update} {
			result, err := call(ctx, v)
			require.ErrorIs(t, err, Denied)
			require.Zero(t, result)
		}
		_, err := r.prepareWrite(ctx, "update", v, Selection{})
		require.ErrorIs(t, err, Denied)
		v.Group = &a
		for _, sel := range []Selection{{Owner: true}, {Owner: true, Clear: true}} {
			_, err = r.prepareWrite(ctx, "update", v, sel)
			require.ErrorIs(t, err, Denied)
		}
		_, err = r.prepareWrite(ctx, "update", v, Selection{Callback: true})
		require.ErrorIs(t, err, Unsupported)
		for _, unsafe := range []context.Context{WithoutDefaultScopes(ctx), WithScopes(ctx, "or"), WithScopeData(ctx, "foreign", true)} {
			_, err = repo.Update(unsafe, v)
			require.ErrorIs(t, err, Unsupported)
		}
		for _, authorized = range [][]Scope{nil, {target, target}, {{Group: a}}, {{Namespace: "site-A", Group: " "}}} {
			_, err = repo.Update(ctx, v)
			require.ErrorIs(t, err, Denied)
		}
		authorized = []Scope{target}
		update, err := r.prepareWrite(ctx, "update", v, Selection{MRN: true})
		require.NoError(t, err)
		require.Equal(t, `"namespace" = ? AND "owner_group" = ? AND "id" = ? AND "revision" = ? AND "deleted_at" IS NULL`, update.predicate.where)
		require.Equal(t, []any{"site-A", "A", v.ID[:], int64(1)}, update.predicate.args)
		create, err := r.prepareWrite(ctx, "create", checkedPatient{}, Selection{MRN: true})
		require.NoError(t, err)
		require.NotZero(t, create.value.ID)
		require.Nil(t, create.value.Group)
		require.Equal(t, target, create.predicate.scope)
		_, err = r.plan.predicate(target, "get_by_id", uuid.Nil, 0)
		require.ErrorIs(t, err, Invalid)
		_, err = r.plan.predicate(target, "list OR 1=1", uuid.Nil, 0)
		require.ErrorIs(t, err, Unsupported)
		_, err = r.plan.predicate(target, "find_equal", uuid.Nil, 0)
		require.ErrorIs(t, err, Unsupported)
		_, err = r.plan.predicate(target, "count", v.ID, 0)
		require.ErrorIs(t, err, Unsupported)
		require.Equal(t, before, c.DB().DBStats().Queries)
	}
}

// A predicate must be safe when executed by the target driver. Use only
// synthetic rows and the internal predicate, independent of the CRUD writer.
func TestProtectedSQLitePredicate(t *testing.T) {
	c := checkedDB(t, nil)
	ctx := context.Background()
	repo, err := NewRepositoryFromClient(ctx, c, checkedHandlers, checkedStorage(), checkedScope)
	require.NoError(t, err)
	r, ok := repo.(*protectedRepo[checkedPatient, checkedRow])
	require.True(t, ok)
	a := Scope{Namespace: "site-A", Group: "A"}
	id := uuid.New()
	insert := func(key uuid.UUID, ns, group string, deleted any) {
		t.Helper()
		_, insertErr := c.DB().DB.ExecContext(ctx, `INSERT INTO patients(id,namespace,owner_group,note,deleted_at) VALUES(?,?,?,'ok',?)`, key[:], ns, group, deleted)
		require.NoError(t, insertErr)
	}
	insert(id, a.Namespace, a.Group, nil)
	insert(uuid.New(), "site-B", a.Group, nil)
	insert(uuid.New(), a.Namespace, "B", nil)
	insert(uuid.New(), a.Namespace, a.Group, "2026-01-02")
	for _, tc := range []struct {
		scope     Scope
		operation string
		id        uuid.UUID
		revision  int64
		expected  int
	}{
		{a, "list", uuid.Nil, 0, 1},
		{a, "get_by_id", id, 0, 1},
		{a, "update", id, 2, 0},
		{a, "delete", id, 1, 1},
		{Scope{"site-B", "A"}, "get_by_id", id, 0, 0},
		{Scope{"site-A", "A' OR 1=1 --"}, "count", uuid.Nil, 0, 0},
	} {
		pred, predErr := r.plan.predicate(tc.scope, tc.operation, tc.id, tc.revision)
		require.NoError(t, predErr)
		var total int
		scanErr := c.DB().DB.QueryRowContext(ctx, "SELECT count(*) FROM main.patients WHERE "+pred.where, pred.args...).Scan(&total)
		require.NoError(t, scanErr)
		require.Equal(t, tc.expected, total)
	}
	for _, sqlText := range []string{
		"UPDATE patients SET mrn_idx=zeroblob(32)",
		"UPDATE patients SET sealed_mrn=x'01',mrn_idx=zeroblob(31)",
		"UPDATE patients SET sealed_mrn='plaintext',mrn_idx=zeroblob(32)",
		"UPDATE patients SET id=zeroblob(16)",
	} {
		_, execErr := c.DB().DB.ExecContext(ctx, sqlText)
		require.Error(t, execErr)
	}
}
