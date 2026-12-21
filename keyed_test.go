package repository_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	repo "github.com/goliatone/go-repository-bun"
	"github.com/google/uuid"
	"github.com/uptrace/bun"
)

type entrySummary struct {
	bun.BaseModel `bun:"table:sample_entries,alias:e"`
	Group         string `bun:"group_id"`
	Value         string
}
type numbered struct {
	bun.BaseModel `bun:"table:sample_numbers"`
	Number        int `bun:"number,pk"`
	Value         string
}

func groupScope() repo.FieldScope { return repo.FieldScope{Name: "group", Column: "group_id"} }

func sampleTable(t *testing.T, db *bun.DB, model any) {
	t.Helper()
	_, err := db.NewCreateTable().Model(model).Exec(context.Background())
	scopeMust(t, err)
}

func entries(t *testing.T, db *bun.DB) repo.Keyed[entry, string] {
	t.Helper()
	sampleTable(t, db, (*entry)(nil))
	r, err := repo.NewKeyed[entry](db, repo.KeyOptions[string]{Scopes: []repo.FieldScope{groupScope()}})
	scopeMust(t, err)
	return r
}

func TestKeyedComposite(t *testing.T) {
	db := openScopeContractDB(t)
	sampleTable(t, db, (*receipt)(nil))
	scopes := []repo.FieldScope{groupScope()}
	r, err := repo.NewKeyed[receipt](db, repo.KeyOptions[receiptKey]{Scopes: scopes})
	scopeMust(t, err)
	scopes[0].Column = "value"
	log := new(statements)
	db.AddQueryHook(log)
	ctx := groupContext("A")
	first := receiptKey{Actor: "alpha", Group: "A", Operation: "save"}
	second := receiptKey{Actor: "beta", Group: "A", Operation: "save"}
	for _, k := range []receiptKey{second, first, {Actor: "alpha", Group: "B", Operation: "save"}, {Actor: "alpha", Group: "A", Operation: "view"}} {
		_, err = r.Create(groupContext(k.Group), receipt{Group: k.Group, Operation: k.Operation, Actor: k.Actor, Value: k.Actor})
		scopeMust(t, err)
	}
	rows, count, err := r.List(ctx, repo.SelectBy("operation", "=", "save"), repo.SelectPaginate(1, 0))
	scopeMust(t, err)
	if count != 2 || len(rows) != 1 || rows[0].Actor != "alpha" {
		t.Fatalf("unstable page: %v/%d", rows, count)
	}
	patch := repo.Patch[receipt]{Columns: []string{"value"}, Values: receipt{Actor: "beta", Group: "B", Value: ""}}
	scopeMust(t, r.Update(ctx, first, patch))
	row, err := r.Get(ctx, first)
	scopeMust(t, err)
	if row.Value != "" || row.Actor != "alpha" || row.Group != "A" {
		t.Fatal(row)
	}
	scopeMust(t, r.Delete(ctx, first))
	if _, err = r.Get(ctx, first); !repo.IsRecordNotFound(err) {
		t.Fatal("deleted key still present", err)
	}
	for _, k := range []receiptKey{second, {Actor: "alpha", Group: "B", Operation: "save"}, {Actor: "alpha", Group: "A", Operation: "view"}} {
		got, e := r.Get(groupContext(k.Group), k)
		scopeMust(t, e)
		if got.Value != k.Actor {
			t.Fatal("wrong row mutated", k)
		}
	}
	queries := log.sql()
	if strings.Contains(queries, `"id"`) || !strings.Contains(queries, `ORDER BY "r"."group_id" ASC, "r"."operation" ASC, "r"."actor" ASC`) {
		t.Fatal(queries)
	}
}

func TestKeyedScopeAndProjection(t *testing.T) {
	db := openScopeContractDB(t)
	r := entries(t, db)
	ctx := groupContext("A")
	for _, code := range []string{"A", "B"} {
		row, err := r.Create(groupContext(code), entry{Code: code, Group: code, Value: code})
		scopeMust(t, err)
		if row.Code != code {
			t.Fatal(row)
		}
	}
	reader, err := repo.NewReader[entrySummary](db, groupScope())
	scopeMust(t, err)
	if _, ok := reader.(interface {
		Delete(context.Context, string) error
	}); ok {
		t.Fatal("projection has mutation methods")
	}
	or := func(q *bun.SelectQuery) *bun.SelectQuery { return q.Where("value = ?", "A").WhereOr("value = ?", "B") }
	rows, count, err := reader.List(ctx, or, repo.SelectPaginate(1, 0))
	scopeMust(t, err)
	n, err := reader.Count(ctx, or)
	scopeMust(t, err)
	if len(rows) != 1 || rows[0].Value != "A" || n != 1 || count != 1 {
		t.Fatalf("escaped scope: %v %d %d", rows, count, n)
	}
	patch := repo.Patch[entry]{Columns: []string{"value"}}
	if _, err = r.Get(ctx, "B"); !repo.IsRecordNotFound(err) {
		t.Fatal(err)
	}
	if !repo.IsSQLExpectedCountViolation(r.Update(ctx, "B", patch)) || !repo.IsSQLExpectedCountViolation(r.Delete(ctx, "B")) {
		t.Fatal("cross-owner mutation")
	}
	b, err := r.Get(groupContext("B"), "B")
	scopeMust(t, err)
	if b.Value != "B" {
		t.Fatal(b)
	}
	log := new(statements)
	db.AddQueryHook(log)
	for _, bad := range []context.Context{context.Background(), groupContext(" "), groupContext(42), repo.WithScopes(ctx, "typo"), repo.WithoutDefaultScopes(ctx)} {
		_, _, listErr := reader.List(bad)
		_, countErr := reader.Count(bad)
		_, getErr := r.Get(bad, "A")
		_, createErr := r.Create(bad, entry{Code: "new", Group: "A"})
		for _, e := range []error{listErr, countErr, getErr, createErr, r.Delete(bad, "A"), r.Update(bad, "A", patch)} {
			if !errors.Is(e, repo.ErrRequiredScope) {
				t.Fatal("expected scope rejection", e)
			}
		}
	}
	if _, err = r.Create(ctx, entry{Code: "new", Group: "B"}); !errors.Is(err, repo.ErrRequiredScope) {
		t.Fatal("owner mismatch", err)
	}
	for _, names := range [][]string{nil, {"code"}, {"group_id"}, {"value", "value"}, {"unknown"}, {"value = 42"}} {
		patch.Columns = names
		if !errors.Is(r.Update(ctx, "A", patch), repo.ErrInvalidPatch) {
			t.Fatal(names)
		}
	}
	if log.sql() != "" {
		t.Fatal("rejection executed SQL", log.sql())
	}
}

func TestKeyedAssignment(t *testing.T) {
	db := openScopeContractDB(t)
	ctx := context.Background()
	sampleTable(t, db, (*scopedResource)(nil))
	r, err := repo.NewKeyed[scopedResource](db, repo.KeyOptions[uuid.UUID]{Generate: uuid.NewRandom})
	scopeMust(t, err)
	for _, id := range []uuid.UUID{uuid.Nil, uuid.New()} {
		created, e := r.Create(ctx, scopedResource{ID: id})
		scopeMust(t, e)
		if created.ID == uuid.Nil || (id != uuid.Nil && created.ID != id) {
			t.Fatal("unexpected UUID")
		}
		got, e := r.Get(ctx, created.ID)
		scopeMust(t, e)
		if got.ID != created.ID {
			t.Fatal("UUID round trip")
		}
	}
	sampleTable(t, db, (*numbered)(nil))
	ints, err := repo.NewKeyed[numbered](db, repo.KeyOptions[int]{AllowZero: []string{"number"}})
	scopeMust(t, err)
	for _, n := range []int{0, 7} {
		_, e := ints.Create(ctx, numbered{Number: n, Value: "ok"})
		scopeMust(t, e)
		got, e := ints.Get(ctx, n)
		scopeMust(t, e)
		if got.Number != n || got.Value != "ok" {
			t.Fatal(got)
		}
	}
	required, err := repo.NewKeyed[numbered](db, repo.KeyOptions[int]{})
	scopeMust(t, err)
	if _, err = required.Create(ctx, numbered{}); !errors.Is(err, repo.ErrInvalidKey) {
		t.Fatal(err)
	}
	if _, err = required.Get(ctx, 0); !errors.Is(err, repo.ErrInvalidKey) {
		t.Fatal(err)
	}
}

func TestKeyedInvalidBeforeSQL(t *testing.T) {
	db := openScopeContractDB(t)
	log := new(statements)
	db.AddQueryHook(log)
	type duplicate struct {
		A string `bun:"actor"`
		B string `bun:"actor"`
		C string `bun:"operation"`
	}
	type missing struct {
		Group string `bun:"group_id"`
		Actor string `bun:"actor"`
	}
	type wrong struct {
		A string `bun:"actor"`
		B int    `bun:"group_id"`
		C string `bun:"operation"`
	}
	type untagged struct{ Actor, Group, Operation string }
	_, a := repo.NewKeyed[receipt](db, repo.KeyOptions[duplicate]{})
	_, b := repo.NewKeyed[receipt](db, repo.KeyOptions[missing]{})
	_, c := repo.NewKeyed[receipt](db, repo.KeyOptions[wrong]{})
	_, d := repo.NewKeyed[receipt](db, repo.KeyOptions[untagged]{})
	_, e := repo.NewKeyed[entrySummary](db, repo.KeyOptions[string]{})
	_, f := repo.NewKeyed[entry](db, repo.KeyOptions[string]{AllowZero: []string{"code"}})
	_, g := repo.NewKeyed[entry](db, repo.KeyOptions[int]{})
	_, h := repo.NewReader[entry](db, repo.FieldScope{Name: "group", Column: "bad"})
	_, i := repo.NewReader[*entry](db)
	_, j := repo.NewReader[entry](nil)
	generated, k := repo.NewKeyed[entry](db, repo.KeyOptions[string]{Generate: func() (string, error) { return "", nil }})
	scopeMust(t, k)
	if _, err := generated.Create(context.Background(), entry{}); !errors.Is(err, repo.ErrInvalidKey) {
		t.Fatal(err)
	}
	for index, err := range []error{a, b, c, d, e, f, g, h, i, j} {
		if err == nil {
			t.Fatal("accepted bad definition", index)
		}
	}
	r, err := repo.NewKeyed[receipt](db, repo.KeyOptions[receiptKey]{})
	scopeMust(t, err)
	ctx := context.Background()
	key := receiptKey{Group: "A", Actor: " ", Operation: "save"}
	_, getErr := r.Get(ctx, key)
	_, createErr := r.Create(ctx, receipt{Group: key.Group, Operation: key.Operation})
	for _, failure := range []error{getErr, createErr, r.Delete(ctx, key), r.Update(ctx, key, repo.Patch[receipt]{Columns: []string{"value"}})} {
		if !errors.Is(failure, repo.ErrInvalidKey) {
			t.Fatal(failure)
		}
	}
	if log.sql() != "" {
		t.Fatal("invalid metadata or key executed SQL", log.sql())
	}
}

func TestKeyedUUIDScopeAndGeneration(t *testing.T) {
	type item struct {
		bun.BaseModel `bun:"table:sample_items,alias:i"`
		Code          string    `bun:"code,pk"`
		Owner         uuid.UUID `bun:"group_id"`
	}
	db := openScopeContractDB(t)
	sampleTable(t, db, (*item)(nil))
	id := uuid.New()
	calls := 0
	r, err := repo.NewKeyed[item](db, repo.KeyOptions[string]{
		Scopes:   []repo.FieldScope{groupScope()},
		Generate: func() (string, error) { calls++; return "generated", nil },
	})
	scopeMust(t, err)
	ctx := groupContext(&id)
	for _, code := range []string{"given", ""} {
		created, e := r.Create(ctx, item{Code: code, Owner: id})
		scopeMust(t, e)
		if created.Owner != id || (code != "" && created.Code != code) {
			t.Fatal(created)
		}
	}
	row, err := r.Get(groupContext(id.String()), "generated")
	scopeMust(t, err)
	if calls != 1 || row.Owner != id {
		t.Fatal(calls, row)
	}
	log := new(statements)
	db.AddQueryHook(log)
	for _, bad := range []any{uuid.Nil, uuid.Nil.String(), "bad"} {
		if _, err = r.Count(groupContext(bad)); !errors.Is(err, repo.ErrRequiredScope) {
			t.Fatal(err)
		}
	}
	if _, err = r.Create(ctx, item{Owner: uuid.New()}); !errors.Is(err, repo.ErrRequiredScope) || calls != 1 {
		t.Fatal(err, calls)
	}
	if _, err = repo.NewKeyed[numbered](db, repo.KeyOptions[int]{AllowZero: []string{"number"}, Generate: func() (int, error) { return 1, nil }}); !errors.Is(err, repo.ErrInvalidKey) {
		t.Fatal(err)
	}
	if log.sql() != "" {
		t.Fatal(log.sql())
	}
}
