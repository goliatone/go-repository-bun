package repository_test

import (
	"context"
	"errors"
	"testing"

	repo "github.com/goliatone/go-repository-bun"
	"github.com/uptrace/bun"
)

// Some models stamp defaults in BeforeAppendModel. A default must never
// override the primary key or the owner validated by Create.
type stampedEntry struct {
	bun.BaseModel `bun:"table:sample_stamped,alias:s"`
	Code          string `bun:"code,pk"`
	Group         string `bun:"group_id"`
	Value         string
}

func (e *stampedEntry) BeforeAppendModel(_ context.Context, q bun.Query) error {
	if selectQuery, ok := q.(*bun.SelectQuery); ok {
		selectQuery.Where("value <> ?", "hidden")
	}
	if _, ok := q.(*bun.InsertQuery); ok {
		e.Code = "default"
		e.Group = "other"
		e.Value = "stamped"
	}
	return nil
}

func TestKeyedInsertPreservesValidatedFields(t *testing.T) {
	db := openScopeContractDB(t)
	sampleTable(t, db, (*stampedEntry)(nil))
	r, err := repo.NewKeyed[stampedEntry](db, repo.KeyOptions[string]{Scopes: []repo.FieldScope{groupScope()}})
	scopeMust(t, err)
	ctx := groupContext("A")
	row, err := r.Create(ctx, stampedEntry{Code: "assigned", Group: "A"})
	scopeMust(t, err)
	if row.Code != "assigned" || row.Group != "A" || row.Value != "stamped" {
		t.Fatal("insert changed validated fields", row)
	}
	got, err := r.Get(ctx, "assigned")
	scopeMust(t, err)
	if got != row {
		t.Fatal("stored row differs from create result", got)
	}
	// An exact-key read must still execute the single-model select hook.
	scopeMust(t, r.Update(ctx, "assigned", repo.Patch[stampedEntry]{Columns: []string{"value"}, Values: stampedEntry{Value: "hidden"}}))
	if _, err = r.Get(ctx, "assigned"); !repo.IsRecordNotFound(err) {
		t.Fatal("select hook was skipped", err)
	}
	n, err := r.Count(groupContext("other"))
	scopeMust(t, err)
	if n != 0 {
		t.Fatal("insert escaped scope")
	}
}

func TestKeyedRejectsAmbiguousRead(t *testing.T) {
	db := openScopeContractDB(t)
	ctx := groupContext("A")
	_, err := db.ExecContext(ctx, "CREATE TABLE sample_entries (code TEXT, group_id TEXT, value TEXT, version INTEGER)")
	scopeMust(t, err)
	_, err = db.ExecContext(ctx, "INSERT INTO sample_entries VALUES ('a','A','one',1), ('a','B','two',2), ('a','A','three',3)")
	scopeMust(t, err)
	r, err := repo.NewKeyed[entry](db, repo.KeyOptions[string]{Scopes: []repo.FieldScope{groupScope()}})
	scopeMust(t, err)
	got, err := r.Get(ctx, "a")
	if !errors.Is(err, repo.ErrMultipleRows) || got != (entry{}) {
		t.Fatal("ambiguous key returned a row", got, err)
	}
	got, err = r.Get(groupContext("B"), "a")
	scopeMust(t, err)
	if got.Value != "two" {
		t.Fatal(got)
	}
	if !repo.IsSQLExpectedCountViolation(r.Delete(ctx, "a")) {
		t.Fatal("delete missed count mismatch")
	}
	n, err := r.Count(ctx)
	scopeMust(t, err)
	if n != 2 {
		t.Fatal("failed delete did not roll back")
	}
}

func TestKeyedRejectsExpressionFields(t *testing.T) {
	type invalidKey struct {
		Key bun.Safe `bun:"code,pk"`
	}
	type invalidOwner struct {
		Group bun.Ident `bun:"group_id"`
	}
	db := openScopeContractDB(t)
	if _, err := repo.NewKeyed[invalidKey](db, repo.KeyOptions[bun.Safe]{}); !errors.Is(err, repo.ErrInvalidKey) {
		t.Errorf("SQL expression key accepted: %v", err)
	}
	if _, err := repo.NewReader[invalidOwner](db, groupScope()); !errors.Is(err, repo.ErrRequiredScope) {
		t.Errorf("SQL expression owner accepted: %v", err)
	}
}

// Bun may omit a column in favor of its database default when a model
// hook clears a non-null field. The write must fail inside the transaction.
type defaultedEntry struct {
	bun.BaseModel `bun:"table:sample_defaults"`
	Code          string `bun:"code,pk"`
	Group         string `bun:"group_id,notnull,default:'other'"`
}

func (e *defaultedEntry) BeforeAppendModel(_ context.Context, q bun.Query) error {
	if _, ok := q.(*bun.InsertQuery); ok {
		e.Group = ""
	}
	return nil
}
func TestKeyedInsertDefaultCannotChangeOwner(t *testing.T) {
	db := openScopeContractDB(t)
	sampleTable(t, db, (*defaultedEntry)(nil))
	r, err := repo.NewKeyed[defaultedEntry](db, repo.KeyOptions[string]{Scopes: []repo.FieldScope{groupScope()}})
	scopeMust(t, err)
	ctx := groupContext("A")
	for _, borrowed := range []bool{false, true} {
		if borrowed {
			err = db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
				_, e := r.CreateTx(ctx, tx, defaultedEntry{Code: "one", Group: "A"})
				return e
			})
		} else {
			_, err = r.Create(ctx, defaultedEntry{Code: "one", Group: "A"})
		}
		if !errors.Is(err, repo.ErrRequiredScope) {
			t.Fatalf("expected ownership mismatch, got %v", err)
		}
		n, e := r.Count(groupContext("other"))
		scopeMust(t, e)
		if n != 0 {
			t.Fatal("wrong owner committed")
		}
	}
}
