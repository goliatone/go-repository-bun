package repository_test

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"path/filepath"
	"strings"
	"testing"

	dbErrors "github.com/goliatone/go-errors"
	repo "github.com/goliatone/go-repository-bun"
	"github.com/uptrace/bun"
	"github.com/uptrace/bun/dialect/sqlitedialect"
)

func change(value string) repo.Patch[entry] {
	return repo.Patch[entry]{Columns: []string{"value"}, Values: entry{Value: value, Version: 99}, Revision: &repo.Revision{Column: "version", Expected: 1}}
}

func TestCheckedRace(t *testing.T) {
	db := openScopeContractDB(t)
	r := entries(t, db)
	ctx := groupContext("A")
	_, err := r.Create(ctx, entry{Code: "shared", Group: "A", Value: "original", Version: 1})
	scopeMust(t, err)
	if !repo.IsSQLExpectedCountViolation(r.Update(groupContext("B"), "shared", change("other"))) {
		t.Fatal("wrong owner accepted")
	}
	type outcome struct {
		value string
		err   error
	}
	start := make(chan struct{})
	result := make(chan outcome, 2)
	for _, v := range []string{"first", "second"} {
		go func() {
			<-start
			result <- outcome{v, r.Update(ctx, "shared", change(v))}
		}()
	}
	close(start)
	winner, loser := <-result, <-result
	if winner.err != nil {
		winner, loser = loser, winner
	}
	scopeMust(t, winner.err)
	if !repo.IsSQLExpectedCountViolation(loser.err) {
		t.Fatalf("expected stale update: %v", loser.err)
	}
	row, err := r.Get(ctx, "shared")
	scopeMust(t, err)
	if row.Version != 2 || row.Value != winner.value {
		t.Fatal(row, winner)
	}
}

func TestCheckedPredicates(t *testing.T) {
	db := openScopeContractDB(t)
	sampleTable(t, db, (*receipt)(nil))
	ctx := groupContext("A")
	r, err := repo.NewKeyed[receipt](db, repo.KeyOptions[receiptKey]{Scopes: []repo.FieldScope{groupScope()}})
	scopeMust(t, err)
	for _, actor := range []string{"one", "two"} {
		_, err = r.Create(ctx, receipt{Group: "A", Actor: actor, Operation: "save", Version: 1})
		scopeMust(t, err)
	}
	key := receiptKey{Group: "A", Actor: "one", Operation: "save"}
	patch := repo.Patch[receipt]{Columns: []string{"value"}, Values: receipt{Value: "ok"}, Revision: &repo.Revision{Column: "version", Expected: 1}}
	log := new(statements)
	db.AddQueryHook(log)
	scopeMust(t, r.Update(ctx, key, patch))
	query := log.sql()
	for _, needle := range []string{`"version" = "version" + 1`, `"actor" = 'one'`, `"operation" = 'save'`, `"version" = 1`} {
		if !strings.Contains(query, needle) {
			t.Fatal(query)
		}
	}
	if strings.Count(query, `"group_id" = 'A'`) != 2 {
		t.Fatal("owner and key must both be enforced", query)
	}
	if !repo.IsSQLExpectedCountViolation(r.Update(ctx, key, patch)) {
		t.Fatal("accepted stale revision")
	}
	key.Actor = "two"
	other, err := r.Get(ctx, key)
	scopeMust(t, err)
	if other.Version != 1 || other.Value != "" {
		t.Fatal(other)
	}
}

func TestCheckedAtomicity(t *testing.T) {
	db := openScopeContractDB(t)
	r := entries(t, db)
	ctx := groupContext("A")
	for _, code := range []string{"one", "two"} {
		_, err := r.Create(ctx, entry{Code: code, Group: "A", Value: "original", Version: 1})
		scopeMust(t, err)
	}
	s := trusted(t, db)
	const update = "UPDATE sample_entries SET value = ? WHERE group_id = ?"
	scopeMust(t, s.ExecExpected(ctx, 0, update, "unchanged", "absent"))
	for _, owner := range []string{"A", "absent"} {
		if err := s.ExecExpected(ctx, 1, update, "unexpected", owner); !repo.IsSQLExpectedCountViolation(err) {
			t.Fatal(err)
		}
	}
	assertOriginal := func() {
		rows, n, e := r.List(ctx)
		scopeMust(t, e)
		if n != 2 || rows[0].Value != "original" || rows[1].Value != "original" || rows[0].Version != 1 {
			t.Fatal(rows, n)
		}
	}
	assertOriginal()
	err := db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		_, e := r.CreateTx(ctx, &tx, entry{Group: "A", Code: "three"})
		scopeMust(t, e)
		scopeMust(t, r.UpdateTx(ctx, tx, "one", change("provisional")))
		got, e := r.GetTx(ctx, tx, "one")
		scopeMust(t, e)
		if got.Version != 2 || got.Value != "provisional" {
			t.Fatal(got)
		}
		scopeMust(t, r.DeleteTx(ctx, tx, "two"))
		e = s.ExecExpectedTx(ctx, &tx, 1, update, "too many", "A")
		if !repo.IsSQLExpectedCountViolation(e) {
			t.Fatal(e)
		}
		rows, total, listErr := r.ListTx(ctx, tx)
		scopeMust(t, listErr)
		n, countErr := r.CountTx(ctx, tx)
		scopeMust(t, countErr)
		if total != 2 || n != 2 || rows[1].Value != "too many" {
			t.Fatal("borrowed transaction was closed or rolled back early")
		}
		return e
	})
	if !repo.IsSQLExpectedCountViolation(err) {
		t.Fatal(err)
	}
	assertOriginal()
	later := errors.New("later service failure")
	err = db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		scopeMust(t, s.ExecExpectedTx(ctx, tx, 2, update, "provisional", "A"))
		return later
	})
	if !errors.Is(err, later) {
		t.Fatal(err)
	}
	assertOriginal()
	err = s.ExecExpected(ctx, 1, "INSERT INTO sample_entries SELECT * FROM sample_entries WHERE group_id = ?", "A")
	if repo.IsSQLExpectedCountViolation(err) || !dbErrors.IsCategory(err, repo.CategoryDatabaseDuplicate) {
		t.Fatal(err)
	}
}

func TestCheckedInvalidBeforeSQL(t *testing.T) {
	db := openScopeContractDB(t)
	r := entries(t, db)
	s := trusted(t, db)
	ctx := groupContext("A")
	other := openScopeContractDB(t)
	foreign, err := other.BeginTx(ctx, nil)
	scopeMust(t, err)
	log := new(statements)
	db.AddQueryHook(log)
	other.AddQueryHook(log)
	for _, handle := range []bun.IDB{nil, (*bun.Tx)(nil), bun.Tx{}, db, foreign, &foreign} {
		_, createErr := r.CreateTx(ctx, handle, entry{Code: "c", Group: "A"})
		_, getErr := r.GetTx(ctx, handle, "c")
		_, execErr := s.ExecTx(ctx, handle, "DELETE FROM sample_entries WHERE group_id = ?", "A")
		for _, failure := range []error{createErr, getErr, execErr, r.UpdateTx(ctx, handle, "c", change("bad")), r.DeleteTx(ctx, handle, "c"), s.ExecExpectedTx(ctx, handle, 1, "DELETE FROM sample_entries WHERE group_id = ?", "A"), s.ScanOneTx(ctx, handle, new(int), "SELECT 1")} {
			if !errors.Is(failure, repo.ErrInvalidTransaction) {
				t.Fatal(failure)
			}
		}
	}
	for _, rev := range []repo.Revision{{Column: "value"}, {Column: "group_id"}, {Column: "code"}, {Column: "missing"}, {Column: "version", Expected: -1}, {Column: "version", Expected: math.MaxInt64}} {
		patch := change("bad")
		patch.Revision = &rev
		if !errors.Is(r.Update(ctx, "c", patch), repo.ErrInvalidPatch) {
			t.Fatal(rev)
		}
	}
	patch := change("bad")
	patch.Columns = []string{"version", "value"}
	if !errors.Is(r.Update(ctx, "c", patch), repo.ErrInvalidPatch) {
		t.Fatal("manual revision override")
	}
	if !errors.Is(s.ExecExpected(ctx, -1, "DELETE FROM sample_entries WHERE group_id = ?", "A"), repo.ErrInvalidStatement) {
		t.Fatal("negative count")
	}
	if log.sql() != "" {
		t.Fatal(log.sql())
	}
	scopeMust(t, foreign.Rollback())
}

func TestCheckedReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "reopen.db")
	connect := func() *bun.DB {
		db, err := sql.Open("sqlite3", path)
		scopeMust(t, err)
		return bun.NewDB(db, sqlitedialect.New())
	}
	ctx := groupContext("A")
	db := connect()
	r := entries(t, db)
	s := trusted(t, db)
	err := db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		_, e := r.CreateTx(ctx, tx, entry{Code: "one", Group: "A", Version: 1})
		if e != nil {
			return e
		}
		return s.ExecExpectedTx(ctx, tx, 1, "UPDATE sample_entries SET value = ? WHERE group_id = ? AND code = ?", "saved", "A", "one")
	})
	scopeMust(t, err)
	scopeMust(t, db.Close())
	reopened := connect()
	t.Cleanup(func() { scopeMust(t, reopened.Close()) })
	var value string
	scopeMust(t, trusted(t, reopened).ScanOne(ctx, &value, "SELECT value FROM sample_entries WHERE group_id = ? AND code = ?", "A", "one"))
	if value != "saved" {
		t.Fatal(value)
	}
}
