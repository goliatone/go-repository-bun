package repository_test

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"strings"
	"testing"

	dbErrors "github.com/goliatone/go-errors"
	repo "github.com/goliatone/go-repository-bun"
	"github.com/uptrace/bun"
)

func trusted(t *testing.T, db *bun.DB) repo.TrustedSQL {
	t.Helper()
	s, err := repo.NewTrustedSQL(db)
	scopeMust(t, err)
	return s
}

func TestTrustedResults(t *testing.T) {
	db, r, a, _ := scopeFixture(t)
	s := trusted(t, db)
	log := new(statements)
	db.AddQueryHook(log)
	ctx := groupContext(a.GroupID)
	type summary struct {
		Owner string `bun:"group_id"`
		Total int
	}
	var projections []*summary
	scopeMust(t, s.Scan(ctx, &projections, "SELECT group_id, count(*) AS total FROM repo_scope_resources GROUP BY group_id ORDER BY group_id"))
	if len(projections) != 2 || projections[0].Owner != a.GroupID || projections[0].Total != 1 {
		t.Fatal(projections)
	}
	var single summary
	scopeMust(t, s.ScanOne(ctx, &single, "SELECT group_id, count(*) AS total FROM repo_scope_resources WHERE group_id = ? GROUP BY group_id", a.GroupID))
	if single != *projections[0] {
		t.Fatal(single)
	}
	var names []string
	scopeMust(t, s.Scan(ctx, &names, "SELECT name FROM repo_scope_resources WHERE group_id = ?", a.GroupID))
	if !reflect.DeepEqual(names, []string{a.Name}) {
		t.Fatal(names)
	}
	scopeMust(t, s.Scan(ctx, &names, "SELECT name FROM repo_scope_resources WHERE group_id = ?", "absent"))
	if names == nil || len(names) != 0 {
		t.Fatal("expected a fresh empty slice")
	}
	var count int
	scopeMust(t, s.ScanOne(ctx, &count, "SELECT count(*) FROM repo_scope_resources WHERE group_id = ?", a.GroupID))
	if count != 1 || !strings.Contains(log.sql(), "SELECT count(*)") {
		t.Fatal(count, log.sql())
	}
	legacy, err := r.Raw(ctx, "SELECT * FROM repo_scope_resources WHERE group_id = ?", "absent")
	scopeMust(t, err)
	if len(legacy) != 0 {
		t.Fatal(legacy)
	}
	result, err := s.Exec(ctx, "UPDATE repo_scope_resources SET value = ? WHERE group_id = ?", "changed", a.GroupID)
	scopeMust(t, err)
	scopeMust(t, repo.SQLExpectedCount(result, 1))
	_, err = s.Exec(ctx, "INSERT INTO repo_scope_resources SELECT * FROM repo_scope_resources WHERE group_id = ?", a.GroupID)
	if !dbErrors.IsCategory(err, repo.CategoryDatabaseDuplicate) || repo.IsSQLExpectedCountViolation(err) {
		t.Fatal(err)
	}
}

func TestTrustedCardinalityAndIsolation(t *testing.T) {
	db := openScopeContractDB(t)
	s := trusted(t, db)
	ctx := context.Background()
	v := 91
	err := s.ScanOne(ctx, &v, "SELECT 42 WHERE 0")
	if !repo.IsRecordNotFound(err) || v != 91 {
		t.Fatal(v, err)
	}
	err = s.ScanOne(ctx, &v, "SELECT 42 UNION ALL SELECT 43")
	if !errors.Is(err, repo.ErrMultipleRows) || v != 91 {
		t.Fatal(v, err)
	}
	var nullable sql.NullString
	scopeMust(t, s.ScanOne(ctx, &nullable, "SELECT NULL"))
	if nullable.Valid {
		t.Fatal(nullable)
	}
	var ptr *string
	scopeMust(t, s.ScanOne(ctx, &ptr, "SELECT ?", "value"))
	if ptr == nil || *ptr != "value" {
		t.Fatal(ptr)
	}
	scopeMust(t, s.ScanOne(ctx, &ptr, "SELECT NULL"))
	if ptr != nil {
		t.Fatal(ptr)
	}
	values := []int{7, 8}
	err = s.Scan(ctx, &values, "SELECT 1 UNION ALL SELECT ?", "invalid-private-value")
	if err == nil || strings.Contains(err.Error(), "invalid-private-value") || !reflect.DeepEqual(values, []int{7, 8}) {
		t.Fatalf("partial or unredacted: %v %v", values, err)
	}
	type result struct{ Number int }
	rows := []result{{19}}
	if e := s.Scan(ctx, &rows, "SELECT 1 AS number UNION ALL SELECT 'broken'"); e == nil || !reflect.DeepEqual(rows, []result{{19}}) {
		t.Fatal("partial projection", rows, e)
	}
	if e := s.ScanOne(ctx, &v, "SELECT missing_private_column"); e == nil || strings.Contains(e.Error(), "missing_private_column") || v != 91 {
		t.Fatal(v, e)
	}
	if e := s.ScanOne(ctx, &v, "SELECT 1,2"); !errors.Is(e, repo.ErrInvalidDestination) {
		t.Fatal(e)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	err = s.ScanOne(canceled, &v, "SELECT 17")
	if !errors.Is(err, context.Canceled) || v != 91 {
		t.Fatal(v, err)
	}
}

func TestTrustedInvalidArguments(t *testing.T) {
	db := openScopeContractDB(t)
	log := new(statements)
	db.AddQueryHook(log)
	s := trusted(t, db)
	ctx := context.Background()
	if _, err := repo.NewTrustedSQL(nil); !errors.Is(err, repo.ErrInvalidModel) {
		t.Fatal(err)
	}
	for _, d := range []any{nil, []int{}, (*[]int)(nil), new(int), new([]map[string]string), new([]chan int)} {
		if err := s.Scan(ctx, d, "SELECT 1"); !errors.Is(err, repo.ErrInvalidDestination) {
			t.Fatal(d, err)
		}
	}
	for _, d := range []any{nil, 1, (*int)(nil), new([]int), new(struct{}), new(map[string]string), new(sql.RawBytes)} {
		if err := s.ScanOne(ctx, d, "SELECT 1"); !errors.Is(err, repo.ErrInvalidDestination) {
			t.Fatal(d, err)
		}
	}
	if _, err := s.Exec(ctx, " "); !errors.Is(err, repo.ErrInvalidStatement) {
		t.Fatal(err)
	}
	if err := s.ScanOne(ctx, new(string), " "); !errors.Is(err, repo.ErrInvalidStatement) {
		t.Fatal(err)
	}
	if log.sql() != "" {
		t.Fatal(log.sql())
	}
}

func TestTrustedBorrowedVisibility(t *testing.T) {
	db, _, a, _ := scopeFixture(t)
	ctx := groupContext(a.GroupID)
	s := trusted(t, db)
	stop := errors.New("later failure")
	err := db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		result, e := s.ExecTx(ctx, tx, "UPDATE repo_scope_resources SET value = ? WHERE group_id = ?", "provisional", a.GroupID)
		scopeMust(t, e)
		scopeMust(t, repo.SQLExpectedCount(result, 1))
		const query = "SELECT value FROM repo_scope_resources WHERE group_id = ?"
		var inside, outside string
		var list []string
		scopeMust(t, s.ScanOneTx(ctx, &tx, &inside, query, a.GroupID))
		scopeMust(t, s.ScanTx(ctx, tx, &list, query, a.GroupID))
		scopeMust(t, s.ScanOne(ctx, &outside, query, a.GroupID))
		if inside != "provisional" || len(list) != 1 || list[0] != inside || outside != a.Value {
			t.Fatal(inside, list, outside)
		}
		return stop
	})
	if !errors.Is(err, stop) {
		t.Fatal(err)
	}
	verifyResourceUnchanged(t, db, a)
}

func TestTrustedLateFailure(t *testing.T) {
	db := openScopeContractDB(t)
	s := trusted(t, db)
	ctx := context.Background()
	// SQLite yields one valid row before evaluating the overflowing expression.
	const query = "SELECT 1 UNION ALL SELECT abs(-9223372036854775808)"
	values := []int{44}
	if err := s.Scan(ctx, &values, query); err == nil || !reflect.DeepEqual(values, []int{44}) {
		t.Fatal("iteration failure published data", values, err)
	}
	value := 99
	if err := s.ScanOne(ctx, &value, query); err == nil || errors.Is(err, repo.ErrMultipleRows) || value != 99 {
		t.Fatal("iteration failure masked", value, err)
	}
	var nullable []*string
	scopeMust(t, s.Scan(ctx, &nullable, "SELECT NULL UNION ALL SELECT 'present'"))
	if len(nullable) != 2 || nullable[0] != nil || nullable[1] == nil || *nullable[1] != "present" {
		t.Fatal(nullable)
	}
}
