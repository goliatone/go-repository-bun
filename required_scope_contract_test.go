package repository_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	repo "github.com/goliatone/go-repository-bun"
	"github.com/google/uuid"
	_ "github.com/mattn/go-sqlite3"
	"github.com/uptrace/bun"
	"github.com/uptrace/bun/dialect/sqlitedialect"
)

type scopedResource struct {
	bun.BaseModel `bun:"table:repo_scope_resources,alias:r"`
	ID            uuid.UUID `bun:"id,pk"`
	GroupID       string    `bun:"group_id,notnull"`
	Name          string    `bun:"name,notnull"`
	Value         string    `bun:"value,notnull"`
}

// A PostgreSQL evidence fixture substitutes this opener without changing the
// public API assertions or adding a root production dependency.
var openScopeContractDB = func(t *testing.T) *bun.DB {
	t.Helper()
	db, err := sql.Open("sqlite3", "file:"+filepath.ToSlash(filepath.Join(t.TempDir(), "scope.db"))+"?_foreign_keys=on&_busy_timeout=5000&_txlock=immediate")
	scopeMust(t, err)
	db.SetMaxOpenConns(4)
	b := bun.NewDB(db, sqlitedialect.New())
	t.Cleanup(func() { scopeMust(t, b.Close()) })
	return b
}

func scopeMust(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func rollbackScopeTx(t *testing.T, tx bun.Tx) {
	t.Helper()
	if err := tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
		t.Error(err)
	}
}

func scopeRepo(db *bun.DB) repo.Repository[*scopedResource] {
	return repo.MustNewRepository[*scopedResource](db, repo.ModelHandlers[*scopedResource]{NewRecord: func() *scopedResource { return &scopedResource{} }, GetID: func(r *scopedResource) uuid.UUID { return r.ID }, SetID: func(r *scopedResource, id uuid.UUID) { r.ID = id }, GetIdentifier: func() string { return "name" }, GetIdentifierValue: func(r *scopedResource) string { return r.Name }})
}
func scopeFixture(t *testing.T) (*bun.DB, repo.Repository[*scopedResource], *scopedResource, *scopedResource) {
	t.Helper()
	db := openScopeContractDB(t)
	_, err := db.NewCreateTable().Model((*scopedResource)(nil)).Exec(context.Background())
	scopeMust(t, err)
	a := &scopedResource{ID: uuid.New(), GroupID: "Group A", Name: "resource-a", Value: "opaque-a"}
	b := &scopedResource{ID: uuid.New(), GroupID: "Group B", Name: "resource-b", Value: "opaque-b"}
	_, err = db.NewInsert().Model(&[]*scopedResource{a, b}).Exec(context.Background())
	scopeMust(t, err)
	r := scopeRepo(db)
	r.RegisterScope("group", repo.ScopeByFieldRequired("group", "group_id"))
	scopeMust(t, r.SetScopeDefaults(repo.ScopeDefaults{Select: []string{"group"}, Update: []string{"group"}, Delete: []string{"group"}}))
	return db, r, a, b
}
func groupContext(group any) context.Context {
	return repo.WithScopeData(context.Background(), "group", group)
}
func verifyResourceUnchanged(t *testing.T, db *bun.DB, r *scopedResource) {
	t.Helper()
	var group, value string
	scopeMust(t, db.QueryRow("SELECT group_id,value FROM repo_scope_resources WHERE id=?", r.ID).Scan(&group, &value))
	if group != r.GroupID || value != r.Value {
		t.Fatalf("resource changed: group=%s value=%s", group, value)
	}
}
func TestRequiredScopeReads(t *testing.T) {
	for _, test := range []struct {
		name string
		ctx  context.Context
		want int
	}{
		{"Group_A", groupContext("Group A"), 1}, {"Group_B", groupContext("Group B"), 1}, {"missing", context.Background(), 0}, {"wrong", groupContext("Group C"), 0}, {"blank", groupContext("  "), 0}, {"invalid_type", groupContext(42), 0}, {"nil_uuid", groupContext(uuid.Nil), 0},
		{"nil_stringer", groupContext((*scopeStringer)(nil)), 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, r, a, b := scopeFixture(t)
			rows, total, err := r.List(test.ctx, repo.SelectPaginate(1, 0))
			scopeMust(t, err)
			n, err := r.Count(test.ctx)
			scopeMust(t, err)
			if len(rows) != test.want || total != test.want || n != test.want {
				t.Fatalf("list=%d total=%d count=%d want=%d", len(rows), total, n, test.want)
			}
			for _, target := range []*scopedResource{a, b} {
				allowed := test.want == 1 && target.GroupID == fmt.Sprint(scopeValue(test.ctx))
				got, e := r.GetByID(test.ctx, target.ID.String())
				if allowed {
					scopeMust(t, e)
					if got.ID != target.ID {
						t.Fatal("wrong record")
					}
				} else if e == nil || got != nil {
					t.Fatalf("direct ID escaped scope: %+v %v", got, e)
				}
				got, e = r.GetByIdentifier(test.ctx, target.Name)
				if allowed {
					scopeMust(t, e)
				} else if e == nil || got != nil {
					t.Fatal("identifier escaped scope")
				}
			}
		})
	}
}
func scopeValue(c context.Context) any { v, _ := repo.ScopeData(c, "group"); return v }
func TestRequiredScopeMutations(t *testing.T) {
	for _, operation := range []string{"update", "bulk_update", "delete", "force_delete", "delete_where", "bulk_delete"} {
		for _, mode := range []string{"missing", "wrong", "cross", "own"} {
			t.Run(operation+"/"+mode, func(t *testing.T) {
				db, r, a, b := scopeFixture(t)
				c := groupContext("Group A")
				target := b
				allowed := mode == "own"
				if allowed {
					target = a
				}
				if mode == "missing" {
					c = context.Background()
				}
				if mode == "wrong" {
					c = groupContext("Group C")
				}
				record := *target
				record.Value = "changed"
				var err error
				switch operation {
				case "update":
					_, err = r.Update(c, &record, repo.UpdateColumns("value"))
				case "bulk_update":
					_, err = r.UpdateMany(c, []*scopedResource{&record}, repo.UpdateColumns("value"))
				case "delete":
					err = r.Delete(c, &record)
				case "force_delete":
					err = r.ForceDelete(c, &record)
				case "delete_where":
					err = r.DeleteWhere(c, repo.DeleteByID(target.ID.String()))
				case "bulk_delete":
					err = r.DeleteMany(c, repo.DeleteByIDs([]string{target.ID.String()}))
				}
				if allowed {
					scopeMust(t, err)
					if operation == "update" || operation == "bulk_update" {
						var v string
						scopeMust(t, db.QueryRow("SELECT value FROM repo_scope_resources WHERE id=?", a.ID).Scan(&v))
						if v != "changed" {
							t.Fatal("allowed update did not persist")
						}
					} else {
						var n int
						scopeMust(t, db.QueryRow("SELECT count(*) FROM repo_scope_resources WHERE id=?", a.ID).Scan(&n))
						if n != 0 {
							t.Fatal("allowed delete did not persist")
						}
					}
				} else {
					verifyResourceUnchanged(t, db, target)
				}
				verifyResourceUnchanged(t, db, b)
			})
		}
	}
}
func TestRequiredScopeCallerORCannotBroaden(t *testing.T) {
	for _, operation := range []string{"list", "count", "direct_id", "identifier", "update", "bulk_update", "delete"} {
		t.Run(operation, func(t *testing.T) {
			db, r, a, b := scopeFixture(t)
			c := groupContext("Group A")
			switch operation {
			case "list":
				rows, total, err := r.List(c, repo.SelectByID(a.ID.String()), repo.SelectOrBy("id", "=", b.ID.String()))
				scopeMust(t, err)
				if total != 1 || len(rows) != 1 || rows[0].GroupID != "Group A" {
					t.Fatalf("OR broadened scope: total=%d rows=%+v", total, rows)
				}
			case "count":
				n, err := r.Count(c, repo.SelectByID(a.ID.String()), repo.SelectOrBy("id", "=", b.ID.String()))
				scopeMust(t, err)
				if n != 1 {
					t.Fatalf("OR count=%d", n)
				}
			case "direct_id":
				row, err := r.GetByID(c, b.ID.String(), repo.SelectOrBy("id", "=", b.ID.String()))
				if err == nil || row != nil {
					t.Fatal("OR direct-ID escaped scope")
				}
			case "identifier":
				row, err := r.GetByIdentifier(c, b.Name, repo.SelectOrBy("id", "=", b.ID.String()))
				if err == nil || row != nil {
					t.Fatal("OR identifier escaped scope")
				}
			case "update":
				copy := *b
				copy.Value = "tampered"
				_, err := r.Update(c, &copy, repo.UpdateColumns("value"), repo.UpdateOrBy("id", "=", b.ID.String()))
				if !repo.IsSQLExpectedCountViolation(err) {
					t.Fatalf("expected scoped update to miss, got %v", err)
				}
				verifyResourceUnchanged(t, db, b)
			case "bulk_update":
				copy := *b
				copy.Value = "tampered"
				_, err := r.UpdateMany(c, []*scopedResource{&copy}, repo.UpdateColumns("value"), repo.UpdateOrBy("id", "=", b.ID.String()))
				scopeMust(t, err)
				verifyResourceUnchanged(t, db, b)
			case "delete":
				err := r.DeleteWhere(c, func(q *bun.DeleteQuery) *bun.DeleteQuery { return q.WhereOr("?TableAlias.id = ?", b.ID) })
				scopeMust(t, err)
				verifyResourceUnchanged(t, db, b)
			}
		})
	}
}
func TestRequiredScopeUnknownContextFailsClosed(t *testing.T) {
	for _, operation := range []string{"list", "count", "get", "direct_id", "identifier", "update", "bulk_update", "delete", "force_delete", "delete_where", "bulk_delete"} {
		t.Run(operation, func(t *testing.T) {
			db, _, a, b := scopeFixture(t)
			r := scopeRepo(db)
			c := repo.WithScopes(groupContext("Group A"), "unregistered-group")
			switch operation {
			case "list":
				rows, total, err := r.List(c)
				scopeMust(t, err)
				if total != 0 || len(rows) != 0 {
					t.Fatalf("unregistered scope ignored: total=%d", total)
				}
			case "count":
				n, err := r.Count(c)
				scopeMust(t, err)
				if n != 0 {
					t.Fatalf("unregistered scope count=%d", n)
				}
			case "get", "direct_id", "identifier":
				var row *scopedResource
				var err error
				switch operation {
				case "get":
					row, err = r.Get(c, repo.SelectByID(b.ID.String()))
				case "direct_id":
					row, err = r.GetByID(c, b.ID.String())
				case "identifier":
					row, err = r.GetByIdentifier(c, b.Name)
				}
				if !repo.IsRecordNotFound(err) || row != nil {
					t.Fatalf("unregistered scope returned row=%+v err=%v", row, err)
				}
			case "update":
				copy := *b
				copy.Value = "tampered"
				_, err := r.Update(c, &copy, repo.UpdateColumns("value"))
				if !repo.IsSQLExpectedCountViolation(err) {
					t.Fatalf("expected scoped update to miss, got %v", err)
				}
				verifyResourceUnchanged(t, db, b)
			case "bulk_update":
				aa, bb := *a, *b
				aa.Value, bb.Value = "tampered-a", "tampered-b"
				_, err := r.UpdateMany(c, []*scopedResource{&aa, &bb}, repo.UpdateColumns("value"))
				scopeMust(t, err)
			case "force_delete":
				scopeMust(t, r.ForceDelete(c, b))
			case "delete_where":
				scopeMust(t, r.DeleteWhere(c, repo.DeleteByID(b.ID.String())))
			case "bulk_delete":
				scopeMust(t, r.DeleteMany(c, repo.DeleteByIDs([]string{a.ID.String(), b.ID.String()})))
			case "delete":
				scopeMust(t, r.Delete(c, b))
				verifyResourceUnchanged(t, db, b)
			}
			verifyResourceUnchanged(t, db, a)
			verifyResourceUnchanged(t, db, b)
		})
	}
}
func TestRequiredScopeInvalidDefinitionFailsClosed(t *testing.T) {
	for _, name := range []string{"blank_name", "blank_field", "invalid_field"} {
		t.Run(name, func(t *testing.T) {
			_, r, _, _ := scopeFixture(t)
			scopeName, field := "group", "group_id"
			if name == "blank_name" {
				scopeName = " "
			}
			if name == "blank_field" {
				field = " "
			}
			if name == "invalid_field" {
				field = "group_id; DROP TABLE resources"
			}
			r.RegisterScope("group", repo.ScopeByFieldRequired(scopeName, field))
			rows, total, err := r.List(groupContext("Group A"))
			scopeMust(t, err)
			if total != 0 || len(rows) != 0 {
				t.Fatalf("invalid required scope opened query: %d", total)
			}
		})
	}
}
func TestRequiredScopeConfigurationAndEscapes(t *testing.T) {
	db, r, a, b := scopeFixture(t)
	err := r.SetScopeDefaults(repo.ScopeDefaults{Select: []string{"unregistered"}})
	if err == nil {
		t.Fatal("unknown defaults accepted")
	}
	rows, total, err := r.List(groupContext("Group A"))
	scopeMust(t, err)
	if total != 1 || len(rows) != 1 {
		t.Fatal("failed defaults replaced prior valid configuration")
	}
	// Explicit administrative escapes and inserts are deliberately host-owned.
	rows, total, err = r.List(repo.WithoutDefaultScopes(context.Background()))
	scopeMust(t, err)
	if total != 2 || len(rows) != 2 {
		t.Fatal("explicit escape changed")
	}
	rows, err = r.Raw(context.Background(), "SELECT * FROM repo_scope_resources")
	scopeMust(t, err)
	if len(rows) != 2 {
		t.Fatal("raw SQL escape changed")
	}
	created := &scopedResource{ID: uuid.New(), GroupID: "Group B", Name: "forged-input", Value: "opaque"}
	_, err = r.Create(groupContext("Group A"), created)
	scopeMust(t, err)
	verifyResourceUnchanged(t, db, created)
	verifyResourceUnchanged(t, db, a)
	verifyResourceUnchanged(t, db, b)
	optional := scopeRepo(db)
	optional.RegisterScope("optional", repo.ScopeByFieldOptional("optional", "group_id"))
	scopeMust(t, optional.SetScopeDefaults(repo.ScopeDefaults{Select: []string{"optional"}}))
	_, n, err := optional.List(context.Background())
	scopeMust(t, err)
	if n != 3 {
		t.Fatal("legacy optional scope became required")
	}
}
func TestRequiredScopeTransactionReuse(t *testing.T) {
	for _, pointer := range []bool{false, true} {
		for _, mode := range []string{"commit", "error", "panic"} {
			t.Run(fmt.Sprintf("pointer=%v/%s", pointer, mode), func(t *testing.T) {
				db, r, a, b := scopeFixture(t)
				c := groupContext("Group A")
				tx, err := db.BeginTx(c, nil)
				scopeMust(t, err)
				defer rollbackScopeTx(t, tx)
				var handle bun.IDB = tx
				if pointer {
					handle = &tx
				}
				marker := errors.New("outer abort")
				var caught any
				var result error
				func() {
					defer func() { caught = recover() }()
					rows, total, e := r.ListTx(c, handle)
					scopeMust(t, e)
					if total != 1 || len(rows) != 1 {
						t.Fatal("Tx list scope missing")
					}
					copy := *a
					copy.Value = "changed"
					_, e = r.UpdateTx(c, handle, &copy, repo.UpdateColumns("value"))
					scopeMust(t, e)
					if _, e = r.GetByIDTx(c, handle, b.ID.String()); e == nil {
						t.Fatal("Tx cross-group read escaped")
					}
					if mode == "panic" {
						panic(marker)
					}
					if mode == "error" {
						result = marker
						return
					}
					result = tx.Commit()
				}()
				if recovered, ok := caught.(error); mode == "panic" && (!ok || !errors.Is(recovered, marker)) {
					t.Fatalf("panic changed: %v", caught)
				}
				if mode == "error" && !errors.Is(result, marker) {
					t.Fatal("error changed")
				}
				if mode != "commit" {
					scopeMust(t, tx.Rollback())
					verifyResourceUnchanged(t, db, a)
				} else {
					scopeMust(t, result)
					var v string
					scopeMust(t, db.QueryRow("SELECT value FROM repo_scope_resources WHERE id=?", a.ID).Scan(&v))
					if v != "changed" {
						t.Fatal("Tx update lost")
					}
				}
				verifyResourceUnchanged(t, db, b)
			})
		}
	}
}

func TestRequiredScopeMultipleDefinitions(t *testing.T) {
	_, r, _, _ := scopeFixture(t)
	r.RegisterScope("visible", repo.ScopeDefinition{Select: func(context.Context) []repo.SelectCriteria {
		return []repo.SelectCriteria{repo.SelectBy("value", "=", "opaque-a"), repo.SelectOrBy("value", "=", "opaque-b")}
	}})
	scopeMust(t, r.SetScopeDefaults(repo.ScopeDefaults{Select: []string{"group", "visible"}, Update: []string{"group"}, Delete: []string{"group"}}))
	rows, total, err := r.List(groupContext("Group A"))
	scopeMust(t, err)
	if total != 1 || len(rows) != 1 || rows[0].GroupID != "Group A" {
		t.Fatalf("scope definition OR broadened another scope: total=%d rows=%+v", total, rows)
	}
}

func TestRequiredScopeMixedBulk(t *testing.T) {
	for _, operation := range []string{"update", "delete"} {
		t.Run(operation, func(t *testing.T) {
			db, r, a, b := scopeFixture(t)
			c := groupContext("Group A")
			if operation == "update" {
				aa, bb := *a, *b
				aa.Value = "allowed"
				bb.Value = "tampered"
				_, err := r.UpdateMany(c, []*scopedResource{&aa, &bb}, repo.UpdateColumns("value"))
				scopeMust(t, err)
				var value string
				scopeMust(t, db.QueryRow("SELECT value FROM repo_scope_resources WHERE id=?", a.ID).Scan(&value))
				if value != "allowed" {
					t.Fatal("allowed bulk row missing")
				}
			} else {
				scopeMust(t, r.DeleteMany(c, repo.DeleteByIDs([]string{a.ID.String(), b.ID.String()})))
				var n int
				scopeMust(t, db.QueryRow("SELECT count(*) FROM repo_scope_resources WHERE id=?", a.ID).Scan(&n))
				if n != 0 {
					t.Fatal("allowed bulk deletion missing")
				}
			}
			verifyResourceUnchanged(t, db, b)
		})
	}
}

func TestRequiredScopeTransactionDeleteAndCreateRollback(t *testing.T) {
	db, r, a, b := scopeFixture(t)
	c := groupContext("Group A")
	tx, err := db.BeginTx(c, nil)
	scopeMust(t, err)
	defer rollbackScopeTx(t, tx)
	created := &scopedResource{ID: uuid.New(), GroupID: "Group A", Name: "new-resource", Value: "new-opaque"}
	_, err = r.CreateTx(c, tx, created)
	scopeMust(t, err)
	n, err := r.CountTx(c, tx)
	scopeMust(t, err)
	if n != 2 {
		t.Fatalf("Tx create invisible: %d", n)
	}
	scopeMust(t, r.DeleteManyTx(c, tx, repo.DeleteByIDs([]string{a.ID.String(), b.ID.String()})))
	n, err = r.CountTx(c, tx)
	scopeMust(t, err)
	if n != 1 {
		t.Fatalf("Tx scoped delete wrong count: %d", n)
	}
	scopeMust(t, tx.Rollback())
	verifyResourceUnchanged(t, db, a)
	verifyResourceUnchanged(t, db, b)
	var createdCount int
	scopeMust(t, db.QueryRow("SELECT count(*) FROM repo_scope_resources WHERE id=?", created.ID).Scan(&createdCount))
	if createdCount != 0 {
		t.Fatal("CreateTx escaped outer rollback")
	}
}

type scopeStringer struct{ value string }

func (s *scopeStringer) String() string { return s.value }
