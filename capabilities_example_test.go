package repository_test

import (
	"context"
	"database/sql"
	"fmt"

	repo "github.com/goliatone/go-repository-bun"
	_ "github.com/mattn/go-sqlite3"
	"github.com/uptrace/bun"
	"github.com/uptrace/bun/dialect/sqlitedialect"
)

func sampleDB() *bun.DB {
	pool, err := sql.Open("sqlite3", ":memory:")
	mustExample(err)
	pool.SetMaxOpenConns(1)
	db := bun.NewDB(pool, sqlitedialect.New())
	_, err = db.NewCreateTable().Model((*entry)(nil)).Exec(context.Background())
	mustExample(err)
	return db
}

func mustExample(err error) {
	if err != nil {
		panic(err)
	}
}

func ExampleNewKeyed() {
	db := sampleDB()
	defer func() { mustExample(db.Close()) }()
	ctx := repo.WithScopeData(context.Background(), "group", "A")
	r, err := repo.NewKeyed[entry](db, repo.KeyOptions[string]{
		Scopes: []repo.FieldScope{{Name: "group", Column: "group_id"}},
	})
	mustExample(err)
	_, err = r.Create(ctx, entry{Group: "A", Code: "item", Value: "draft", Version: 1})
	mustExample(err)
	patch := repo.Patch[entry]{
		Values: entry{Value: "ready"}, Columns: []string{"value"},
		Revision: &repo.Revision{Column: "version", Expected: 1},
	}
	mustExample(r.Update(ctx, "item", patch))
	row, err := r.Get(ctx, "item")
	mustExample(err)
	fmt.Println(row.Value, row.Version)
	fmt.Println(repo.IsSQLExpectedCountViolation(r.Update(ctx, "item", patch)))
	// Output:
	// ready 2
	// true
}

func ExampleNewReader() {
	db := sampleDB()
	defer func() { mustExample(db.Close()) }()
	ctx := repo.WithScopeData(context.Background(), "group", "A")
	type summary struct {
		bun.BaseModel `bun:"table:sample_entries,alias:e"`
		Group         string `bun:"group_id"`
		Value         string
	}
	r, err := repo.NewReader[summary](db, repo.FieldScope{Name: "group", Column: "group_id"})
	mustExample(err)
	n, err := r.Count(ctx)
	mustExample(err)
	fmt.Println(n)
	// Output:
	// 0
}

func ExampleNewTrustedSQL() {
	db := sampleDB()
	defer func() { mustExample(db.Close()) }()
	ctx := context.Background()
	s, err := repo.NewTrustedSQL(db)
	mustExample(err)
	// The application obtains the group from an authorized principal.
	const group = "A"
	err = db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		return s.ExecExpectedTx(ctx, tx, 1,
			"INSERT INTO sample_entries (code, group_id, value, version) VALUES (?, ?, ?, ?)",
			"item", group, "draft", 1)
	})
	mustExample(err)
	var codes []string
	mustExample(s.Scan(ctx, &codes, "SELECT code FROM sample_entries WHERE group_id = ? ORDER BY code", group))
	fmt.Println(codes)
	// Output:
	// [item]
}
