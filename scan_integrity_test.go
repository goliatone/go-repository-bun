package repository_test

import (
	"context"
	"errors"
	"testing"

	repo "github.com/goliatone/go-repository-bun"
	"github.com/uptrace/bun"
)

func TestTrustedProjectionShape(t *testing.T) {
	ctx := context.Background()
	s := trusted(t, openScopeContractDB(t))
	type result struct {
		Name string `bun:"name,alt:label"`
	}
	for _, q := range []string{
		"SELECT 'first' AS name, 'second' AS name",
		"SELECT 'first' AS name, 'second' AS label",
		"SELECT 1 AS _unmapped",
		"SELECT 1 AS unmapped WHERE 0",
	} {
		dest := result{Name: "initial"}
		if err := s.ScanOne(ctx, &dest, q); !errors.Is(err, repo.ErrInvalidDestination) || dest.Name != "initial" {
			t.Errorf("projection mismatch %q: %+v, %v", q, dest, err)
		}
		values := []result{{Name: "initial"}}
		if err := s.Scan(ctx, &values, q); !errors.Is(err, repo.ErrInvalidDestination) || len(values) != 1 || values[0].Name != "initial" {
			t.Errorf("list mismatch %q: %+v, %v", q, values, err)
		}
	}
	var v result
	scopeMust(t, s.ScanOne(ctx, &v, "SELECT 'match' AS label"))
	if v.Name != "match" {
		t.Fatal(v)
	}
}

func TestTrustedRejectsUninitializedDatabase(t *testing.T) {
	if _, err := repo.NewTrustedSQL(new(bun.DB)); !errors.Is(err, repo.ErrInvalidModel) {
		t.Fatal(err)
	}
}

type scanCancelKey struct{}
type cancelAfterRow struct{ Number int }

func (*cancelAfterRow) AfterScanRow(ctx context.Context) error {
	if cancel, ok := ctx.Value(scanCancelKey{}).(context.CancelFunc); ok {
		cancel()
	}
	return nil
}

func TestTrustedCancellationBeforePublish(t *testing.T) {
	db := openScopeContractDB(t)
	s := trusted(t, db)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx = context.WithValue(ctx, scanCancelKey{}, cancel)
	values := []cancelAfterRow{{Number: 99}}
	err := s.Scan(ctx, &values, "SELECT 1 AS number UNION ALL SELECT 2")
	if !errors.Is(err, context.Canceled) || len(values) != 1 || values[0].Number != 99 {
		t.Fatalf("canceled scan changed destination: %v %v", values, err)
	}
	var n int
	scopeMust(t, s.ScanOne(context.Background(), &n, "SELECT 3"))
	if n != 3 {
		t.Fatal("subsequent query failed", n)
	}
}
