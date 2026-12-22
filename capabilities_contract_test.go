package repository_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	repo "github.com/goliatone/go-repository-bun"
	"github.com/uptrace/bun"
)

type entry struct {
	bun.BaseModel `bun:"table:sample_entries,alias:e"`
	Code          string `bun:"code,pk"`
	Group         string `bun:"group_id,notnull"`
	Value         string
	Version       int64
}

type receipt struct {
	bun.BaseModel `bun:"table:sample_receipts,alias:r"`
	Group         string `bun:"group_id,pk"`
	Operation     string `bun:"operation,pk"`
	Actor         string `bun:"actor,pk"`
	Value         string
	Version       int64
}

type receiptKey struct {
	Actor     string `bun:"actor"`
	Group     string `bun:"group_id"`
	Operation string `bun:"operation"`
}

type statements struct {
	mu      sync.Mutex
	queries []string
}

func (s *statements) BeforeQuery(ctx context.Context, event *bun.QueryEvent) context.Context {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.queries = append(s.queries, event.Query)
	return ctx
}
func (*statements) AfterQuery(context.Context, *bun.QueryEvent) {}

func TestLegacyLimits(t *testing.T) {
	db := openScopeContractDB(t)
	ctx := context.Background()
	_, err := db.NewCreateTable().Model((*receipt)(nil)).Exec(ctx)
	scopeMust(t, err)
	row := &receipt{Group: "A", Operation: "save", Actor: "first"}
	_, err = db.NewInsert().Model(row).Exec(ctx)
	scopeMust(t, err)
	r := repo.NewRepositoryWithConfig(db, repo.ModelHandlers[*receipt]{NewRecord: func() *receipt { return &receipt{} }}, nil,
		repo.WithRecordLookupResolver(func(v *receipt) []repo.SelectCriteria {
			return []repo.SelectCriteria{repo.SelectBy("operation", "=", v.Operation)}
		}))
	validator, ok := r.(repo.Validator)
	if !ok || validator.Validate() == nil {
		t.Fatal("expected legacy validation to require UUID handlers")
	}
	log := new(statements)
	db.AddQueryHook(log)
	got, err := r.GetOrCreate(ctx, row)
	scopeMust(t, err)
	if got.Actor != row.Actor || !strings.Contains(strings.Join(log.queries, " "), `ORDER BY "id" ASC`) {
		t.Fatalf("legacy resolver changed: %v", log.queries)
	}
}

func TestLegacyContract(t *testing.T) {
	db, r, a, _ := scopeFixture(t)
	ctx := groupContext(a.GroupID)
	stop := errors.New("roll back")
	err := db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		for i := 0; i < 25; i++ {
			_, e := r.CreateTx(ctx, tx, &scopedResource{GroupID: a.GroupID})
			if e != nil {
				return e
			}
		}
		rows, total, e := r.ListTx(ctx, tx)
		scopeMust(t, e)
		if len(rows) != 25 || total != 26 {
			t.Fatalf("legacy page %d/%d", len(rows), total)
		}
		empty, e := r.RawTx(ctx, tx, "SELECT * FROM repo_scope_resources WHERE group_id = ?", "absent")
		scopeMust(t, e)
		if len(empty) != 0 {
			t.Fatal("raw miss returned rows")
		}
		patch := *a
		patch.Value = "after"
		update := func() error {
			_, e := r.UpdateTx(ctx, tx, &patch, repo.UpdateColumns("value"), repo.UpdateBy("value", "=", a.Value))
			return e
		}
		scopeMust(t, update())
		if !repo.IsSQLExpectedCountViolation(update()) {
			t.Fatal("stale update did not fail")
		}
		return stop
	})
	if !errors.Is(err, stop) {
		t.Fatal(err)
	}
	verifyResourceUnchanged(t, db, a)
}

// Compile a hand-written implementation against the frozen legacy method set.
// Adding a method to Repository would break this consumer.
type legacyImplementation struct{ legacyMethods[*scopedResource] }

var _ repo.Repository[*scopedResource] = legacyImplementation{}

type legacyMethods[T any] interface {
	Raw(ctx context.Context, sql string, args ...any) ([]T, error)
	RawTx(ctx context.Context, tx bun.IDB, sql string, args ...any) ([]T, error)
	Get(ctx context.Context, criteria ...repo.SelectCriteria) (T, error)
	GetTx(ctx context.Context, tx bun.IDB, criteria ...repo.SelectCriteria) (T, error)
	GetByID(ctx context.Context, id string, criteria ...repo.SelectCriteria) (T, error)
	GetByIDTx(ctx context.Context, tx bun.IDB, id string, criteria ...repo.SelectCriteria) (T, error)
	List(ctx context.Context, criteria ...repo.SelectCriteria) ([]T, int, error)
	ListTx(ctx context.Context, tx bun.IDB, criteria ...repo.SelectCriteria) ([]T, int, error)
	Count(ctx context.Context, criteria ...repo.SelectCriteria) (int, error)
	CountTx(ctx context.Context, tx bun.IDB, criteria ...repo.SelectCriteria) (int, error)

	Create(ctx context.Context, record T, criteria ...repo.InsertCriteria) (T, error)
	CreateTx(ctx context.Context, tx bun.IDB, record T, criteria ...repo.InsertCriteria) (T, error)
	CreateMany(ctx context.Context, records []T, criteria ...repo.InsertCriteria) ([]T, error)
	CreateManyTx(ctx context.Context, tx bun.IDB, records []T, criteria ...repo.InsertCriteria) ([]T, error)

	GetOrCreate(ctx context.Context, record T) (T, error)
	GetOrCreateTx(ctx context.Context, tx bun.IDB, record T) (T, error)
	GetByIdentifier(ctx context.Context, identifier string, criteria ...repo.SelectCriteria) (T, error)
	GetByIdentifierTx(ctx context.Context, tx bun.IDB, identifier string, criteria ...repo.SelectCriteria) (T, error)

	Update(ctx context.Context, record T, criteria ...repo.UpdateCriteria) (T, error)
	UpdateTx(ctx context.Context, tx bun.IDB, record T, criteria ...repo.UpdateCriteria) (T, error)
	UpdateMany(ctx context.Context, records []T, criteria ...repo.UpdateCriteria) ([]T, error)
	UpdateManyTx(ctx context.Context, tx bun.IDB, records []T, criteria ...repo.UpdateCriteria) ([]T, error)

	Upsert(ctx context.Context, record T, criteria ...repo.UpdateCriteria) (T, error)
	UpsertTx(ctx context.Context, tx bun.IDB, record T, criteria ...repo.UpdateCriteria) (T, error)
	UpsertMany(ctx context.Context, records []T, criteria ...repo.UpdateCriteria) ([]T, error)
	UpsertManyTx(ctx context.Context, tx bun.IDB, records []T, criteria ...repo.UpdateCriteria) ([]T, error)

	Delete(ctx context.Context, record T) error
	DeleteTx(ctx context.Context, tx bun.IDB, record T) error
	DeleteMany(ctx context.Context, criteria ...repo.DeleteCriteria) error
	DeleteManyTx(ctx context.Context, tx bun.IDB, criteria ...repo.DeleteCriteria) error

	DeleteWhere(ctx context.Context, criteria ...repo.DeleteCriteria) error
	DeleteWhereTx(ctx context.Context, tx bun.IDB, criteria ...repo.DeleteCriteria) error
	ForceDelete(ctx context.Context, record T) error
	ForceDeleteTx(ctx context.Context, tx bun.IDB, record T) error

	Handlers() repo.ModelHandlers[T]
	RegisterScope(name string, scope repo.ScopeDefinition)
	SetScopeDefaults(defaults repo.ScopeDefaults) error
	GetScopeDefaults() repo.ScopeDefaults
}

func (s *statements) sql() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return strings.Join(s.queries, " ")
}
