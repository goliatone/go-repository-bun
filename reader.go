package repository

import (
	"context"
	"reflect"
	"slices"
	"strings"

	"github.com/google/uuid"
	"github.com/uptrace/bun"
	"github.com/uptrace/bun/schema"
)

type reader[T any] struct {
	db      *bun.DB
	table   *schema.Table
	columns map[string]*schema.Field
	scopes  []FieldScope
}

// NewReader builds a read-only repository for a Bun struct, including a
// projection with no primary key. Each configured scope is mandatory.
// Models with protected fields require a checked repository.
func NewReader[T any](db *bun.DB, scopes ...FieldScope) (Reader[T], error) {
	r, err := newReader[T](db, scopes)
	if err != nil {
		return nil, err
	}
	return r, nil
}

func newReader[T any](db *bun.DB, scopes []FieldScope) (*reader[T], error) {
	typ := reflect.TypeFor[T]()
	if blocksLegacyModel(typ) {
		return nil, ErrInvalidModel
	}
	table := modelTable(db, typ)
	if table == nil || table.Name == "" || len(table.Fields) == 0 {
		return nil, ErrInvalidModel
	}
	r := &reader[T]{db: db, table: table, columns: make(map[string]*schema.Field), scopes: slices.Clone(scopes)}
	for _, f := range table.Fields {
		if !sqlIdentifierPattern.MatchString(f.Name) || table.FieldMap[f.Name] != f || r.columns[f.Name] != nil {
			return nil, ErrInvalidModel
		}
		r.columns[f.Name] = f
	}
	names := make(map[string]bool)
	owners := make(map[string]bool)
	for _, s := range scopes {
		f := r.columns[s.Column]
		if strings.TrimSpace(s.Name) == "" || strings.TrimSpace(s.Name) != s.Name || names[s.Name] || owners[s.Column] || !isOwnerField(f) {
			return nil, ErrRequiredScope
		}
		names[s.Name], owners[s.Column] = true, true
	}
	return r, nil
}

// The zero value of bun.DB has a nil embedded state. Accessing even its
// promoted DB field panics until bun.NewDB has initialized it.
func initializedDB(db *bun.DB) (ok bool) {
	if db == nil {
		return false
	}
	defer func() {
		if recover() != nil {
			ok = false
		}
	}()
	return db.DB != nil && db.Dialect() != nil
}

// Bun may panic on malformed model tags during metadata registration.
// Keep that boundary separate from application hooks and query execution.
func modelTable(db *bun.DB, typ reflect.Type) (table *schema.Table) {
	if typ.Kind() != reflect.Struct || !initializedDB(db) {
		return nil
	}
	defer func() {
		if recover() != nil {
			table = nil
		}
	}()
	return db.Table(typ)
}

// An identifier or raw expression can have an underlying string type. Bun
// renders it as SQL, so it cannot serve as an ordinary identity value.
func isExpression(typ reflect.Type) bool {
	return reflect.PointerTo(typ).Implements(reflect.TypeFor[schema.QueryAppender]())
}

func isOwnerField(f *schema.Field) bool {
	if f == nil || len(f.Index) != 1 {
		return false
	}
	typ := f.StructField.Type
	return !isExpression(typ) && (typ.Kind() == reflect.String || typ == reflect.TypeFor[uuid.UUID]())
}

type restriction struct {
	column string
	value  any
}

type restrictions []restriction

func (conditions restrictions) apply(q bun.QueryBuilder, alias string) {
	for _, p := range conditions {
		q.Where("? = ?", bun.Ident(alias+p.column), p.value)
	}
}

// Context selection may add known names but cannot disable mandatory scopes.
func (r *reader[T]) ownership(ctx context.Context, op ScopeOperation) (restrictions, error) {
	state := ResolveScopeState(ctx, ScopeDefaults{}, op)
	if len(r.scopes) > 0 && !state.UseDefaults {
		return nil, ErrRequiredScope
	}
	for _, name := range state.Names {
		if !slices.ContainsFunc(r.scopes, func(s FieldScope) bool { return s.Name == name }) {
			return nil, ErrRequiredScope
		}
	}
	conditions := make(restrictions, 0, len(r.scopes))
	for _, s := range r.scopes {
		value, ok := scopeFieldValue(ctx, s.Name)
		if !ok {
			return nil, ErrRequiredScope
		}
		if r.columns[s.Column].StructField.Type == reflect.TypeFor[uuid.UUID]() {
			id, err := uuid.Parse(value)
			if err != nil || id == uuid.Nil {
				return nil, ErrRequiredScope
			}
			value = id.String()
		}
		conditions = append(conditions, restriction{s.Column, value})
	}
	return conditions, nil
}

func (r *reader[T]) selectQuery(ctx context.Context, db bun.IDB, model any, criteria []SelectCriteria) (*bun.SelectQuery, error) {
	conditions, err := r.ownership(ctx, ScopeOperationSelect)
	if err != nil {
		return nil, err
	}
	q := db.NewSelect().Model(model)
	conditions.apply(q.QueryBuilder(), r.table.Alias+".")
	q.WhereGroup(" AND ", func(q *bun.SelectQuery) *bun.SelectQuery {
		for _, c := range criteria {
			if c != nil {
				q.Apply(c)
			}
		}
		return q
	})
	return q, nil
}

func (r *reader[T]) List(ctx context.Context, criteria ...SelectCriteria) ([]T, int, error) {
	return r.list(ctx, r.db, criteria)
}

func (r *reader[T]) ListTx(ctx context.Context, tx bun.IDB, criteria ...SelectCriteria) ([]T, int, error) {
	if !isTransaction(r.db, tx) {
		return nil, 0, ErrInvalidTransaction
	}
	return r.list(ctx, tx, criteria)
}

func (r *reader[T]) list(ctx context.Context, db bun.IDB, criteria []SelectCriteria) ([]T, int, error) {
	rows := []T{}
	q, err := r.selectQuery(ctx, db, &rows, criteria)
	if err != nil {
		return nil, 0, err
	}
	for _, pk := range r.table.PKs {
		q.OrderExpr("? ASC", bun.Ident(r.table.Alias+"."+pk.Name))
	}
	total, err := q.ScanAndCount(ctx)
	if err != nil {
		return nil, 0, MapDatabaseError(err, DetectDriver(r.db))
	}
	return rows, total, nil
}

func (r *reader[T]) Count(ctx context.Context, criteria ...SelectCriteria) (int, error) {
	return r.count(ctx, r.db, criteria)
}

func (r *reader[T]) CountTx(ctx context.Context, tx bun.IDB, criteria ...SelectCriteria) (int, error) {
	if !isTransaction(r.db, tx) {
		return 0, ErrInvalidTransaction
	}
	return r.count(ctx, tx, criteria)
}

func (r *reader[T]) count(ctx context.Context, db bun.IDB, criteria []SelectCriteria) (int, error) {
	q, err := r.selectQuery(ctx, db, (*T)(nil), criteria)
	if err != nil {
		return 0, err
	}
	total, err := q.Count(ctx)
	return total, MapDatabaseError(err, DetectDriver(r.db))
}
