package repository

import (
	"context"
	"database/sql"
	"reflect"
	"slices"
	"time"

	"github.com/uptrace/bun"
	"github.com/uptrace/bun/schema"
)

type resultTarget struct {
	dest       reflect.Value
	element    reflect.Type
	one        bool
	projection *schema.Table
}

func scanTarget(db *bun.DB, dest any, one bool) (resultTarget, error) {
	ptr := reflect.ValueOf(dest)
	if ptr.Kind() != reflect.Pointer || ptr.IsNil() {
		return resultTarget{}, ErrInvalidDestination
	}
	t := resultTarget{dest: ptr.Elem(), one: one, element: ptr.Type().Elem()}
	if !one {
		if t.element.Kind() != reflect.Slice {
			return resultTarget{}, ErrInvalidDestination
		}
		t.element = t.element.Elem()
	}
	typ := t.element
	if typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}
	// A tagged struct can also implement sql.Scanner.
	if blocksLegacyModel(typ) {
		return resultTarget{}, ErrInvalidDestination
	}
	if scalar(typ) {
		return t, nil
	}
	table := modelTable(db, typ)
	if table == nil || len(table.FieldMap) == 0 {
		return resultTarget{}, ErrInvalidDestination
	}
	t.projection = table
	return t, nil
}

func scalar(typ reflect.Type) bool {
	if reflect.PointerTo(typ).Implements(reflect.TypeFor[sql.Scanner]()) {
		return true
	}
	switch typ.Kind() {
	case reflect.Bool, reflect.String, reflect.Float32, reflect.Float64:
		return true
	}
	return integer(typ) || typ == reflect.TypeFor[time.Time]() || typ == reflect.TypeFor[[]byte]()
}

func (t resultTarget) query(ctx context.Context, db *bun.DB, handle bun.IDB, query string, args []any) (value reflect.Value, err error) {
	rows, err := handle.QueryContext(ctx, query, args...)
	if err != nil {
		return reflect.Value{}, MapDatabaseError(err, DetectDriver(db))
	}
	defer func() {
		if closeErr := rows.Close(); err == nil && closeErr != nil {
			err = MapDatabaseError(closeErr, DetectDriver(db))
		}
	}()
	return t.read(ctx, db, rows)
}

// Check even empty results before scanning. Bun accepts alternate column
// names and may silently discard unmapped columns. Neither should permit
// an incomplete or overwritten projection to appear successful.
func (t resultTarget) accepts(columns []string) bool {
	if t.projection == nil {
		return len(columns) == 1
	}
	seen := make([][]int, 0, len(columns))
	for _, name := range columns {
		field := t.projection.LookupField(name)
		if field == nil || slices.ContainsFunc(seen, func(index []int) bool { return slices.Equal(index, field.Index) }) {
			return false
		}
		seen = append(seen, field.Index)
	}
	return len(seen) > 0
}

// Stage fresh elements, including pointers and backing arrays, until every
// scan, iteration and close succeeds. Never reuse caller-owned slice capacity.
func (t resultTarget) read(ctx context.Context, db *bun.DB, rows *sql.Rows) (reflect.Value, error) {
	var staged reflect.Value
	columns, err := rows.Columns()
	if err != nil {
		return staged, MapDatabaseError(err, DetectDriver(db))
	}
	if !t.accepts(columns) {
		return staged, ErrInvalidDestination
	}
	if !t.one {
		staged = reflect.MakeSlice(t.dest.Type(), 0, 0)
	}
	for rows.Next() {
		if t.one && staged.IsValid() {
			return reflect.Value{}, ErrMultipleRows
		}
		value, err := t.scanRow(ctx, db, rows)
		if err != nil {
			return reflect.Value{}, MapDatabaseError(err, DetectDriver(db))
		}
		if t.one {
			staged = value
		} else {
			staged = reflect.Append(staged, value)
		}
	}
	if err := rows.Err(); err != nil {
		return reflect.Value{}, MapDatabaseError(err, DetectDriver(db))
	}
	if !staged.IsValid() {
		return staged, MapDatabaseError(sql.ErrNoRows, DetectDriver(db))
	}
	return staged, nil
}

func (t resultTarget) scanRow(ctx context.Context, db *bun.DB, rows *sql.Rows) (reflect.Value, error) {
	// Bun delegates scalars (including nullable pointers) to database/sql
	// and maps struct columns through the dialect's metadata.
	if t.projection != nil && t.element.Kind() == reflect.Pointer {
		obj := reflect.New(t.element.Elem())
		return obj, db.ScanRow(ctx, rows, obj.Interface())
	}
	value := reflect.New(t.element)
	return value.Elem(), db.ScanRow(ctx, rows, value.Interface())
}
