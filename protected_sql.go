package repository

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"strings"
	"time"

	"github.com/google/uuid"
)

// SQL identifiers and the complete projection are fixed at enrollment. Use
// the same underlying transaction for bound statements and reloads. Bun's
// string formatter would inline the arguments into query-hook events.
func (p *storagePlan) tableSQL() string { return "main." + quotedColumn(p.table) }

type statement struct {
	text string
	args []any
}

func (p *storagePlan) reload(pred protectedPredicate) statement {
	return statement{"SELECT " + p.projection + " FROM " + p.tableSQL() + " WHERE " + pred.where, pred.args}
}

// Only enrolled identifiers and predicate placeholders belong in the SQL.
// Scope, identity and revision values travel separately as bound arguments.
func (p *storagePlan) deleteStatement(pred protectedPredicate) statement {
	return statement{"DELETE FROM " + p.tableSQL() + " WHERE " + pred.where, pred.args}
}

// A primary-key statement returns exactly one row or fails. Consume the
// entire result before reading back so deferred SQLite errors are visible.
func (r *protectedRepo[T, R]) one(ctx context.Context, tx *sql.Tx, q statement) (result R, err error) {
	var zero R
	rows, err := tx.QueryContext(ctx, q.text, q.args...)
	if err != nil {
		return zero, storageFailure(ctx, err)
	}
	defer func() {
		if closeErr := rows.Close(); closeErr != nil && err == nil {
			result, err = zero, storageFailure(ctx, closeErr)
		}
	}()
	if !rows.Next() {
		if err = rows.Err(); err != nil {
			return zero, storageFailure(ctx, err)
		}
		return zero, sql.ErrNoRows
	}
	if err = r.scanRow(ctx, rows, &result); err != nil {
		return zero, err
	}
	if rows.Next() {
		return zero, Invalid
	}
	if err = rows.Err(); err != nil {
		return zero, storageFailure(ctx, err)
	}
	return result, nil
}

func (r *protectedRepo[T, R]) scanRow(ctx context.Context, rows *sql.Rows, result *R) error {
	dest := make([]any, 0, len(r.plan.columns)+1)
	row := reflect.ValueOf(result).Elem()
	for _, c := range r.plan.columns {
		dest = append(dest, storageScan{row.FieldByName(c.field), c})
		if c.index != "" {
			dest = append(dest, storageScan{row.FieldByName(c.field + "Index"), storageColumn{kind: "BLOB", nullable: c.nullable}})
		}
	}
	if rows.Scan(dest...) != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
		return Invalid
	}
	return nil
}

// Scan strictly by SQLite storage class. In particular a TEXT value must
// never be silently converted into an envelope or an empty blob into NULL.
type storageScan struct {
	field reflect.Value
	col   storageColumn
}

func (s storageScan) Scan(src any) error {
	f := s.field
	if src == nil {
		if !s.col.nullable {
			return Invalid
		}
		f.SetZero()
		return nil
	}
	switch v := src.(type) {
	case int64:
		if s.col.kind != "INTEGER" || v <= 0 {
			return Invalid
		}
		f.SetInt(v)
	case []byte:
		if s.col.kind != "BLOB" {
			return Invalid
		}
		if f.Kind() == reflect.Array {
			if len(v) != 16 {
				return Invalid
			}
			reflect.Copy(f, reflect.ValueOf(v))
		} else {
			dst := make([]byte, len(v))
			copy(dst, v)
			f.SetBytes(dst)
		}
	case string:
		if s.col.kind != "TEXT" {
			return Invalid
		}
		return scanText(f, v)
	default:
		return Invalid
	}
	return nil
}

func scanText(f reflect.Value, text string) error {
	if f.Kind() == reflect.Pointer {
		f.Set(reflect.New(f.Type().Elem()))
		f = f.Elem()
	}
	switch f.Type() {
	case reflect.TypeFor[string]():
		f.SetString(text)
	case reflect.TypeFor[sql.NullString]():
		f.Set(reflect.ValueOf(sql.NullString{String: text, Valid: true}))
	case reflect.TypeFor[time.Time]():
		stamp, err := time.Parse(time.RFC3339Nano, text)
		if err != nil {
			return Invalid
		}
		f.Set(reflect.ValueOf(stamp))
	default:
		return Invalid
	}
	return nil
}

func storageValue(v reflect.Value) any {
	if v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return nil
		}
		v = v.Elem()
	}
	switch v.Kind() {
	case reflect.Array:
		id := make([]byte, 16)
		reflect.Copy(reflect.ValueOf(id), v)
		return id
	case reflect.Slice:
		return v.Bytes()
	}
	if stamp, ok := v.Interface().(time.Time); ok {
		return stamp.Format(time.RFC3339Nano)
	}
	return v.Interface()
}

func rowID(v reflect.Value) uuid.UUID {
	var id uuid.UUID
	reflect.Copy(reflect.ValueOf(id[:]), v.FieldByName("ID"))
	return id
}

type assignments struct {
	names  []string
	values []any
}

func (a *assignments) add(name string, v any) {
	a.names = append(a.names, quotedColumn(name))
	a.values = append(a.values, v)
}

func (p *storagePlan) assignments(row reflect.Value, create, selected, assign bool) assignments {
	var a assignments
	for _, c := range p.columns {
		switch c.name {
		case p.revision, p.deleted:
			continue
		case p.id, p.namespace, p.group:
			if !create {
				continue
			}
		default:
			if c.policy != "" && !assign || c.policy == "" && !create && selected && assign {
				continue
			}
		}
		a.add(c.name, storageValue(row.FieldByName(c.field)))
		if c.index != "" {
			a.add(c.index, storageValue(row.FieldByName(c.field+"Index")))
		}
	}
	return a
}

func (p *storagePlan) mutation(a assignments, create bool, pred protectedPredicate) (statement, error) {
	if create {
		params := strings.TrimSuffix(strings.Repeat("?,", len(a.names)), ",")
		return statement{"INSERT INTO " + p.tableSQL() + " (" + strings.Join(a.names, ", ") + ") VALUES (" + params + ") RETURNING " + p.projection, a.values}, nil
	}
	if len(a.names) == 0 {
		return statement{}, Unsupported
	}
	for i, name := range a.names {
		a.names[i] = name + " = ?"
	}
	if p.revision != "" {
		rev := quotedColumn(p.revision)
		a.names = append(a.names, rev+" = "+rev+" + 1")
	}
	return statement{"UPDATE " + p.tableSQL() + " SET " + strings.Join(a.names, ", ") + " WHERE " + pred.where + " RETURNING " + p.projection, append(a.values, pred.args...)}, nil
}

func (r *protectedRepo[T, R]) prior(ctx context.Context, tx *sql.Tx, w protectedWrite[T]) (R, error) {
	row, err := r.one(ctx, tx, r.plan.reload(w.predicate))
	if errors.Is(err, sql.ErrNoRows) {
		err = r.noMatch()
	}
	return row, err
}

func (r *protectedRepo[T, R]) noMatch() error {
	if r.plan.revision != "" {
		return ErrProtectedConflict
	}
	return NewRecordNotFound()
}
