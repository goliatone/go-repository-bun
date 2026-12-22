package repository

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"

	"github.com/uptrace/bun"
)

const markerTable = "bun_protected_stores"

// StoreMarkerDDL is shared by protected tables. Run it once in an explicit
// migration, then install the reviewed table, indexes and marker together.
const StoreMarkerDDL = `CREATE TABLE "bun_protected_stores" ("store" TEXT PRIMARY KEY NOT NULL, "fingerprint" TEXT NOT NULL)`

// ProtectedSchema contains canonical SQLite DDL and a versioned marker.
// Persist Fingerprint under the table name only after migration succeeds.
type ProtectedSchema struct {
	TableSQL    string
	IndexSQL    []string
	Fingerprint string
}

// DescribeProtectedStorage builds migration inputs without opening a database.
// Freeze the reviewed output in the migration. Never refresh a live marker at startup.
func DescribeProtectedStorage[T, R any](mapping StorageMapping) (ProtectedSchema, error) {
	plan, err := buildStorage[T, R](mapping)
	if err != nil {
		return ProtectedSchema{}, err
	}
	return plan.schema, nil
}

// Only validated single-part identifiers enter the storage plan.
func quotedColumn(name string) string { return `"` + name + `"` }

func (p *storagePlan) describe(mapping StorageMapping, model, row reflect.Type, signature [][3]string) (ProtectedSchema, error) {
	var out ProtectedSchema
	var columns, checks []string
	for _, c := range p.columns {
		q := quotedColumn(c.name)
		def := q + " " + c.kind
		if !c.nullable {
			def += " NOT NULL"
		}
		switch c.name {
		case p.id:
			def += " PRIMARY KEY CHECK (typeof(" + q + ")='blob' AND length(" + q + ")=16 AND " + q + "<>zeroblob(16))"
		case p.namespace, p.group:
			def += " CHECK (typeof(" + q + ")='text' AND length(trim(" + q + "))>0)"
		case p.revision:
			def += " DEFAULT 1 CHECK (typeof(" + q + ")='integer' AND " + q + ">0)"
		default:
			if c.policy != "" {
				def += fmt.Sprintf(" CHECK (%s IS NULL OR (typeof(%s)='blob' AND length(%s) BETWEEN 1 AND %d))", q, q, q, c.max+4096)
			}
		}
		columns = append(columns, def)
		if c.index != "" {
			idx := quotedColumn(c.index)
			nullable := " NOT NULL"
			if c.nullable {
				nullable = ""
			}
			columns = append(columns, idx+" BLOB"+nullable+" CHECK ("+idx+" IS NULL OR (typeof("+idx+")='blob' AND length("+idx+")=32))")
			checks = append(checks, "CHECK (("+q+" IS NULL)=("+idx+" IS NULL))")
			unique := ""
			if c.unique {
				unique = "UNIQUE "
			}
			out.IndexSQL = append(out.IndexSQL, "CREATE "+unique+"INDEX "+quotedColumn(p.table+"__"+c.index)+" ON "+quotedColumn(p.table)+" ("+quotedColumn(p.namespace)+", "+idx+")")
		}
	}
	out.TableSQL = "CREATE TABLE " + quotedColumn(p.table) + " (" + strings.Join(append(columns, checks...), ", ") + ")"
	// The generated mapper verifies its own fingerprint in Bind. This separate
	// store marker also covers the physical row, ownership and index layout.
	data, err := json.Marshal([]any{
		"storage.v1", "serializer.v1", mapping, model.PkgPath(), model.Name(),
		row.PkgPath(), row.Name(), signature, out.TableSQL, out.IndexSQL,
	})
	if err != nil {
		return ProtectedSchema{}, Config
	}
	out.Fingerprint = fmt.Sprintf("%x", sha256.Sum256(data))
	return out, nil
}

// Verify exact definitions in main. Affinity alone cannot establish the
// byte checks, NULL pairing, collation, uniqueness or absence of defaults.
func (p *storagePlan) verify(ctx context.Context, db *bun.DB) (result error) {
	rows, err := db.QueryContext(ctx, `SELECT sql FROM main.sqlite_schema
 WHERE tbl_name IN (?, ?) AND type IN ('table','index') AND sql IS NOT NULL`, markerTable, p.table)
	if err != nil {
		return schemaError(ctx)
	}
	defer func() {
		if closeErr := rows.Close(); closeErr != nil && result == nil {
			result = Config
		}
	}()
	want := map[string]bool{StoreMarkerDDL: true, p.schema.TableSQL: true}
	for _, q := range p.schema.IndexSQL {
		want[q] = true
	}
	for rows.Next() {
		var ddl string
		if rows.Scan(&ddl) != nil || !want[ddl] {
			return Config
		}
		delete(want, ddl)
	}
	if rows.Err() != nil || len(want) != 0 {
		return schemaError(ctx)
	}
	var fingerprint string
	if db.QueryRowContext(ctx, `SELECT fingerprint FROM main.bun_protected_stores WHERE store = ?`, p.table).Scan(&fingerprint) != nil || fingerprint != p.schema.Fingerprint {
		return schemaError(ctx)
	}
	return ctx.Err()
}

func schemaError(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return Config
}
