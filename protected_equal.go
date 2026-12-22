package repository

import (
	"bytes"
	"context"
	"database/sql"
	"reflect"

	"github.com/google/uuid"
	"github.com/uptrace/bun"
)

// SearchableField names a generated exact.v1 field, never a SQL identifier.
type SearchableField uint8

const (
	MRNField              SearchableField = 1
	ErrProtectedAmbiguous                 = protectedError("repository: multiple protected matches")
	ErrProtectedOverflow                  = protectedError("repository: protected candidate limit exceeded")
	protectedCandidateMax                 = 2
)

// MRNIndexer is an optional capability of the enrolled mapper. Delegate
// to the same generated field index helper as Encode and Decode.
type MRNIndexer interface {
	IndexMRN(ctx context.Context, codec FieldCodec, namespace, value string) ([]byte, error)
}

func (r *protectedRepo[T, R]) FindEqual(ctx context.Context, field SearchableField, value string) (T, error) {
	return r.findEqual(ctx, field, value)
}
func (r *protectedRepo[T, R]) FindEqualTx(ctx context.Context, tx bun.IDB, field SearchableField, value string) (T, error) {
	return r.findEqual(ctx, field, value, tx)
}

func (r *protectedRepo[T, R]) findEqual(ctx context.Context, field SearchableField, value string, tx ...bun.IDB) (T, error) {
	var zero T
	c := r.plan.secret
	indexer, ok := r.mapper.(MRNIndexer)
	if !ok || field != MRNField || c.field != "MRN" || c.index == "" {
		return zero, Unsupported
	}
	if len(value) > c.max {
		return zero, Invalid
	}
	read, err := r.prepareRead(ctx, "find_equal", uuid.Nil, tx)
	if err != nil {
		return zero, err
	}
	probe := &pairCodec{FieldCodec: r.codec, policy: c.policy}
	digest, err := indexer.IndexMRN(ctx, probe, read.scope.Namespace, value)
	if err != nil {
		return zero, err
	}
	if probe.failed || probe.opened || probe.sealed || len(digest) != 32 || !bytes.Equal(probe.pair.index, digest) {
		return zero, Invalid
	}
	read.query.text += " AND " + quotedColumn(c.index) + " = ? LIMIT ?"
	read.query.args = append(read.query.args, probe.pair.index, protectedCandidateMax+1)
	// Detect overflow before any candidate is opened.
	var candidates []R
	err = r.readRows(ctx, read, protectedCandidateMax, func(row R) error {
		candidates = append(candidates, row)
		return nil
	})
	if err != nil {
		return zero, err
	}
	return r.matchCandidates(ctx, read.scope, candidates, probe.pair.index, value)
}

func (r *protectedRepo[T, R]) matchCandidates(ctx context.Context, s Scope, rows []R, digest []byte, value string) (T, error) {
	var zero, result T
	n := 0
	for _, row := range rows {
		if !bytes.Equal(r.plan.pair(row).index, digest) {
			return zero, Invalid
		}
		v, err := r.decodeVisible(ctx, s, uuid.Nil, row)
		if err != nil {
			return zero, err
		}
		if r.plan.matchesExact(v, value) {
			result = v
			n++
		}
	}
	switch n {
	case 0:
		return zero, NewRecordNotFound()
	case 1:
		return result, nil
	default:
		return zero, ErrProtectedAmbiguous
	}
}

// Enrollment restricts exact.v1 to these three types. NULL never matches
// an empty string. A digest collision alone does not establish equality.
func (p *storagePlan) matchesExact(model any, want string) bool {
	v := reflect.ValueOf(model).FieldByIndex(p.secret.path)
	switch value := v.Interface().(type) {
	case string:
		return value == want
	case *string:
		return value != nil && *value == want
	case sql.NullString:
		return value.Valid && value.String == want
	default:
		return false
	}
}
