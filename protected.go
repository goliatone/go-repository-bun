package repository

import (
	"context"
	"reflect"

	"github.com/uptrace/bun"
	"github.com/uptrace/bun/dialect"
)

// FieldCodec is borrowed from the application. Implementations must be
// concurrency-safe and return errors safe to disclose to the caller.
type FieldCodec interface {
	CheckPolicy(context.Context, string, bool) error
	SealField(context.Context, string, []byte, []byte) ([]byte, error)
	OpenField(context.Context, string, []byte, []byte) ([]byte, error)
	IndexField(context.Context, string, []byte) ([]byte, error)
}

type Client interface {
	FieldCodec
	DB() *bun.DB
}

type protectedError string

func (e protectedError) Error() string { return string(e) }

// Stable error categories shared with the mapper contract.
const (
	Denied      = protectedError("repository: protected access denied")
	Invalid     = protectedError("repository: invalid protected data")
	Config      = protectedError("repository: invalid protected configuration")
	Unsupported = protectedError("repository: unsupported protected operation")
)

// ScopeProvider resolves exactly one authorized namespace and group for
// the named operation. Missing or ambiguous authority must return an error.
type ScopeProvider func(context.Context, string) (Scope, error)
type Scope struct{ Namespace, Group string }

// Selection is the generated mapper's assignment mask. Owner and Callback
// are rejection flags, never permission to change ownership or execute SQL.
type Selection struct{ MRN, Clear, Owner, Callback bool }

// Mapper binds the generated descriptor to the current domain model. R is
// the adopter's private storage row. Only that row may reach the database.
type Mapper[T, R any] interface {
	Bind(context.Context, FieldCodec) error
	Encode(context.Context, FieldCodec, Scope, T, Selection) (R, error)
	Decode(context.Context, FieldCodec, Scope, R) (T, error)
}

// StorageBinding pairs an immutable generated mapper with the reviewed
// physical mapping. Pass this value as the mapper to either constructor.
type StorageBinding[T, R any] struct {
	Mapper[T, R]
	Storage StorageMapping
}

// ProtectedRepository reads and writes through an enrolled mapper. Tx variants borrow
// a bun.Tx or *bun.Tx from the enrolled DB. The owner must roll back on error.
// Selected creates always include ordinary fields. On a selected update,
// MRN selects only the pair and an empty selection writes only ordinary fields.
type ProtectedRepository[T any] interface {
	Get(context.Context, ...ProtectedPage) (T, error)
	GetTx(context.Context, bun.IDB, ...ProtectedPage) (T, error)
	GetByID(context.Context, string) (T, error)
	GetByIDTx(context.Context, bun.IDB, string) (T, error)
	List(context.Context, ...ProtectedPage) ([]T, int, error)
	ListTx(context.Context, bun.IDB, ...ProtectedPage) ([]T, int, error)
	Count(context.Context) (int, error)
	CountTx(context.Context, bun.IDB) (int, error)
	FindEqual(context.Context, SearchableField, string) (T, error)
	FindEqualTx(context.Context, bun.IDB, SearchableField, string) (T, error)

	Create(context.Context, T) (T, error)
	CreateTx(context.Context, bun.IDB, T) (T, error)
	CreateSelected(context.Context, T, Selection) (T, error)
	CreateSelectedTx(context.Context, bun.IDB, T, Selection) (T, error)
	Update(context.Context, T) (T, error)
	UpdateTx(context.Context, bun.IDB, T) (T, error)
	UpdateSelected(context.Context, T, Selection) (T, error)
	UpdateSelectedTx(context.Context, bun.IDB, T, Selection) (T, error)
	Delete(context.Context, T) error
	DeleteTx(context.Context, bun.IDB, T) error
}

type protectedRepo[T, R any] struct {
	db     *bun.DB
	codec  FieldCodec
	mapper Mapper[T, R]
	scope  ScopeProvider
	plan   *storagePlan
}

// NewRepositoryFromClient uses the same client's DB and field capability.
func NewRepositoryFromClient[T, R any](ctx context.Context, c Client, h ModelHandlers[T], m Mapper[T, R], s ScopeProvider) (ProtectedRepository[T], error) {
	if isNilValue(c) {
		return nil, Config
	}
	return NewProtectedRepository(ctx, c.DB(), c, h, m, s)
}

// NewProtectedRepository verifies a previously migrated SQLite store.
// The caller owns the database and codec. Enrollment never runs DDL.
func NewProtectedRepository[T, R any](ctx context.Context, db *bun.DB, c FieldCodec, h ModelHandlers[T], m Mapper[T, R], s ScopeProvider) (ProtectedRepository[T], error) {
	if err := checkEnrollment(ctx, db, c, h, s); err != nil {
		return nil, err
	}
	if isNilValue(m) {
		return nil, Config
	}
	var binding StorageBinding[T, R]
	switch v := m.(type) {
	case StorageBinding[T, R]:
		binding = v
	case *StorageBinding[T, R]:
		binding = *v
	default:
		return nil, Config
	}
	if isNilValue(binding.Mapper) {
		return nil, Config
	}
	plan, err := buildStorage[T, R](binding.Storage)
	if err != nil {
		return nil, err
	}
	if err = plan.bind(ctx, c, binding.Bind); err != nil {
		return nil, err
	}
	if err = plan.verify(ctx, db); err != nil {
		return nil, err
	}
	return &protectedRepo[T, R]{db: db, codec: c, mapper: binding.Mapper, scope: s, plan: plan}, nil
}

func checkEnrollment[T any](ctx context.Context, db *bun.DB, c FieldCodec, h ModelHandlers[T], s ScopeProvider) error {
	if ctx == nil || isNilValue(c) || h.NewRecord == nil || s == nil {
		return Config
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// A zero Bun handle has no initialized inner database or dialect.
	if db == nil || reflect.ValueOf(db).Elem().IsZero() || db.DB == nil {
		return Config
	}
	if db.Dialect().Name() != dialect.SQLite || h.ResolveIdentifier != nil || h.GetIdentifier != nil || h.GetIdentifierValue != nil || scopeConfigFromContext(ctx) != nil {
		return Unsupported
	}
	return nil
}

// The generated Bind must check each declared policy with exactly the
// configured search capability. A no-op binding cannot enroll a disabled client.
type policyProbe struct {
	codec   FieldCodec
	pending map[policyRequest]int
	failure error
}
type policyRequest struct {
	policy     string
	searchable bool
}

func (p *policyProbe) CheckPolicy(ctx context.Context, name string, searchable bool) error {
	if p.failure != nil {
		return p.failure
	}
	key := policyRequest{name, searchable}
	if p.pending[key] == 0 {
		p.failure = Config
		return p.failure
	}
	p.pending[key]--
	p.failure = p.codec.CheckPolicy(ctx, name, searchable)
	return p.failure
}

func (p *policyProbe) SealField(context.Context, string, []byte, []byte) ([]byte, error) {
	p.failure = Unsupported
	return nil, p.failure
}
func (p *policyProbe) OpenField(context.Context, string, []byte, []byte) ([]byte, error) {
	p.failure = Unsupported
	return nil, p.failure
}
func (p *policyProbe) IndexField(context.Context, string, []byte) ([]byte, error) {
	p.failure = Unsupported
	return nil, p.failure
}

func (p *storagePlan) bind(ctx context.Context, c FieldCodec, bind func(context.Context, FieldCodec) error) error {
	probe := &policyProbe{codec: c, pending: make(map[policyRequest]int)}
	for _, field := range p.columns {
		if field.policy != "" {
			probe.pending[policyRequest{field.policy, field.index != ""}]++
		}
	}
	if err := bind(ctx, probe); err != nil {
		return err
	}
	if probe.failure != nil {
		return probe.failure
	}
	for _, left := range probe.pending {
		if left != 0 {
			return Config
		}
	}
	return ctx.Err()
}
