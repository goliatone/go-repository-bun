# Generic Repository with Go Generics and Bun ORM

A generic implementation of a data access layer using Go generics and [Bun ORM](https://bun.uptrace.dev/).

## Features

- Generic repository pattern implementation
- CRUD operations with transactional support
- Dynamic query building with criteria functions
- Custom identifiers and UUID support
- Soft delete capabilities
- Raw query execution
- Bulk operations (`CreateMany`, `UpdateMany`, `UpsertMany`)
- `GetOrCreate` and `Upsert` convenience methods
- Map-native struct/map projection and patch helpers (no JSON roundtrip)
- Multi-database support (PostgreSQL, SQLite, MSSQL, MySQL)
- Sophisticated error handling with categorized errors
- Model metadata extraction and field introspection
- Transaction management utilities
- Comprehensive test coverage

## Installation

This revision requires **Go 1.26.0 or later**. Applications already declaring
Go 1.26.0 or newer can keep their `go` directive. When upgrading from v0.17.0
on an older Go version, update the module, workspace and builders as needed.

Go 1.26.0 includes the fixes for [GO-2025-3849](https://pkg.go.dev/vuln/GO-2025-3849)
and [GO-2025-4009](https://pkg.go.dev/vuln/GO-2025-4009). Later patches fix
other standard library vulnerabilities. Build production binaries with a
current security patch and scan them with your application's own toolchain.

```sh
go get github.com/goliatone/go-repository-bun
```

## Development Quality

The `toolchain go1.26.12` directive suggests Go 1.26.12 when working in this
module. Applications that import the library [select their own toolchain](https://go.dev/doc/toolchain).

CI pins lint and quality checks to **Go 1.26.12**. A separate compatibility
job runs `go test -mod=readonly ./...` on **Go 1.26.0** with toolchain
switching disabled. To reproduce that job locally, run
`GOWORK=off GOTOOLCHAIN=go1.26.0 go test -mod=readonly ./...`.

Run the quality checks from the module root. The formatting tasks use the
selected toolchain’s `gofmt`. Refresh the tools after changing Go versions.

```sh
export GOWORK=off GOTOOLCHAIN=go1.26.12
./taskfile go:tools:all
bash tools/quality/format_test.sh
./taskfile go:quality:baseline
```

`golangci-lint`, `govulncheck`, and `gosec` are managed through `./taskfile`.
The baseline job runs on matching pushes to `main` and manual workflow runs.
It checks formatting, tests and races, then compares lint and `gosec` results
with `ops/quality/baselines/`.
`govulncheck` runs without a baseline and fails the gate on reachable vulnerabilities.

## Usage

### Import the package

```go
import (
    repository "github.com/goliatone/go-repository-bun"
    "github.com/uptrace/bun"
    "github.com/google/uuid"
)
```

### Choosing a repository

Use `Repository[T]` for the existing UUID handlers, resolvers and bulk methods.
The following opt-in constructors leave that interface and its pagination
defaults unchanged. See the [runnable SQLite examples](capabilities_example_test.go).

| Constructor | Use it for | Scope |
| --- | --- | --- |
| `NewReader[T](db, scopes...)` | List and count a struct or keyless projection | Every configured field scope is required |
| `NewKeyed[T, K](db, options)` | Reader plus create, get, partial update and delete | Every configured field scope is required, including on insert |
| `NewTrustedSQL(db)` | Independent projections, scalars and specialized statements | Caller supplies every authorization predicate |

Use a [checked repository](#checked-field-encryption-on-sqlite) for protected
fields. `NewReader` and `NewKeyed` reject models with protected or malformed
`encrypt` declarations. The same rule applies to composite keys. Fields with
no declaration or the exact skip tag `encrypt:"-"` remain eligible.

#### Required owners and exact keys

Use a struct value for `T`. A single key uses the field's Go type, such as
`string`, `int64` or `uuid.UUID`. For a composite key, map each component
explicitly. This example uses a synthetic table.

```go
type Receipt struct {
    bun.BaseModel `bun:"table:sample_receipts,alias:r"`
    Group     string `bun:"group_id,pk"`
    Operation string `bun:"operation,pk"`
    Actor     string `bun:"actor,pk"`
    Value     string
    Version   int64
}

type ReceiptKey struct {
    Actor     string `bun:"actor"`
    Group     string `bun:"group_id"`
    Operation string `bun:"operation"`
}

func markReady(ctx context.Context, db *bun.DB, authorizedGroup string, key ReceiptKey, version int64) error {
    r, err := repository.NewKeyed[Receipt](db, repository.KeyOptions[ReceiptKey]{
        Scopes: []repository.FieldScope{{Name: "group", Column: "group_id"}},
    })
    if err != nil {
        return err
    }
    ctx = repository.WithScopeData(ctx, "group", authorizedGroup)
    return r.Update(ctx, key, repository.Patch[Receipt]{
        Columns:  []string{"value"},
        Values:   Receipt{Value: "ready"},
        Revision: &repository.Revision{Column: "version", Expected: version},
    })
}
```

- Declare every key and owner on the model as a direct field with a canonical
  Bun column name. Match the actual database primary key. Blank strings and
  nil UUIDs are invalid. Integer zero requires an explicit `AllowZero` entry
  naming that column. For an absent scalar key, an optional `Generate`
  callback such as `uuid.NewRandom` runs before insert. A generator and
  `AllowZero` cannot be combined. Assign all composite key fields explicitly.
  Database-generated identity keys and SQL expression types such as `bun.Safe`
  are unsupported as keys. If more than one row matches the complete scoped
  key, `Get` returns `ErrMultipleRows`.
- Obtain scope data from authenticated application context. With no configured
  scopes the repository is unscoped. Missing or blank required data, an
  unknown selected scope, `WithoutDefaultScopes` on a scoped repository, or
  an insert with the wrong owner returns `ErrRequiredScope`. Each owner must
  be a string or UUID. Supply it on the inserted model. Create binds the
  validated key and owner before model hooks run and checks them again on
  the returned row. A changed key or owner fails the checked write.
- `List` returns rows and the matching total. Pass `SelectPaginate` for an
  explicit page. Keyed lists append the full primary key in Bun order to
  break ties. For keyless projections choose a deterministic order in the
  caller. Criteria and Bun hooks are trusted application code. Keep column
  allowlists and query callbacks under application control.
- `Patch.Columns` assigns only the named mutable fields, including zero
  values. Primary keys, owners, skipped fields and the active revision
  column cannot be assigned. A revision guard requires a nonnegative integer
  that can be incremented. The update checks owner, key and revision in one
  statement and increments the revision on success. Use
  `IsSQLExpectedCountViolation` to handle a miss or stale write. A miss can
  also mean the row is outside the authorized scope.

#### Trusted SQL and transaction ownership

Keep `TrustedSQL` in the data-access layer. It does not read scope context,
parse SQL, or add predicates. Use one fixed statement per call with Bun
placeholders for values. Never accept SQL fragments or identifiers from input.

`TrustedSQL` checks the types of direct arguments and scan destinations for
protected or malformed `encrypt` declarations before executing SQL. It returns
`ErrInvalidModel` for such arguments and `ErrInvalidDestination` for such
destinations. It cannot identify protected tables in SQL, values hidden behind
interfaces or wrappers, or fields passed separately as scalars. Keep protected
data on the checked repository path.

```go
func receiptCount(ctx context.Context, tx bun.Tx, queries repository.TrustedSQL, authorizedGroup string) (int, error) {
    var total int
    err := queries.ScanOneTx(ctx, tx, &total,
        "SELECT count(*) FROM sample_receipts WHERE group_id = ?", authorizedGroup)
    return total, err
}
```

`Scan` takes a pointer to a slice and returns a fresh empty slice on a miss.
`ScanOne` takes a pointer to a scalar or projection. Use `sql.NullString` or
a nullable pointer for SQL NULL. Scalar results require one column. Check
`IsRecordNotFound` for zero rows and `errors.Is(err, repository.ErrMultipleRows)`
for extra rows. Each projection column must map to a distinct Bun field.
Unmapped columns, duplicate field bindings and unsupported destination shapes
return `ErrInvalidDestination`, including for empty result sets.
Scan, iteration and close errors leave the destination unchanged. Legacy
`Raw` and `RawTx` still scan slices of the repository model.

`Exec` returns the driver result. For writes that must affect an exact number
of rows, use `ExecExpected` or a keyed mutation. These standalone operations
own a transaction through the count check. All new `Tx` methods require a
live `bun.Tx` or `*bun.Tx` from the same Bun database. A pool is rejected.
Return any error from `db.RunInTx` so the owner rolls back **all** provisional
changes, including a write that affected too many rows. A borrowed operation
never commits, rolls back or retries. The caller owns recovery after an
uncertain commit.

These capabilities have SQLite coverage. Verify dialect-specific behavior,
including `RETURNING` and affected counts, before adopting another driver.

### Defining Models

```go
type User struct {
    bun.BaseModel `bun:"table:users,alias:u"`

    ID        uuid.UUID  `bun:"id,pk,notnull"`
    Name      string     `bun:"name,notnull"`
    Email     string     `bun:"email,notnull,unique"`
    DeletedAt *time.Time `bun:"deleted_at,soft_delete"`
    CreatedAt time.Time  `bun:"created_at,notnull"`
    UpdatedAt time.Time  `bun:"updated_at,notnull"`
}
```

### Creating Repository

```go
// Define handlers for your model
handlers := repository.ModelHandlers[*User]{
    NewRecord: func() *User {
        return &User{}
    },
    GetID: func(record *User) uuid.UUID {
        if record == nil {
            return uuid.Nil
        }
        return record.ID
    },
    SetID: func(record *User, id uuid.UUID) {
        record.ID = id
    },
    GetIdentifier: func() string {
        return "email" // Unique identifier field
    },
    GetIdentifierValue: func(record *User) string {
        if record == nil {
            return ""
        }
        return record.Email
    },
    ResolveIdentifier: func(identifier string) []repository.IdentifierOption {
        identifier = strings.TrimSpace(identifier)
        if identifier == "" {
            return nil
        }

        var lookups []repository.IdentifierOption

        if strings.Contains(identifier, "@") {
            lookups = append(lookups, repository.IdentifierOption{
                Column: "email",
                Value:  strings.ToLower(identifier),
            })
        }

        if _, err := uuid.Parse(identifier); err == nil {
            lookups = append(lookups, repository.IdentifierOption{
                Column: "id",
            })
        }

        // Always try username as a fallback.
        lookups = append(lookups, repository.IdentifierOption{
            Column: "username",
        })

        return lookups
    },
}

// Create repository instance
userRepo := repository.MustNewRepository[*User](db, handlers)
```

`ResolveIdentifier` is optional. When provided, the repository will try each returned `IdentifierOption` (column/value pair) in order until a record is found. Returning `nil` or an empty slice falls back to the default `GetIdentifier`/`GetIdentifierValue` behaviour.

For `Upsert*` and `GetOrCreate*`, you can also configure a composite/natural key resolver through repo options:

```go
userRepo := repository.MustNewRepositoryWithConfig[*User](
    db,
    handlers,
    nil, // db options
    repository.WithRecordLookupResolver(func(record *User) []repository.SelectCriteria {
        if record == nil {
            return nil
        }
        return []repository.SelectCriteria{
            repository.SelectBy("company_id", "=", record.CompanyID.String()),
            repository.SelectBy("name", "=", record.Name),
            // Optional domain ordering
            repository.OrderBy("updated_at DESC"),
        }
    }),
)
```

Lookup precedence in `Upsert*`/`GetOrCreate*` is:
1. `ID`
2. identifier (`GetIdentifierValue`)
3. `WithRecordLookupResolver` criteria

If resolver criteria are used, the repository appends a stable `id ASC` tie breaker to guarantee deterministic selection when criteria are not unique.

`WithRecordLookupResolver` is type checked against the repository model type. Mismatches fail validation and will fail `Upsert*`/`GetOrCreate*` fast if not validated explicitly.

### Checked field encryption on SQLite

Use a checked repository for models with an `encrypt` tag. Legacy constructors
allow absent tags and the exact skip tag `encrypt:"-"`. A protected or malformed
declaration blocks legacy data methods, including raw and transaction calls.
Validate at startup or use a Must constructor to fail immediately.

The application supplies a generated mapper, a field codec and a trusted
`ScopeProvider`. Resolve exactly one authorized namespace and group per
operation from the caller's identity. Deny missing or ambiguous authority.
The following example maps one searchable string to a private storage row.

```go
type Patient struct {
    ID    [16]byte
    Group *string
    MRN   *string `encrypt:"true,key=identity,searchable,index=mrn_idx"`
    Note  string
}

type patientRow struct {
    ID        [16]byte `bun:"id"`
    Namespace string   `bun:"namespace"`
    Group     string   `bun:"group"`
    AssignMRN bool     `bun:"-"`
    MRN       []byte   `bun:"mrn"`
    MRNIndex  []byte   `bun:"mrn_idx"`
    Note      string   `bun:"note"`
}

func patients(ctx context.Context, client repository.Client,
    mapper repository.Mapper[Patient, patientRow], scope repository.ScopeProvider,
) (repository.ProtectedRepository[Patient], error) {
    handlers := repository.ModelHandlers[Patient]{NewRecord: func() Patient { return Patient{} }}
    binding := repository.StorageBinding[Patient, patientRow]{
        Mapper: mapper,
        Storage: repository.StorageMapping{
            Table: "patients", Model: "patient.v1",
            Fields: []repository.StorageField{{
                Path: "MRN", ID: "mrn.v1", Column: "mrn",
                Normalizer: "exact.v1", Max: 1 << 20,
            }},
        },
    }
    return repository.NewRepositoryFromClient(ctx, client, handlers, binding, scope)
}
```

1. Prepare the migration with `repository.DescribeProtectedStorage[Patient, patientRow](binding.Storage)`.
   Review and freeze its output. Install `repository.StoreMarkerDDL` once, apply
   `TableSQL` and each entry in `IndexSQL`, then record the table name and
   `Fingerprint` in `bun_protected_stores(store, fingerprint)` in the migration.
   Constructors check the schema and marker. Never refresh them at startup.
2. Pass the generated mapper adapter to `patients`. For a separate Bun DB and
   codec, use `repository.NewProtectedRepository(ctx, db, codec, handlers, binding, scope)`.
   The caller owns both resources. The mapper must implement `repository.MRNIndexer`
   for lookup, delegating to the same namespace-bound index helper as writes.
3. Try an exact lookup in a fresh store. An omitted group comes from the
   scope. The returned record includes the generated UUID.

```go
func createAndFind(ctx context.Context, r repository.ProtectedRepository[Patient]) (Patient, error) {
    value := "0012a"
    if _, err := r.Create(ctx, Patient{MRN: &value}); err != nil {
        return Patient{}, err
    }
    return r.FindEqual(ctx, repository.MRNField, value)
}
```

The two calls above are independent. To make them atomic, use `CreateTx` and
`FindEqualTx` inside the same Bun transaction and return any error to its
owner for rollback. Two exact matches return `ErrProtectedAmbiguous`. More
than two scoped candidates return `ErrProtectedOverflow` before decoding.

Use `UpdateSelected` with `repository.Selection{}` for ordinary fields only,
`{MRN: true}` for the protected pair or `{MRN: true, Clear: true}` to clear it.
Ownership is immutable. Use `repository.ProtectedPage{OrderBy: "Note", Limit: 10}`
with `List` for a deterministic page. Both `List` and `Count` authenticate
every visible row for the total. Any failure discards the entire result.
The checked interface omits arbitrary criteria, raw SQL, relations, bulk
operations, upserts and caching.

### Basic Operations

```go
// Create
user := &User{Name: "John Doe", Email: "john.doe@example.com"}
created, err := userRepo.Create(ctx, user)

// Retrieve by ID
user, err := userRepo.GetByID(ctx, "user-uuid")

// Retrieve by identifier (email in this case)
user, err := userRepo.GetByIdentifier(ctx, "john.doe@example.com")

// Update
user.Name = "Jane Doe"
updated, err := userRepo.Update(ctx, user)

// Delete (soft delete if DeletedAt field exists)
err := userRepo.Delete(ctx, user)

// Force delete (permanent delete)
err := userRepo.ForceDelete(ctx, user)
```

### Bulk Operations

```go
// Create multiple records
users := []*User{
    {Name: "User 1", Email: "user1@example.com"},
    {Name: "User 2", Email: "user2@example.com"},
}
created, err := userRepo.CreateMany(ctx, users)

// Update multiple records
updated, err := userRepo.UpdateMany(ctx, users)

// Optional: reorder returned records to match input IDs
created, err = userRepo.CreateMany(ctx, users, repository.InsertReturnOrderByID())
updated, err = userRepo.UpdateMany(ctx, users, repository.UpdateReturnOrderByID())

// Upsert multiple records
upserted, err := userRepo.UpsertMany(ctx, users)
```

### Convenience Methods

```go
// Get or create
user := &User{Email: "new@example.com", Name: "New User"}
result, err := userRepo.GetOrCreate(ctx, user)

// Upsert (update if exists, create if not)
user := &User{ID: someID, Name: "Updated Name", Email: "email@example.com"}
result, err := userRepo.Upsert(ctx, user)
```

### Scopes

Scopes let you register reusable filters that are applied automatically to repository operations.

```go
const tenantScope = "tenant"

userRepo.RegisterScope(tenantScope, repository.ScopeDefinition{
    Select: func(ctx context.Context) []repository.SelectCriteria {
        value, ok := repository.ScopeData(ctx, tenantScope)
        if !ok {
            return nil
        }
        tenantID, ok := value.(uuid.UUID)
        if !ok || tenantID == uuid.Nil {
            return nil
        }
        return []repository.SelectCriteria{
            repository.SelectBy("company_id", "=", tenantID.String()),
        }
    },
})

if err := userRepo.SetScopeDefaults(repository.ScopeDefaults{
    Select: []string{tenantScope},
}); err != nil {
    panic(err)
}
```

To avoid duplicating the same guard logic in every scope, register the helper instead:

```go
userRepo.RegisterScope(tenantScope, repository.ScopeByField(tenantScope, "company_id"))
```

`ScopeByField` is fail-closed: when scope data is missing/invalid, it adds a no-match predicate.

For explicit fail-open behavior (legacy), use `ScopeByFieldOptional`:

```go
userRepo.RegisterScope(tenantScope, repository.ScopeByFieldOptional(tenantScope, "company_id"))
```

Activate scopes through the context. Default scopes run automatically unless disabled:

```go
ctx := repository.WithScopeData(ctx, tenantScope, tenantID)
users, total, err := userRepo.List(ctx) // tenant scope applied

ctx = repository.WithoutDefaultScopes(ctx)
ctx = repository.WithSelectScopes(ctx, tenantScope)
ctx = repository.WithScopeData(ctx, tenantScope, tenantID)
users, total, err = userRepo.List(ctx) // scope applied explicitly
```

Other operations can be scoped with `WithInsertScopes`, `WithUpdateScopes`, and `WithDeleteScopes`.

When scope data is missing or empty, `ScopeByField`/`ScopeByFieldRequired` add a no-match predicate so queries fail closed. If you need fail-open behavior, use `ScopeByFieldOptional`. To surface configuration mistakes early, `SetScopeDefaults` validates that every default references a registered scope and returns a validation error otherwise.

Each selected scope's WHERE expression and the caller's criteria are separate
AND groups. OR criteria can narrow a scope but cannot broaden it into another
Group. Unknown context-selected names also fail closed for select/update/delete.
Blank required helper names/fields and typed-nil scope data match no rows;
`ScopeByFieldOptional` preserves its explicit fail-open missing-data behavior.

Register every scope before selecting it, handle `SetScopeDefaults` errors at
startup, and verify each configured operation has the intended callback. A
registered custom no-op definition is still a trusted host choice. Repository
scope data must come from authenticated server context, not unchecked input.

These filters are SQL boundaries, not an IAM layer. Unconfigured repositories,
`Raw`/`RawTx`, `DB()`, trusted arbitrary query callbacks and explicit
`WithoutDefaultScopes` remain administrative escape hatches. Deletes may succeed
with zero matched rows; bulk updates can match only a subset. Host services must
check authorization and required mutation outcomes. Field scopes do not guard
inserts or stamp ownership; validate/stamp `Create`, `GetOrCreate` and upsert
inputs and restrict ownership-changing update columns in the host service.
All `*Tx` methods use the supplied `bun.IDB`; the caller owns commit/rollback
and must use the same transaction for every protected read and write.

If you need to propagate the active scope set into other infrastructure (for example, cache decorators), use `repository.ResolveScopeState(ctx, defaults, repository.ScopeOperationSelect)` together with `repository.ScopeDataSnapshot(ctx)` to build deterministic signatures.

For repositories that need explicit tenant/org predicates instead of registered
context scopes, use the lower-level scope helpers:

```go
expr, args, ok := repository.ScopeWhere(
	repository.ScopeColumns{Tenant: "cf.tenant_id", Org: "cf.org_id"},
	repository.ScopeValues{TenantID: tenantID, OrgID: orgID},
	repository.ScopeExact,
)
if ok {
	query = query.Where(expr, args...)
}
```

Supported modes are:

- `ScopeExact`: match the provided tenant/org exactly and fail closed when a
  configured column has no value.
- `ScopeGlobal`: match blank/global rows only.
- `ScopeExactOrGlobal`: match exact rows or blank/global rows where explicitly
  allowed by the caller.

`SelectScope`, `UpdateScope`, and `DeleteScope` apply the generated predicates
directly to Bun queries. `DefaultScope(record, values)` and
`DefaultScopeMap(values, scope)` fill missing tenant/org values on scoped
records or metadata maps before persistence. These helpers are app-agnostic:
the caller decides whether single-tenant defaults, multi-tenant actor claims, or
global fallback are allowed.

### Query Criteria

```go
// Legacy constructors keep compatibility defaults: LIMIT 25 OFFSET 0.
userRepo := repository.MustNewRepository[*User](db, handlers)
users, total, err := userRepo.List(ctx)

// List with pagination
users, total, err := userRepo.List(ctx,
    repository.SelectPaginate(10, 0),
    repository.OrderBy("created_at DESC"),
)

// Unsafe identifier/operator inputs are ignored or fail closed.
// Column names and operators are validated internally.
users, total, err = userRepo.List(ctx,
    repository.SelectBy("status", "=", "active"),
)

// Complex queries
users, total, err := userRepo.List(ctx,
    repository.SelectBy("status", "=", "active"),
    repository.SelectColumns("id", "name", "email"),
    repository.SelectRelation("Profile"),
    repository.SelectRawProcessor(func(q *bun.SelectQuery) *bun.SelectQuery {
        return q.Where("created_at > ?", time.Now().Add(-24*time.Hour)).
                WhereOr("updated_at > ?", time.Now().Add(-1*time.Hour))
    }),
)

// Count records
count, err := userRepo.Count(ctx,
    repository.SelectBy("status", "=", "active"),
)

// Delete with criteria
err := userRepo.DeleteWhere(ctx,
    repository.DeleteBy("status", "=", "inactive"),
    repository.DeleteByTimetz("created_at", "<", time.Now().Add(-365*24*time.Hour)),
)

// Delete by ID list
err = userRepo.DeleteWhere(ctx, repository.DeleteByIDs([]string{"id-1", "id-2"}))
```

`DeleteWhere`/`DeleteMany` now require at least one non-nil criteria function by default. To explicitly allow full-table deletes, configure:

```go
userRepo := repository.MustNewRepositoryWithConfig[*User](
    db,
    handlers,
    nil,
    repository.WithAllowFullTableDelete(true),
)
```

Use the config constructor to disable implicit pagination defaults:

```go
userRepo := repository.MustNewRepositoryWithConfig[*User](
    db,
    handlers,
    nil, // db options
    // no repo options => no implicit LIMIT/OFFSET
)
```

You can also set per repository defaults explicitly:

```go
userRepo := repository.MustNewRepositoryWithConfig[*User](
    db,
    handlers,
    nil, // db options
    repository.WithDefaultListPagination(50, 0),
)
```

Runtime mutation is also available via `SetDefaultListPagination(limit, offset)`, but it should be treated as an initialization stage setting. Changing defaults in live concurrent systems can lead to mixed pagination behavior across requests.

`SetDefaultListPagination` is exposed via the optional `DefaultListPaginationConfigurer` interface (not the base `Repository` interface):

```go
if cfg, ok := userRepo.(repository.DefaultListPaginationConfigurer); ok {
    cfg.SetDefaultListPagination(25, 0)
}
```

Migration note: `NewRepository` and `NewRepositoryWithOptions` preserve legacy `LIMIT 25 OFFSET 0` behavior for compatibility. To opt into unbounded default list behavior, use `NewRepositoryWithConfig(..., nil)` (or pass repo options explicitly).

### Transactions

```go
// Using manual transactions
tx, err := db.BeginTx(ctx, nil)
if err != nil {
    return err
}
defer tx.Rollback()

user, err := userRepo.CreateTx(ctx, tx, user)
if err != nil {
    return err
}

// All repository methods have Tx variants
updated, err := userRepo.UpdateTx(ctx, tx, user)
if err != nil {
    return err
}

err = tx.Commit()
```

### Raw Queries

This example is for untagged models. Direct Bun and `database/sql` handles,
callbacks, imports and older binaries can bypass the repository checks.
Restrict direct access to enrolled tables and fence incompatible writers.
Checked data statements use bound driver arguments outside Bun query hooks.
Keep query arguments and returned plaintext out of logs and traces.

```go
// Execute raw SQL queries
users, err := userRepo.Raw(ctx,
    "SELECT * FROM users WHERE created_at > ? AND status = ?",
    time.Now().Add(-24*time.Hour),
    "active",
)
```

### Error Handling

The package provides categorized errors for better error handling:

```go
err := userRepo.Create(ctx, user)
if err != nil {
    if repository.IsRecordNotFound(err) {
        // Handle not found
    }
    if repository.IsDuplicatedKey(err) {
        // Handle duplicate
    }
    if repository.IsConstraintViolation(err) {
        // Handle constraint violation
    }
    // Other error categories available
}
```

### Map Native Helpers

Use map-native helpers when integrating generic admin adapters that exchange `map[string]any`.

```go
mapper := repository.NewMapRecordMapper[*User](repository.MapRecordMapperConfig{
    ProjectionOptions: []repository.MapProjectionOption{
        repository.WithProjectionKeyMode(repository.MapKeyBun), // default
    },
    PatchOptions: []repository.MapPatchOption{
        repository.WithPatchKeyMode(repository.MapKeyBun), // default
        repository.WithPatchAllowedFields("name", "email", "updated_at"),
    },
})

payload := map[string]any{
    "name": "Updated Name",
}

record, err := mapper.ToRecord(payload)
asMap, err := mapper.ToMap(record)
patched, columns, err := mapper.ApplyPatch(record, payload)
_ = columns // Bun column names changed by the patch
```

ID based safe partial update flow:

```go
updated, err := repository.UpdateByIDWithMapPatch(
    ctx,
    userRepo,
    userID,
    map[string]any{"name": "Updated Name"},
    nil, // optional update criteria
    repository.WithPatchAllowedFields("name"),
)
```

Direct query update criteria from a map payload:

```go
criteria, err := repository.UpdateCriteriaForMapPatch(
    map[string]any{"name": "Updated Name"},
    repository.WithPatchAllowedFields("name"),
)
if err != nil {
    return err
}
// criteria includes UpdateColumns("name") + UpdateSetColumn("name", ...)
```

"Not found" checks support both helper and sentinel:

```go
if repository.IsRecordNotFound(err) || errors.Is(err, repository.ErrRecordNotFound) {
    // handle not found
}
```

## Advanced Features

### Model Metadata

The package provides utilities to extract model metadata and field information:

```go
// Get model fields with database metadata
fields := repository.GetModelFields(db, &User{})
for _, field := range fields {
    fmt.Printf("Field: %s, PK: %v, Type: %s\n", field.Name, field.IsPK, field.SQLType)
}

// Generate complete model metadata including JSON tags and validations
meta := repository.GenerateModelMeta(&User{})
fmt.Printf("Table: %s\n", meta.TableName)
for _, field := range meta.Fields {
    fmt.Printf("Field: %s, Required: %v, Unique: %v\n",
        field.Name, field.IsRequired, field.IsUnique)
}
```

### Transaction Management

The package includes a `TransactionManager` interface for managing database transactions:

```go
type TransactionManager interface {
    RunInTx(ctx context.Context, opts *sql.TxOptions,
        f func(ctx context.Context, tx bun.Tx) error) error
}
```

## Database Support

The repository automatically detects and adapts to different database drivers:

- PostgreSQL
- SQLite
- MSSQL
- MySQL

Database driver detection is handled automatically via the `DetectDriver` function.

## Project Structure

- `repo.go` - Main repository implementation and `DetectDriver` function
- `errors.go` - Custom error types and handlers
- `meta.go` - Model metadata extraction utilities
- `types.go` - Type definitions and interfaces
- `utils.go` - Utility functions including error helpers
- `query_*_criteria.go` - Query builder criteria functions
- `examples/` - Example usage and model definitions

## License

MIT
