package types

import "errors"

// Sentinel errors mapped cleanly to HTTP status codes by the API layer.
var (
	ErrNotFound               = errors.New("not found")
	ErrConflict               = errors.New("conflict")
	ErrValidation             = errors.New("validation error")
	ErrUnauthorized           = errors.New("unauthorized")
	ErrForbidden              = errors.New("forbidden")
	ErrTableExists            = errors.New("table already exists")
	ErrTableNotFound          = errors.New("table not found")
	ErrForeignKey             = errors.New("foreign key constraint violation")
	ErrCheckpointPinClobbered = errors.New("checkpoint pinned message was clobbered")
	ErrEpochMismatch          = errors.New("checkpoint epoch mismatch (split-brain detected)")
	ErrPayloadTooLarge        = errors.New("payload exceeds maximum size")
	ErrRateLimited            = errors.New("rate limited")
	ErrFenced                 = errors.New("instance fenced due to higher epoch")
)

// FilterOp enumerates supported PostgREST-style filter operators.
type FilterOp string

const (
	OpEq    FilterOp = "eq"
	OpNeq   FilterOp = "neq"
	OpGt    FilterOp = "gt"
	OpGte   FilterOp = "gte"
	OpLt    FilterOp = "lt"
	OpLte   FilterOp = "lte"
	OpLike  FilterOp = "like"
	OpILike FilterOp = "ilike"
	OpIn    FilterOp = "in"
	OpIs    FilterOp = "is"
)

// FilterCondition represents a single column predicate.
type FilterCondition struct {
	Column string
	Op     FilterOp
	Value  Value   // used for single-value ops
	Values []Value // used for OpIn
}

// OrderSpec represents an ORDER BY clause on a column.
type OrderSpec struct {
	Column string
	Desc   bool
}

// QueryPlan describes a SELECT query against a single table.
type QueryPlan struct {
	Table   string
	Select  []string
	Filters []FilterCondition
	OrderBy []OrderSpec
	Limit   int
	Offset  int
	Count   bool
}

// QueryResult holds the rows and metadata returned by Engine.Query.
type QueryResult struct {
	Rows       []RowRecord
	TotalCount int // populated when QueryPlan.Count is true (or -1 when not computed)
	IndexUsed  string
}

// TxOpKind enumerates operations permitted inside an atomic multi-table transaction.
type TxOpKind string

const (
	TxOpInsert TxOpKind = "insert"
	TxOpUpdate TxOpKind = "update"
	TxOpDelete TxOpKind = "delete"
)

// TxOp represents a single step inside a multi-table atomic transaction (/rest/v1/tx).
type TxOp struct {
	Op              TxOpKind          `json:"op"`
	Table           string            `json:"table"`
	Rows            []map[string]any  `json:"rows,omitempty"`    // for insert
	Filters         []FilterCondition `json:"filters,omitempty"` // for update/delete
	Patch           map[string]any    `json:"patch,omitempty"`   // for update
	Inc             map[string]int64  `json:"inc,omitempty"`     // atomic integer delta adjustments for update (e.g. {"balance_cents": -2400})
	ExpectedVersion *uint64           `json:"expected_version,omitempty"`
	MinAffected     int               `json:"min_affected,omitempty"` // fail tx with ErrConflict if fewer rows matched
	MaxAffected     int               `json:"max_affected,omitempty"` // fail tx with ErrConflict if more rows matched (0 = unlimited)
}

// TxRequest describes an atomic multi-table transaction.
type TxRequest struct {
	Ops        []TxOp         `json:"ops"`
	Durability DurabilityMode `json:"-"`
}

// TxOpResult holds the affected rows for each step of a committed transaction.
type TxOpResult struct {
	Op    TxOpKind    `json:"op"`
	Table string      `json:"table"`
	Rows  []RowRecord `json:"rows"`
}

// TxResult holds the results of all steps in a committed transaction.
type TxResult struct {
	TxID    string       `json:"tx_id"`
	Results []TxOpResult `json:"results"`
}
