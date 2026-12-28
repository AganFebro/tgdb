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
	TotalCount int // populated when QueryPlan.Count is true (or total matching before limit)
	IndexUsed  string
}
