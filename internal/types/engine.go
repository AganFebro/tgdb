package types

import "context"

// Engine defines the core database contract consumed by the HTTP API, Realtime,
// Storage, and Studio layers.
type Engine interface {
	// Lifecycle
	Open(ctx context.Context) error
	Close(ctx context.Context) error

	// DDL
	CreateTable(ctx context.Context, schema TableSchema) (*TableSchema, error)
	AlterTable(ctx context.Context, table string, patch SchemaPatch) (*TableSchema, error)
	DropTable(ctx context.Context, table string) error
	GetTable(name string) (*TableSchema, error)
	ListTables() []*TableSchema

	// DML, Query & Atomic Transactions
	Query(ctx context.Context, q QueryPlan) (QueryResult, error)
	Insert(ctx context.Context, table string, rows []map[string]any, opts WriteOpts) ([]RowRecord, error)
	Update(ctx context.Context, table string, filters []FilterCondition, patch map[string]any, opts WriteOpts) ([]RowRecord, error)
	Delete(ctx context.Context, table string, filters []FilterCondition, opts WriteOpts) ([]RowRecord, error)
	Tx(ctx context.Context, req TxRequest) (TxResult, error)

	// Realtime & Ops
	Subscribe(table string) (<-chan ChangeEvent, func())
	CheckpointNow(ctx context.Context) error
	Rekey(ctx context.Context) error
	Stats() EngineStats
	StorageTopicID() int64
}
