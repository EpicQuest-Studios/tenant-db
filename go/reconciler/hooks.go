// Package reconciler contains backend-neutral schema-reconciliation contracts.
// Engine packages supply database connections and executors; this package owns
// no concrete sqlite/postgres dependency.
package reconciler

import (
	"context"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

// FreezeValidator is the portable schema-freeze hook invoked before a schema
// reconciliation attempt. Implementations read durable ownership/control-plane
// evidence and must be side-effect-free.
type FreezeValidator interface {
	ValidateSchemaMutation(ctx context.Context, databaseID core.DatabaseId) error
}

// ExecutionHooks are the backend-neutral lifecycle hooks around one serialized
// schema-reconciliation run. They are deliberately narrow in Phase 1: durable
// claiming/version state remains in core.SchemaUnitRecord and engine metadata.
type ExecutionHooks struct {
	BeforeReconcile func(ctx context.Context, unit core.SchemaUnitRecord) error
	AfterReconcile  func(ctx context.Context, unit core.SchemaUnitRecord, runErr error) error
}

func (h ExecutionHooks) Before(ctx context.Context, unit core.SchemaUnitRecord) error {
	if h.BeforeReconcile != nil {
		return h.BeforeReconcile(ctx, unit)
	}
	return nil
}

func (h ExecutionHooks) After(ctx context.Context, unit core.SchemaUnitRecord, runErr error) error {
	if h.AfterReconcile != nil {
		return h.AfterReconcile(ctx, unit, runErr)
	}
	return nil
}
