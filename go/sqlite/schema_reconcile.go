package sqlite

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"

	sr "github.com/EpicQuest-Studios/schema-reconciler/go/core"
	"github.com/EpicQuest-Studios/schema-reconciler/go/core/model"
	"github.com/EpicQuest-Studios/schema-reconciler/go/core/spi"
	srsqlite "github.com/EpicQuest-Studios/schema-reconciler/go/sqlite"
	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

// SchemaReconcileRequest is one serialized owner-scoped schema convergence run
// for one SQLite database. Desired SQL is application schema only; `_tenant_db_*`
// objects are invisible to reconciliation and protected by an ObjectFilter.
type SchemaReconcileRequest struct {
	SchemaUnitID                  core.SchemaUnitId
	DesiredSQL                    string
	TargetSchemaVersion           int64
	MinimumToleratedSchemaVersion int64
	ExpectedSchemaFingerprint     *core.SchemaFingerprint
	VerifyOnly                    bool
	SchemaFrozen                  bool
	ReplicationAdapter            core.ReplicationAdapter
	ReplicaTechnologyVersion      string
}

type SchemaReconcileResult struct {
	Outcome           string
	AppliedChanges    int
	ReportedChanges   int
	DifferenceCount   int
	Skipped           bool
	SchemaFingerprint core.SchemaFingerprint
}

func tenantInternalObject(id model.ObjectId) bool {
	name := strings.ToLower(id.Name)
	parent := strings.ToLower(id.Parent)
	return strings.HasPrefix(name, "_tenant_db_") || strings.HasPrefix(parent, "_tenant_db_")
}

func objectVisible(inventory *core.OwnedObjectInventory) sr.ObjectFilter {
	ownedNames := map[string]struct{}{}
	ownedPrefixes := make([]string, 0)
	if inventory != nil {
		for _, object := range inventory.Objects {
			for _, key := range []string{"name", "objectName"} {
				if name, ok := object[key].(string); ok && name != "" {
					ownedNames[name] = struct{}{}
				}
			}
			for _, key := range []string{"prefix", "namePrefix"} {
				if prefix, ok := object[key].(string); ok && prefix != "" {
					ownedPrefixes = append(ownedPrefixes, prefix)
				}
			}
		}
	}
	ignored := func(name string) bool {
		if name == "" {
			return false
		}
		if _, ok := ownedNames[name]; ok {
			return true
		}
		for _, prefix := range ownedPrefixes {
			if strings.HasPrefix(name, prefix) {
				return true
			}
		}
		return false
	}
	return func(id model.ObjectId) bool {
		if tenantInternalObject(id) {
			return false
		}
		if inventory != nil && (ignored(id.Name) || ignored(id.Parent)) {
			return false
		}
		return true
	}
}

type nonClosingReconcileConn struct{ spi.Conn }

func (c nonClosingReconcileConn) Close() error { return c.Conn.Rollback(context.Background()) }

func (c nonClosingReconcileConn) DeferDetach(namespace string) {
	if d, ok := c.Conn.(interface{ DeferDetach(string) }); ok {
		d.DeferDetach(namespace)
	}
}

type pinnedReconcileDB struct {
	conn spi.Conn
	used atomic.Bool
}

func (d *pinnedReconcileDB) Conn(ctx context.Context) (spi.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !d.used.CompareAndSwap(false, true) {
		return nil, errors.New("schema reconciliation requested more than one connection")
	}
	return nonClosingReconcileConn{Conn: d.conn}, nil
}

func (d *pinnedReconcileDB) Close() error { return nil }

// ReconcileSchema executes schema-reconciler on the database's pinned writer
// connection. The handle lease serializes the run with ordinary leases; SQLite
// itself supplies writer serialization. Verify-only runs plan and inspect drift
// without mutating application schema or successful version state. Mutating
// runs update version state only after a successful verified run, so an
// applied-but-unrecorded crash safely reruns reconciliation.
func (d *Database) ReconcileSchema(ctx context.Context, req SchemaReconcileRequest) (*SchemaReconcileResult, error) {
	op := "sqlite.schema.reconcile"
	ctx = contextOrBackground(ctx)
	if err := d.lease.validateUse(ctx, op); err != nil {
		return nil, err
	}
	if req.SchemaFrozen {
		return nil, core.NewError(core.ErrorCodeSchemaFrozen, op, "schema reconciliation is blocked by a durable schema freeze", true)
	}
	if req.SchemaUnitID == "" || strings.TrimSpace(req.DesiredSQL) == "" || req.TargetSchemaVersion < 1 || req.MinimumToleratedSchemaVersion < 0 || req.MinimumToleratedSchemaVersion > req.TargetSchemaVersion {
		return nil, fmt.Errorf("invalid schema reconciliation request")
	}
	if req.ExpectedSchemaFingerprint != nil {
		if err := req.ExpectedSchemaFingerprint.Validate(); err != nil {
			return nil, err
		}
	}
	entry := d.lease.entry
	reconLease, err := entry.manager.acquireNested(d.lease, LeaseReconciliation)
	if err != nil {
		return nil, err
	}
	defer reconLease.Release()
	conn, err := entry.db.Conn(ctx)
	if err != nil {
		return nil, classifyDriverError(op, err)
	}
	defer conn.Close()
	prior, err := ReadSchemaStateMetadata(ctx, conn)
	if err != nil {
		return nil, err
	}
	if prior.SchemaUnitID != req.SchemaUnitID {
		return nil, core.NewError(core.ErrorCodeMigrationFailed, op, "schema unit does not match tenant database metadata", false)
	}
	if req.ExpectedSchemaFingerprint != nil && prior.State == "current" && prior.AppliedSchemaVersion != nil &&
		*prior.AppliedSchemaVersion == req.TargetSchemaVersion && prior.SchemaFingerprint != nil &&
		*prior.SchemaFingerprint == *req.ExpectedSchemaFingerprint {
		return &SchemaReconcileResult{
			Outcome: "skipped", Skipped: true, DifferenceCount: 0,
			SchemaFingerprint: *req.ExpectedSchemaFingerprint,
		}, nil
	}

	var inventory *core.OwnedObjectInventory
	if req.ReplicationAdapter != nil {
		version := req.ReplicaTechnologyVersion
		if version == "" {
			version = "unknown"
		}
		inventory, err = req.ReplicationAdapter.OwnedObjects(ctx, version)
		if err != nil {
			return nil, core.WrapError(core.ErrorCodeReplicationUnavailable, op, "replication owned-object inventory unavailable", true, err)
		}
		if inventory == nil {
			return nil, core.NewError(core.ErrorCodeReplicationUnavailable, op, "replication owned-object inventory is absent", true)
		}
		if err := d.lease.validateUse(ctx, op); err != nil {
			return nil, err
		}
	}

	builder := sr.NewBuilder().
		DataSource(&pinnedReconcileDB{conn: srsqlite.NewConn(conn)}).
		Namespace("main").
		DesiredState(sr.DesiredStateOfScript(req.DesiredSQL)).
		Dialect(srsqlite.New()).
		Policy(sr.DefaultPolicy()).
		Filter(objectVisible(inventory))
	reconciler, err := builder.Build()
	if err != nil {
		return nil, core.WrapError(core.ErrorCodeMigrationFailed, op, "schema reconciler configuration failed", false, err)
	}

	if req.VerifyOnly {
		plan, planErr := reconciler.Plan(ctx)
		if err := d.lease.validateUse(ctx, op); err != nil {
			return nil, err
		}
		if planErr != nil {
			return nil, core.WrapError(core.ErrorCodeMigrationFailed, op, "schema verification planning failed", true, planErr)
		}
		outcome := "up-to-date"
		if len(plan.Changes) == 0 {
			outcome = "verified"
		}
		fingerprint := core.SchemaFingerprint("")
		if plan.DesiredFingerprint != "" {
			fingerprint = core.SchemaFingerprint(plan.DesiredFingerprint)
		}
		return &SchemaReconcileResult{
			Outcome: outcome, DifferenceCount: len(plan.Differences), SchemaFingerprint: fingerprint,
		}, nil
	}

	starting := prior
	starting.TargetSchemaVersion = req.TargetSchemaVersion
	starting.MinimumToleratedSchemaVersion = req.MinimumToleratedSchemaVersion
	starting.State = "reconciling"
	if err := WriteSchemaStateMetadata(ctx, conn, starting); err != nil {
		return nil, err
	}

	report, reconcileErr := reconciler.Reconcile(ctx)
	if err := d.lease.validateUse(ctx, op); err != nil {
		return nil, err
	}

	finalState, readErr := ReadSchemaStateMetadata(ctx, conn)
	if readErr != nil {
		return nil, readErr
	}
	finalState.TargetSchemaVersion = req.TargetSchemaVersion
	finalState.MinimumToleratedSchemaVersion = req.MinimumToleratedSchemaVersion
	if reconcileErr != nil {
		finalState.State = "failed-retryable"
		_ = WriteSchemaStateMetadata(context.Background(), conn, finalState)
		return nil, core.WrapError(core.ErrorCodeMigrationFailed, op, "schema reconciliation failed", true, reconcileErr)
	}
	finalState.State = "current"
	applied := req.TargetSchemaVersion
	finalState.AppliedSchemaVersion = &applied
	fingerprint := core.SchemaFingerprint("")
	differenceCount := 0
	if report.Plan != nil {
		differenceCount = len(report.Plan.Differences)
		if report.Plan.DesiredFingerprint != "" {
			fingerprint = core.SchemaFingerprint(report.Plan.DesiredFingerprint)
			finalState.SchemaFingerprint = &fingerprint
		}
	}
	if err := WriteSchemaStateMetadata(ctx, conn, finalState); err != nil {
		return nil, err
	}
	return &SchemaReconcileResult{
		Outcome: reconcileOutcomeWire(report.Outcome), AppliedChanges: len(report.Applied), ReportedChanges: len(report.Reported),
		DifferenceCount: differenceCount, SchemaFingerprint: fingerprint,
	}, nil
}

func reconcileOutcomeWire(outcome sr.ReconcileOutcome) string {
	switch outcome {
	case sr.OutcomeReconciled:
		return "reconciled"
	case sr.OutcomeReportedOnly:
		return "reported-only"
	case sr.OutcomeUpToDate:
		return "up-to-date"
	default:
		return strings.ToLower(outcome.String())
	}
}
