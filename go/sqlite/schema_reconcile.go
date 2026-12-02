package sqlite

import (
	"context"
	"fmt"
	"strings"

	sr "github.com/EpicQuest-Studios/schema-reconciler/go/core"
	"github.com/EpicQuest-Studios/schema-reconciler/go/core/model"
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
	SchemaFrozen                  bool
}

type SchemaReconcileResult struct {
	Outcome           string
	AppliedChanges    int
	ReportedChanges   int
	Skipped           bool
	SchemaFingerprint core.SchemaFingerprint
}

func tenantInternalObject(id model.ObjectId) bool {
	name := strings.ToLower(id.Name)
	parent := strings.ToLower(id.Parent)
	return strings.HasPrefix(name, "_tenant_db_") || strings.HasPrefix(parent, "_tenant_db_")
}

func objectVisible(id model.ObjectId) bool { return !tenantInternalObject(id) }

// ReconcileSchema executes schema-reconciler on the database's pinned writer
// connection. The handle lease serializes the run with ordinary leases; SQLite
// itself supplies writer serialization. Version state is updated only after a
// successful verified run, so an applied-but-unrecorded crash safely reruns.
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
	prior, err := ReadSchemaStateMetadata(ctx, conn)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	if prior.SchemaUnitID != req.SchemaUnitID {
		_ = conn.Close()
		return nil, core.NewError(core.ErrorCodeMigrationFailed, op, "schema unit does not match tenant database metadata", false)
	}
	if prior.State == "current" && prior.AppliedSchemaVersion != nil && *prior.AppliedSchemaVersion == req.TargetSchemaVersion && prior.TargetSchemaVersion == req.TargetSchemaVersion {
		result := &SchemaReconcileResult{Outcome: "up-to-date", Skipped: true}
		if prior.SchemaFingerprint != nil {
			result.SchemaFingerprint = *prior.SchemaFingerprint
		}
		_ = conn.Close()
		return result, nil
	}
	starting := prior
	starting.TargetSchemaVersion = req.TargetSchemaVersion
	starting.MinimumToleratedSchemaVersion = req.MinimumToleratedSchemaVersion
	starting.State = "reconciling"
	if err := WriteSchemaStateMetadata(ctx, conn, starting); err != nil {
		_ = conn.Close()
		return nil, err
	}
	if err := conn.Close(); err != nil {
		return nil, classifyDriverError(op, err)
	}

	builder := sr.NewBuilder().
		DataSource(srsqlite.NewDB(entry.db)).
		Namespace("main").
		DesiredState(sr.DesiredStateOfScript(req.DesiredSQL)).
		Dialect(srsqlite.New()).
		Policy(sr.DefaultPolicy()).
		Filter(objectVisible)
	reconciler, err := builder.Build()
	if err != nil {
		return nil, core.WrapError(core.ErrorCodeMigrationFailed, op, "schema reconciler configuration failed", false, err)
	}
	report, reconcileErr := reconciler.Reconcile(ctx)

	conn, err = entry.db.Conn(context.Background())
	if err != nil {
		return nil, classifyDriverError(op, err)
	}
	defer conn.Close()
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
	if report.Plan != nil && report.Plan.DesiredFingerprint != "" {
		fingerprint = core.SchemaFingerprint(report.Plan.DesiredFingerprint)
		finalState.SchemaFingerprint = &fingerprint
	}
	if err := WriteSchemaStateMetadata(ctx, conn, finalState); err != nil {
		return nil, err
	}
	return &SchemaReconcileResult{
		Outcome: report.Outcome.String(), AppliedChanges: len(report.Applied), ReportedChanges: len(report.Reported),
		SchemaFingerprint: fingerprint,
	}, nil
}
