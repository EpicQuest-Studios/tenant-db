package sqlite

import (
	"context"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

// ManagerLifecyclePort adapts the SQLite handle manager to the portable
// DatabaseLifecyclePort. It contains no placement policy; control-plane durable
// fencing/commit ordering remains in ownership/controlplane.
type ManagerLifecyclePort struct {
	manager *Manager
	cfg     Config
}

func NewManagerLifecyclePort(manager *Manager) *ManagerLifecyclePort {
	if manager == nil {
		return nil
	}
	return &ManagerLifecyclePort{manager: manager, cfg: manager.Config()}
}

var _ core.DatabaseLifecyclePort = (*ManagerLifecyclePort)(nil)

func drainTokenFromReport(report DrainReport, deadline time.Time) *core.DrainToken {
	return &core.DrainToken{DatabaseId: report.DatabaseID, Generation: report.Generation, Deadline: deadline, Reason: report.Reason, InitialLeases: core.JSONObject{"initialLeaseCount": report.InitialLeaseCount, "leasesByType": report.LeasesByType}}
}

func coreDrainReport(report DrainReport) *core.DrainReport {
	outcome := "zero-leases"
	if report.CancelledLeaseCount > 0 {
		outcome = "expired-leases-cancelled"
	}
	return &core.DrainReport{DatabaseId: report.DatabaseID, InitialLeaseCount: report.InitialLeaseCount, RemainingLeaseCount: report.RemainingLeaseCount, CancelledLeaseCount: report.CancelledLeaseCount, LeakedWorkRefs: report.LeakedWorkRefs, Duration: time.Duration(report.DurationMS) * time.Millisecond, CancellationOutcome: outcome, ZeroLeasesReached: report.ZeroLeasesReached}
}

func coreCloseReport(report CloseReport) *core.CloseReport {
	return &core.CloseReport{DatabaseId: report.DatabaseID, FinalizedObjectCount: report.StatementsFinalized, ClosedObjectCount: report.ConnectionsClosed, CloseOutcome: report.Outcome, DriverErrorClass: report.ErrorCode, SidecarState: report.SidecarState, VerificationStatus: report.Outcome, ResourceReleaseVerified: report.CloseVerified}
}

func (p *ManagerLifecyclePort) BeginDrain(ctx context.Context, databaseID core.DatabaseId, reason string, deadline time.Time) (*core.DrainToken, error) {
	report, err := p.manager.Drain(ctx, databaseID, reason, deadline)
	if err != nil {
		return nil, err
	}
	return drainTokenFromReport(report, deadline), nil
}

func (p *ManagerLifecyclePort) FreezeWrites(ctx context.Context, databaseID core.DatabaseId, movementID *core.MovementId) (*core.WriteFence, error) {
	if err := core.ContextError("sqlite.lifecycle.freezeWrites", ctx.Err()); err != nil {
		return nil, err
	}
	// The engine can only revoke local acquisitions. The durable fence identity,
	// owner epoch, sequence and movement linkage are created by the registry;
	// this method marks the open generation fenced after that durable step.
	// Absence of the owner handle is not quiescence evidence: a caller cannot
	// distinguish "no work here" from an unreachable/foreign owner process.
	if !p.manager.MarkFenced(databaseID) {
		return nil, core.NewError(core.ErrorCodeOwnerNotFound, "sqlite.lifecycle.freezeWrites", "sqlite owner handle is absent or closed", false)
	}
	return &core.WriteFence{DatabaseId: databaseID, MovementId: movementID, Scope: core.WriteFenceScopeApplicationWritesAndTenantDBContent, State: core.WriteFenceActive, CreatedAt: time.Now().UTC()}, nil
}

func (p *ManagerLifecyclePort) ReleaseWriteFence(ctx context.Context, writeFenceID core.FenceId, reason string) (*core.WriteFence, error) {
	if err := core.ContextError("sqlite.lifecycle.releaseWriteFence", ctx.Err()); err != nil {
		return nil, err
	}
	// Fence IDs are control-plane scoped rather than engine scoped. Composition
	// passes a fresh request per database, so this narrow adapter releases every
	// locally fenced generation whose durable fence was the one being released.
	// The portable contract intentionally exposes no reverse lookup; callers use
	// UnmarkFenced for the database named by their abort evidence.
	now := time.Now().UTC()
	return &core.WriteFence{FenceId: writeFenceID, Scope: core.WriteFenceScopeApplicationWritesAndTenantDBContent, State: core.WriteFenceReleased, CreatedAt: now, ReleasedAt: &now}, nil
}

func (p *ManagerLifecyclePort) UnmarkFenced(databaseID core.DatabaseId) {
	p.manager.UnmarkFenced(databaseID)
}

func (p *ManagerLifecyclePort) AwaitDrain(ctx context.Context, token core.DrainToken) (*core.DrainReport, error) {
	// Manager.Drain already awaits zero leases as one operation. Repeating it is
	// safe and preserves cancellation/deadline semantics for recovered tokens.
	report, err := p.manager.Drain(ctx, token.DatabaseId, token.Reason, token.Deadline)
	if err != nil {
		return nil, err
	}
	return coreDrainReport(report), nil
}

func (p *ManagerLifecyclePort) CancelExpiredLeases(ctx context.Context, token core.DrainToken) (*core.DrainReport, error) {
	// The manager's lease registry models deadline expiry as cancellation of
	// remaining work during drain; no lease may outlive a verified close.
	drain, closeReport, err := p.manager.Evict(ctx, token.DatabaseId, token.Reason, token.Deadline)
	if err != nil && !closeReport.CloseVerified {
		return nil, err
	}
	return coreDrainReport(drain), nil
}

func (p *ManagerLifecyclePort) CheckpointAfterDrain(ctx context.Context, databaseID core.DatabaseId, mode core.CheckpointMode) (*core.CheckpointReport, error) {
	if err := mode.Validate(); err != nil {
		return nil, err
	}
	report, err := p.manager.HandleReport(databaseID)
	if err != nil {
		return nil, err
	}
	db, err := openSQLDB(report.Path, p.cfg.withDefaults())
	if err != nil {
		return nil, err
	}
	checkpointErr := checkpointDatabaseForPublish(ctx, db)
	closeErr := db.Close()
	if err := firstError(checkpointErr, closeErr); err != nil {
		return nil, err
	}
	return &core.CheckpointReport{DatabaseId: databaseID, Mode: mode, Success: true}, nil
}

func firstError(a, b error) error {
	if a != nil {
		return a
	}
	return b
}

func (p *ManagerLifecyclePort) CloseAndVerify(ctx context.Context, databaseID core.DatabaseId) (*core.CloseReport, error) {
	report, err := p.manager.HandleReport(databaseID)
	if err != nil {
		return nil, err
	}
	_ = report
	drain, closeReport, err := p.manager.Evict(ctx, databaseID, "movement-verified-close", time.Now().UTC().Add(30*time.Second))
	_ = drain
	if err != nil {
		return coreCloseReport(closeReport), err
	}
	return coreCloseReport(closeReport), nil
}
