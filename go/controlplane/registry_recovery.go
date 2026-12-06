package controlplane

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strconv"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

// RegistryScanObservation is machine/catalog evidence used after registry loss.
// Its epoch/generation are claims only; rebuild must advance both before use.
type RegistryScanObservation struct {
	DatabaseId          core.DatabaseId
	TenantKey           *core.TenantKey
	InstanceId          core.InstanceId
	StorageUri          string
	OwnerEpoch          int64
	PlacementGeneration int64
	ShardId             int
	SchemaFingerprint   *core.SchemaFingerprint
	ArtifactIds         []string
	CatalogDigest       string
	EvidenceRef         string
	ScannedAt           time.Time
}

type RegistryRecoveryScanner interface {
	Scan(ctx context.Context) ([]RegistryScanObservation, error)
}

type RegistryRecoveryWorkflow struct {
	OwnershipStore         core.OwnershipStore
	Scanner                RegistryRecoveryScanner
	Audit                  core.AuditSink
	MarkInstanceRecovering func(context.Context, core.InstanceId, string) error
	Now                    func() time.Time
	Id                     func() string
}

type RegistryRecoveryAction struct {
	DatabaseId               core.DatabaseId `json:"databaseId"`
	Kind                     string          `json:"kind"`
	OwnerEpochBefore         string          `json:"ownerEpochBefore,omitempty"`
	OwnerEpochAfter          string          `json:"ownerEpochAfter,omitempty"`
	PlacementGenerationAfter string          `json:"placementGenerationAfter,omitempty"`
	EvidenceRefs             []string        `json:"evidenceRefs"`
	Reason                   string          `json:"reason,omitempty"`
}

type RegistryRecoveryReport struct {
	RebuildId            string                   `json:"rebuildId"`
	StartedAt            time.Time                `json:"startedAt"`
	CompletedAt          time.Time                `json:"completedAt"`
	ScannedEvidenceCount int                      `json:"scannedEvidenceCount"`
	AmbiguousCount       int                      `json:"ambiguousCount"`
	RebuiltCount         int                      `json:"rebuiltCount"`
	QuarantinedCount     int                      `json:"quarantinedCount"`
	Actions              []RegistryRecoveryAction `json:"actions"`
	ConformanceGate      string                   `json:"conformanceGate"`
}

func (w *RegistryRecoveryWorkflow) now() time.Time {
	if w.Now != nil {
		return w.Now().UTC().Truncate(time.Millisecond)
	}
	return time.Now().UTC().Truncate(time.Millisecond)
}
func (w *RegistryRecoveryWorkflow) id() string {
	if w.Id != nil {
		return w.Id()
	}
	id, err := core.NewUUIDv7()
	if err == nil {
		return id
	}
	return "registry-recovery"
}
func recoveryConflict(message string) error {
	return core.NewError(core.ErrorCodeRegistryConflict, "controlplane.registry-recovery", message, false)
}
func scanDigest(o RegistryScanObservation) string {
	artifactIds := append([]string(nil), o.ArtifactIds...)
	sort.Strings(artifactIds)
	data, err := core.MarshalCanonical(map[string]any{"databaseId": string(o.DatabaseId), "tenantKey": o.TenantKey, "instanceId": string(o.InstanceId), "storageUri": o.StorageUri, "ownerEpoch": strconv.FormatInt(o.OwnerEpoch, 10), "placementGeneration": strconv.FormatInt(o.PlacementGeneration, 10), "artifactIds": artifactIds, "catalogDigest": o.CatalogDigest})
	if err != nil {
		return o.EvidenceRef
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
func newerScan(a, b RegistryScanObservation) bool {
	if a.PlacementGeneration != b.PlacementGeneration {
		return a.PlacementGeneration < b.PlacementGeneration
	}
	if a.OwnerEpoch != b.OwnerEpoch {
		return a.OwnerEpoch < b.OwnerEpoch
	}
	return a.ScannedAt.Before(b.ScannedAt)
}
func analyzeScan(group []RegistryScanObservation) (bool, RegistryScanObservation) {
	sorted := append([]RegistryScanObservation(nil), group...)
	sort.SliceStable(sorted, func(i, j int) bool { return newerScan(sorted[i], sorted[j]) })
	newest := sorted[len(sorted)-1]
	digest := scanDigest(newest)
	instances := map[core.InstanceId]bool{}
	conflict := false
	for _, candidate := range sorted {
		if candidate.PlacementGeneration != newest.PlacementGeneration {
			continue
		}
		conflict = conflict || scanDigest(candidate) != digest
		if candidate.OwnerEpoch == newest.OwnerEpoch {
			instances[candidate.InstanceId] = true
		}
	}
	return conflict || len(instances) > 1, newest
}
func generationOf(placement *core.PlacementRecord) int64 {
	if placement != nil && placement.PlacementGeneration != nil {
		return *placement.PlacementGeneration
	}
	return 0
}
func evidenceRefs(group []RegistryScanObservation) []string {
	out := make([]string, 0, len(group))
	for _, observation := range group {
		out = append(out, observation.EvidenceRef)
	}
	return out
}
func (w *RegistryRecoveryWorkflow) audit(ctx context.Context, eventType, reason string) {
	if w.Audit == nil {
		return
	}
	event, err := core.NewAuditEvent(eventType, "registry-recovery-workflow", core.AuditOutcomeSuccess, core.AuditPrivacyPublicOperational, w.now())
	if err == nil {
		event.Reason = &reason
		_ = w.Audit.AppendAuditEvent(ctx, event)
	}
}

// RebuildRegistry fails closed: even one authoritative claimant is quarantined
// until conformance recovery, and conflicting same-generation evidence requires
// explicit operator resolution. Epoch/generation always exceed scanned claims.
func (w *RegistryRecoveryWorkflow) RebuildRegistry(ctx context.Context) (*RegistryRecoveryReport, error) {
	if w.OwnershipStore == nil || w.Scanner == nil {
		return nil, fmt.Errorf("registry recovery requires an ownership store and scanner")
	}
	rebuildID, started := w.id(), w.now()
	scan, err := w.Scanner.Scan(ctx)
	if err != nil {
		return nil, err
	}
	groups := map[core.DatabaseId][]RegistryScanObservation{}
	instances := map[core.InstanceId]bool{}
	for _, observation := range scan {
		groups[observation.DatabaseId] = append(groups[observation.DatabaseId], observation)
		instances[observation.InstanceId] = true
	}
	instanceIds := make([]string, 0, len(instances))
	for instanceID := range instances {
		instanceIds = append(instanceIds, string(instanceID))
	}
	sort.Strings(instanceIds)
	for _, id := range instanceIds {
		if w.MarkInstanceRecovering != nil {
			if err := w.MarkInstanceRecovering(ctx, core.InstanceId(id), "registry rebuild "+rebuildID); err != nil {
				return nil, err
			}
		}
	}
	databaseIds := make([]string, 0, len(groups))
	for databaseID := range groups {
		databaseIds = append(databaseIds, string(databaseID))
	}
	sort.Strings(databaseIds)
	actions := make([]RegistryRecoveryAction, 0, len(databaseIds))
	rebuilt, quarantined := 0, 0
	for _, idText := range databaseIds {
		databaseID := core.DatabaseId(idText)
		group := groups[databaseID]
		ambiguous, authoritative := analyzeScan(group)
		maxEpoch, maxGeneration := int64(0), int64(0)
		for _, observation := range group {
			if observation.OwnerEpoch > maxEpoch {
				maxEpoch = observation.OwnerEpoch
			}
			if observation.PlacementGeneration > maxGeneration {
				maxGeneration = observation.PlacementGeneration
			}
		}
		placement, placementErr := w.OwnershipStore.GetPlacement(ctx, databaseID)
		if placementErr != nil {
			placement = nil
		}
		epochBase, generationBase := maxEpoch, maxGeneration
		if placement != nil {
			if placement.OwnerEpoch > epochBase {
				epochBase = placement.OwnerEpoch
			}
			if generationOf(placement) > generationBase {
				generationBase = generationOf(placement)
			}
		}
		safeEpoch, safeGeneration := epochBase+1, generationBase+1
		patch := core.JSONObject{"ownerInstanceId": authoritative.InstanceId, "storageUri": authoritative.StorageUri, "ownerEpoch": safeEpoch, "placementGeneration": safeGeneration, "dataReadiness": core.DataReadinessUnknown}
		action := RegistryRecoveryAction{DatabaseId: databaseID, OwnerEpochAfter: strconv.FormatInt(safeEpoch, 10), PlacementGenerationAfter: strconv.FormatInt(safeGeneration, 10), EvidenceRefs: evidenceRefs(group)}
		if placement != nil {
			action.OwnerEpochBefore = strconv.FormatInt(placement.OwnerEpoch, 10)
		}
		if ambiguous {
			action.Kind, action.Reason = "quarantined-ambiguous", "conflicting same-generation evidence requires operator resolution"
			if placement != nil {
				if _, err := w.OwnershipStore.CompareAndSwapPlacement(ctx, databaseID, placement.RecordVersion, core.Transition{ActorRef: "registry-recovery-workflow", Reason: "registry rebuild " + rebuildID, ExpectedState: string(placement.State), TargetState: string(core.PlacementQuarantined), Evidence: patch}); err != nil {
					return nil, err
				}
			} else {
				if authoritative.TenantKey == nil {
					return nil, recoveryConflict("ambiguous scan evidence cannot create quarantine placement without tenant identity")
				}
				// Registry loss must still leave a durable fail-closed authority
				// row. The claimant identity is recovery lineage, not serving
				// authority: quarantined/unknown readiness prevents use until an
				// operator resolves the immutable ambiguity evidence.
				record := core.PlacementRecord{DatabaseId: databaseID, TenantKey: authoritative.TenantKey, ShardId: authoritative.ShardId, OwnerInstanceId: authoritative.InstanceId, OwnerEpoch: safeEpoch, PlacementGeneration: &safeGeneration, State: core.PlacementQuarantined, DataReadiness: core.DataReadinessUnknown, StorageUri: authoritative.StorageUri, SchemaFingerprint: authoritative.SchemaFingerprint, UpdatedAt: w.now(), RecordVersion: 1}
				if _, err := w.OwnershipStore.CreatePlacement(ctx, record, "registry-rebuild-ambiguous:"+rebuildID+":"+string(databaseID)); err != nil {
					return nil, err
				}
			}
			quarantined++
			actions = append(actions, action)
			continue
		}
		needsMutation := placement == nil || placement.OwnerInstanceId != authoritative.InstanceId || placement.StorageUri != authoritative.StorageUri || placement.OwnerEpoch <= maxEpoch
		if !needsMutation {
			action.Kind, action.EvidenceRefs = "unchanged", []string{authoritative.EvidenceRef}
			action.OwnerEpochAfter = strconv.FormatInt(placement.OwnerEpoch, 10)
			actions = append(actions, action)
			continue
		}
		if placement == nil {
			if authoritative.TenantKey == nil {
				return nil, recoveryConflict("scan evidence cannot create placement without tenant identity")
			}
			record := core.PlacementRecord{DatabaseId: databaseID, TenantKey: authoritative.TenantKey, ShardId: authoritative.ShardId, OwnerInstanceId: authoritative.InstanceId, OwnerEpoch: safeEpoch, PlacementGeneration: &safeGeneration, State: core.PlacementQuarantined, DataReadiness: core.DataReadinessUnknown, StorageUri: authoritative.StorageUri, SchemaFingerprint: authoritative.SchemaFingerprint, UpdatedAt: w.now(), RecordVersion: 1}
			if _, err := w.OwnershipStore.CreatePlacement(ctx, record, "registry-rebuild:"+rebuildID+":"+string(databaseID)); err != nil {
				return nil, err
			}
			action.Kind = "created"
		} else {
			if _, err := w.OwnershipStore.CompareAndSwapPlacement(ctx, databaseID, placement.RecordVersion, core.Transition{ActorRef: "registry-recovery-workflow", Reason: "registry rebuild " + rebuildID, ExpectedState: string(placement.State), TargetState: string(core.PlacementQuarantined), Evidence: patch}); err != nil {
				return nil, err
			}
			action.Kind = "rebuilt"
		}
		rebuilt++
		action.EvidenceRefs = []string{authoritative.EvidenceRef}
		actions = append(actions, action)
	}
	report := &RegistryRecoveryReport{RebuildId: rebuildID, StartedAt: started, CompletedAt: w.now(), ScannedEvidenceCount: len(scan), AmbiguousCount: quarantined, RebuiltCount: rebuilt, QuarantinedCount: quarantined, Actions: actions, ConformanceGate: "requires-conformance-recovery-before-resume"}
	w.audit(ctx, "registry.rebuild", "registry rebuild "+rebuildID)
	return report, nil
}

// ResolveAmbiguity records the operator-selected evidence lineage while keeping
// the record quarantined pending conformance recovery.
func (w *RegistryRecoveryWorkflow) ResolveAmbiguity(ctx context.Context, databaseID core.DatabaseId, selectedEvidenceRef, operatorRef string) (*core.PlacementRecord, error) {
	if operatorRef == "" {
		return nil, recoveryConflict("operator resolution requires an operatorRef")
	}
	scan, err := w.Scanner.Scan(ctx)
	if err != nil {
		return nil, err
	}
	var selected *RegistryScanObservation
	maxEpoch, maxGeneration := int64(0), int64(0)
	for i := range scan {
		observation := &scan[i]
		if observation.DatabaseId != databaseID {
			continue
		}
		if observation.OwnerEpoch > maxEpoch {
			maxEpoch = observation.OwnerEpoch
		}
		if observation.PlacementGeneration > maxGeneration {
			maxGeneration = observation.PlacementGeneration
		}
		if observation.EvidenceRef == selectedEvidenceRef {
			copy := *observation
			selected = &copy
		}
	}
	if selected == nil {
		return nil, recoveryConflict("selected evidence is not present in the current scan")
	}
	placement, err := w.OwnershipStore.GetPlacement(ctx, databaseID)
	if err != nil {
		return nil, err
	}
	if placement.OwnerEpoch > maxEpoch {
		maxEpoch = placement.OwnerEpoch
	}
	if generationOf(placement) > maxGeneration {
		maxGeneration = generationOf(placement)
	}
	updated, err := w.OwnershipStore.CompareAndSwapPlacement(ctx, databaseID, placement.RecordVersion, core.Transition{ActorRef: operatorRef, Reason: "operator ambiguity resolution " + selectedEvidenceRef, ExpectedState: string(placement.State), TargetState: string(core.PlacementQuarantined), Evidence: core.JSONObject{"ownerInstanceId": selected.InstanceId, "storageUri": selected.StorageUri, "ownerEpoch": maxEpoch + 1, "placementGeneration": maxGeneration + 1, "dataReadiness": core.DataReadinessUnknown}})
	if err != nil {
		return nil, err
	}
	w.audit(ctx, "registry.ambiguity-resolution", "operator selected "+selectedEvidenceRef+" for "+string(databaseID))
	return updated, nil
}

// CompleteRecovery resumes a quarantined placement only after explicit passing
// conformance evidence. It never implicitly clears ambiguity or rebuild risk.
func (w *RegistryRecoveryWorkflow) CompleteRecovery(ctx context.Context, databaseID core.DatabaseId, conformanceEvidence core.JSONObject) (*core.PlacementRecord, error) {
	passed, _ := conformanceEvidence["passed"].(bool)
	vectorSet, ok := conformanceEvidence["vectorSet"].(string)
	if !passed || !ok || vectorSet == "" {
		return nil, recoveryConflict("conformance recovery evidence is absent or did not pass; placement remains quarantined")
	}
	placement, err := w.OwnershipStore.GetPlacement(ctx, databaseID)
	if err != nil {
		return nil, err
	}
	if placement.State != core.PlacementQuarantined {
		return nil, recoveryConflict("only quarantined recovered placements may resume through conformance recovery")
	}
	updated, err := w.OwnershipStore.CompareAndSwapPlacement(ctx, databaseID, placement.RecordVersion, core.Transition{ActorRef: "registry-recovery-workflow", Reason: "conformance recovery " + vectorSet, ExpectedState: string(core.PlacementQuarantined), TargetState: string(core.PlacementActive), Evidence: core.JSONObject{"dataReadiness": core.DataReadinessLocalReady}})
	if err != nil {
		return nil, err
	}
	w.audit(ctx, "registry.recovery-complete", "conformance recovery completed for "+string(databaseID))
	return updated, nil
}
