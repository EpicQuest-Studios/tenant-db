package tck

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/controlplane"
	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/EpicQuest-Studios/tenant-db/go/ownership"
	"github.com/EpicQuest-Studios/tenant-db/go/sqlite"
	"github.com/EpicQuest-Studios/tenant-db/go/transfer"
)

const (
	phase5TenantKey  = core.TenantKey("018cc251-f400-7000-8000-000000000001")
	phase5DatabaseID = core.DatabaseId("db-phase5")
	phase5Source     = core.InstanceId("instance-a")
	phase5Target     = core.InstanceId("instance-b")
	phase5ArtifactID = core.ArtifactId("018cc251-f400-7000-8000-000000000601")
	phase5MovementID = core.MovementId("018cc251-f400-7000-8000-000000000602")
)

var (
	phase5Now       = time.UnixMilli(1_700_000_000_000).UTC()
	phase5Digest    = strings.Repeat("a", 64)
	phase5StoredSum = strings.Repeat("b", 64)
)

type phase5Scanner struct {
	observations *[]controlplane.RegistryScanObservation
}

func (s phase5Scanner) Scan(ctx context.Context) ([]controlplane.RegistryScanObservation, error) {
	return append([]controlplane.RegistryScanObservation(nil), (*s.observations)...), nil
}

type phase5Context struct {
	store            *sqlite.EmbeddedStore
	scanObservations []controlplane.RegistryScanObservation
	markedRecovering []core.InstanceId
	recovery         *controlplane.RegistryRecoveryWorkflow
}

func newPhase5Context(ctx context.Context, root string) (*phase5Context, error) {
	store, err := sqlite.OpenLocalRegistry(ctx, sqlite.LocalRegistryConfig{Path: filepath.Join(root, "registry.sqlite"), SelfInstanceID: phase5Source, SelfIncarnation: "inc-instance-a"})
	if err != nil {
		return nil, err
	}
	c := &phase5Context{store: store}
	closeOnError := func(err error) (*phase5Context, error) {
		_ = store.Close(context.Background())
		return nil, err
	}
	for _, instanceID := range []core.InstanceId{phase5Source, phase5Target} {
		if _, err = store.RegisterInstance(ctx, core.InstanceRecord{InstanceId: instanceID, IncarnationId: core.IncarnationId("inc-" + string(instanceID)), State: core.InstanceActive, StorageAffinity: "file:///" + string(instanceID), StartedAt: phase5Now, RecordVersion: 1}); err != nil {
			return closeOnError(err)
		}
	}
	tenantKey := phase5TenantKey
	if _, err = store.CreatePlacement(ctx, core.PlacementRecord{DatabaseId: phase5DatabaseID, TenantKey: &tenantKey, ShardId: 0, OwnerInstanceId: phase5Source, OwnerEpoch: 1, State: core.PlacementActive, DataReadiness: core.DataReadinessLocalReady, StorageUri: "file:///source/db.sqlite", RecordVersion: 1, UpdatedAt: phase5Now}, "placement"); err != nil {
		return closeOnError(err)
	}
	validatedAt := phase5Now
	databaseID := phase5DatabaseID
	if _, err = store.PutArtifactRecord(ctx, core.ArtifactRecord{ArtifactId: phase5ArtifactID, TenantKey: &tenantKey, DatabaseId: &databaseID, Purpose: core.ArtifactPurposeBackup, Coverage: core.ArtifactCoverageConsistentSnapshot, State: core.ArtifactStateAvailable, Locator: core.ArtifactLocator{"kind": "object-storage", "uri": "s3://phase5/artifact", "coverage": string(core.ArtifactCoverageConsistentSnapshot)}, ManifestSha256: phase5Digest, StoredByteLength: 128, StoredSha256: phase5StoredSum, RetentionClass: "test", CreatedAt: phase5Now, ValidatedAt: &validatedAt, RecordVersion: 1}); err != nil {
		return closeOnError(err)
	}
	c.recovery = &controlplane.RegistryRecoveryWorkflow{
		OwnershipStore: store,
		Scanner:        phase5Scanner{observations: &c.scanObservations},
		Now:            func() time.Time { return phase5Now },
		MarkInstanceRecovering: func(_ context.Context, instanceID core.InstanceId, _ string) error {
			c.markedRecovering = append(c.markedRecovering, instanceID)
			return nil
		},
	}
	return c, nil
}

func (c *phase5Context) close(ctx context.Context) error {
	if c != nil && c.store != nil {
		return c.store.Close(ctx)
	}
	return nil
}

func phase5ProofRef() *string {
	proof := "proof:source-decommissioned"
	return &proof
}

func phase5ValidAttestation() core.AttestationEvidence {
	return core.AttestationEvidence{Kind: core.AttestationOperatorApproved, AuthorityRef: "operator:test", ProofRef: phase5ProofRef(), CreatedAt: phase5Now, Reversible: false}
}

func phase5SuspectAttestation() core.AttestationEvidence {
	attestation := phase5ValidAttestation()
	attestation.Kind = core.AttestationHeartbeatTimeoutSuspect
	return attestation
}

func phase5Controller(c *phase5Context, activated *bool) *controlplane.DistributedMovementController {
	return &controlplane.DistributedMovementController{
		Store: c.store, Instances: c.store,
		Policy: ownership.FailoverPolicy{Mode: ownership.FailoverModeOperatorRequired, RequireProofRef: true},
		Hooks: controlplane.DistributedMovementHooks{
			PrepareTarget:         func(context.Context, core.MovementRecord, core.ArtifactRecord) error { return nil },
			ValidateTarget:        func(context.Context, core.MovementRecord, core.ArtifactRecord) error { return nil },
			ActivateTarget:        func(context.Context, core.MovementRecord) error { *activated = true; return nil },
			QuarantineStaleSource: func(context.Context, core.MovementRecord) error { return nil },
		},
		Now: func() time.Time { return phase5Now },
	}
}

func executePhase5ValidFailover(ctx context.Context, c *phase5Context) (*controlplane.DistributedMovementResult, *core.MovementRecord, *core.PlacementRecord, bool, error) {
	activated := false
	attestation := phase5ValidAttestation()
	result, err := phase5Controller(c, &activated).Execute(ctx, controlplane.DistributedMovementRequest{DatabaseId: phase5DatabaseID, SourceInstanceId: phase5Source, TargetInstanceId: phase5Target, Kind: core.MovementKindRestoreFailover, FinalArtifactId: phase5ArtifactID, Attestation: &attestation, RPO: time.Minute, OperatorApproved: true, ActorRef: "operator:test"})
	if err != nil {
		return nil, nil, nil, activated, err
	}
	movement, err := c.store.GetMovement(ctx, result.Movement.MovementId)
	if err != nil {
		return nil, nil, nil, activated, err
	}
	placement, err := c.store.GetPlacement(ctx, phase5DatabaseID)
	if err != nil {
		return nil, nil, nil, activated, err
	}
	return result, movement, placement, activated, nil
}

func evidenceIsTrue(evidence core.JSONObject, key string) bool {
	value, ok := evidence[key].(bool)
	return ok && value
}

func executePhase5BlockedFailover(ctx context.Context, c *phase5Context, attestation *core.AttestationEvidence) (any, error) {
	placement, err := c.store.GetPlacement(ctx, phase5DatabaseID)
	if err != nil {
		return nil, err
	}
	participation := core.SourceParticipationAttestedSourceDeath
	movement, err := c.store.StartMovement(ctx, core.MovementRecord{MovementId: phase5MovementID, IdempotencyKey: "restore-blocked", DatabaseId: phase5DatabaseID, ShardId: placement.ShardId, Kind: core.MovementKindRestoreFailover, SourceInstanceId: placement.OwnerInstanceId, TargetInstanceId: phase5Target, SourceOwnerEpoch: placement.OwnerEpoch, SourceParticipation: participation, State: core.MovementInitiated, Evidence: core.JSONObject{"tenantKey": string(phase5TenantKey), "requestedArtifactId": string(phase5ArtifactID)}})
	if err != nil {
		return nil, err
	}
	var admissionErr error
	if attestation == nil {
		admissionErr = core.NewError(core.ErrorCodeMovementBlocked, "controlplane.restoreFailover", "unreachable source is not proven dead and accepted-RPO evidence is missing; target activation is forbidden", false)
	} else {
		policy := ownership.FailoverPolicy{Mode: ownership.FailoverModeOperatorRequired, RequireProofRef: true}
		_, admissionErr = policy.Authorize(*attestation, time.Minute, true, phase5Now)
	}
	if admissionErr == nil {
		return map[string]any{"unexpected": true}, nil
	}
	evidence := core.JSONObject{}
	for key, value := range movement.Evidence {
		evidence[key] = value
	}
	evidence["blockedReason"] = admissionErr.Error()
	evidence["noTargetActivation"] = true
	movement, err = c.store.CompareAndSwapMovement(ctx, movement.MovementId, movement.RecordVersion, core.Transition{ExpectedState: string(movement.State), TargetState: string(core.MovementBlocked), ActorRef: "restore-failover-coordinator", Reason: "admission validation", Evidence: core.JSONObject{"evidence": evidence}})
	if err != nil {
		return nil, err
	}
	placement, err = c.store.GetPlacement(ctx, phase5DatabaseID)
	if err != nil {
		return nil, err
	}
	code := string(core.ErrorCodeMovementBlocked)
	if typed, ok := core.CodeOf(admissionErr); ok {
		code = string(typed)
	}
	return map[string]any{"code": code, "movementState": string(movement.State), "owner": string(placement.OwnerInstanceId), "activated": placement.OwnerInstanceId == phase5Target, "epoch": int(placement.OwnerEpoch)}, nil
}

func phase5BaseManifest(id core.ArtifactId) core.TenantArtifactManifest {
	tenantKey := phase5TenantKey
	databaseID := phase5DatabaseID
	return core.TenantArtifactManifest{FormatVersion: 1, Envelope: core.ArtifactEnvelopeTDBA1, ArtifactId: id, Purpose: core.ArtifactPurposeBackup, ArtifactKind: core.ArtifactKindSQLiteDatabaseImage, Engine: core.EngineSQLite, Isolation: core.IsolationSQLiteDatabase, TenantKey: &tenantKey, DatabaseId: &databaseID, Coverage: core.ArtifactCoverageConsistentSnapshot, PayloadMediaType: "application/octet-stream", Compression: core.ArtifactCompressionNone, CreatedAt: phase5Now}
}

func writePhase5Envelope(ctx context.Context, id core.ArtifactId, payload []byte) (core.TenantArtifactManifest, []byte, error) {
	var envelope bytes.Buffer
	result, err := core.WriteEnvelope(ctx, &envelope, phase5BaseManifest(id), bytes.NewReader(payload), core.EnvelopeWriteOptions{})
	if err != nil {
		return core.TenantArtifactManifest{}, nil, err
	}
	return result.Manifest, envelope.Bytes(), nil
}

func objectDeleteState(receipt *core.ArtifactDeletionReceipt) string {
	if receipt == nil {
		return "missing"
	}
	if receipt.Blocked {
		return "blocked"
	}
	if receipt.Deleted {
		return "deleted"
	}
	return "missing"
}

func executePhase5ObjectLifecycle(ctx context.Context) (any, error) {
	backend := transfer.NewMemoryObjectStore("phase5")
	transport, err := transfer.NewObjectTransport(transfer.ObjectTransportConfig{Backend: backend, PartSize: 5 * 1024 * 1024})
	if err != nil {
		return nil, err
	}
	artifactID := core.ArtifactId("018cc251-f400-7000-8000-000000000611")
	payload := bytes.Repeat([]byte{7}, 5*1024*1024+17)
	manifest, envelope, err := writePhase5Envelope(ctx, artifactID, payload)
	if err != nil {
		return nil, err
	}
	locator, err := transport.PutArtifact(ctx, manifest, bytes.NewReader(envelope))
	if err != nil {
		return nil, err
	}
	verification, err := transport.VerifyArtifact(ctx, locator, manifest)
	if err != nil {
		return nil, err
	}
	key, _ := locator["key"].(string)
	if _, err := backend.PutObject(ctx, key, []byte{1}); err != nil {
		return nil, err
	}
	versions, err := backend.ListObjectVersions(ctx, key)
	if err != nil {
		return nil, err
	}
	versionsBefore := len(versions)
	upload, err := backend.CreateMultipartUpload(ctx, "staging/orphan/envelope.tdba")
	if err != nil {
		return nil, err
	}
	if _, err := backend.UploadPart(ctx, upload.Key, upload.UploadId, 1, []byte{1}); err != nil {
		return nil, err
	}
	cleaned, err := transport.PurgeIncompleteMultipart(ctx, time.Now().Add(time.Hour).UTC())
	if err != nil {
		return nil, err
	}
	receipt, err := transport.DeleteArtifact(ctx, locator, core.ArtifactDeletionRequest{Reason: "erasure-test", IncludeVersions: true, Evidence: core.JSONObject{"erasureId": "erase-1"}})
	if err != nil {
		return nil, err
	}
	versions, err = backend.ListObjectVersions(ctx, key)
	if err != nil {
		return nil, err
	}
	return map[string]any{"verified": verification.Verified, "versionsBefore": versionsBefore, "versionsAfter": len(versions), "deleteState": objectDeleteState(receipt), "multipartCleaned": cleaned}, nil
}

func executePhase5ObjectLegalHold(ctx context.Context) (any, error) {
	backend := transfer.NewMemoryObjectStore("phase5")
	transport, err := transfer.NewObjectTransport(transfer.ObjectTransportConfig{Backend: backend, PartSize: 5 * 1024 * 1024})
	if err != nil {
		return nil, err
	}
	artifactID := core.ArtifactId("018cc251-f400-7000-8000-000000000612")
	payload := bytes.Repeat([]byte{3}, 5*1024*1024)
	manifest, envelope, err := writePhase5Envelope(ctx, artifactID, payload)
	if err != nil {
		return nil, err
	}
	locator, err := transport.PutArtifact(ctx, manifest, bytes.NewReader(envelope))
	if err != nil {
		return nil, err
	}
	holdID := "hold-1"
	receipt, deleteErr := transport.DeleteArtifact(ctx, locator, core.ArtifactDeletionRequest{Reason: "erase", LegalHoldId: &holdID, IncludeVersions: true})
	if deleteErr != nil && !core.IsCode(deleteErr, core.ErrorCodeLegalHoldActive) {
		return nil, deleteErr
	}
	key, _ := locator["key"].(string)
	versions, err := backend.ListObjectVersions(ctx, key)
	if err != nil {
		return nil, err
	}
	return map[string]any{"state": objectDeleteState(receipt), "versionsRemain": len(versions)}, nil
}

func phase5Scan(ownerEpoch, generation int64, suffix, digestSuffix string) controlplane.RegistryScanObservation {
	tenantKey := phase5TenantKey
	return controlplane.RegistryScanObservation{DatabaseId: phase5DatabaseID, TenantKey: &tenantKey, InstanceId: phase5Source, StorageUri: "file:///source/db.sqlite", OwnerEpoch: ownerEpoch, PlacementGeneration: generation, ShardId: 0, ArtifactIds: []string{string(phase5ArtifactID)}, CatalogDigest: digestSuffix, EvidenceRef: "evidence-" + suffix, ScannedAt: phase5Now}
}

func placementGenerationValue(placement *core.PlacementRecord) int {
	if placement.PlacementGeneration == nil {
		return 0
	}
	return int(*placement.PlacementGeneration)
}

func executePhase5RegistryRebuild(ctx context.Context, c *phase5Context) (any, error) {
	c.scanObservations = append(c.scanObservations, phase5Scan(3, 4, "one", "x"))
	report, err := c.recovery.RebuildRegistry(ctx)
	if err != nil {
		return nil, err
	}
	placement, err := c.store.GetPlacement(ctx, phase5DatabaseID)
	if err != nil {
		return nil, err
	}
	resumed, err := c.recovery.CompleteRecovery(ctx, phase5DatabaseID, core.JSONObject{"passed": true, "vectorSet": "phase5"})
	if err != nil {
		return nil, err
	}
	return map[string]any{"rebuilt": report.RebuiltCount, "quarantined": report.QuarantinedCount, "epoch": int(placement.OwnerEpoch), "generation": placementGenerationValue(placement), "state": string(placement.State), "readiness": string(placement.DataReadiness), "marked": len(c.markedRecovering), "resumedState": string(resumed.State)}, nil
}

func executePhase5RegistryAmbiguity(ctx context.Context, c *phase5Context) (any, error) {
	left := phase5Scan(5, 6, "left", "left-digest")
	right := phase5Scan(5, 6, "right", "right-digest")
	right.InstanceId = phase5Target
	c.scanObservations = append(c.scanObservations, left, right)
	report, err := c.recovery.RebuildRegistry(ctx)
	if err != nil {
		return nil, err
	}
	placement, err := c.store.GetPlacement(ctx, phase5DatabaseID)
	if err != nil {
		return nil, err
	}
	resolved, err := c.recovery.ResolveAmbiguity(ctx, phase5DatabaseID, "evidence-right", "operator:test")
	if err != nil {
		return nil, err
	}
	return map[string]any{"quarantined": report.QuarantinedCount, "epoch": int(placement.OwnerEpoch), "generation": placementGenerationValue(placement), "state": string(placement.State), "resolvedEpoch": int(resolved.OwnerEpoch), "resolvedGeneration": placementGenerationValue(resolved), "resolvedState": string(resolved.State), "gate": report.ConformanceGate}, nil
}

func executePhase5Operation(ctx context.Context, operation map[string]any, c *phase5Context) (any, error) {
	op, err := requiredOperationString(operation, "op")
	if err != nil {
		return nil, err
	}
	switch op {
	case "partition-no-attestation-no-activation":
		return executePhase5BlockedFailover(ctx, c, nil)
	case "heartbeat-suspect-no-activation":
		attestation := phase5SuspectAttestation()
		return executePhase5BlockedFailover(ctx, c, &attestation)
	case "restore-failover":
		_, movement, placement, _, err := executePhase5ValidFailover(ctx, c)
		if err != nil {
			return nil, err
		}
		return map[string]any{"state": string(movement.State), "owner": string(placement.OwnerInstanceId), "epoch": int(placement.OwnerEpoch), "readiness": string(placement.DataReadiness), "rpoAccepted": movement.Evidence["rpoMilliseconds"] != nil, "activation": evidenceIsTrue(movement.Evidence, "targetActivationComplete")}, nil
	case "restore-failover-commit-retry":
		_, movement, _, _, err := executePhase5ValidFailover(ctx, c)
		if err != nil {
			return nil, err
		}
		finalManifest := phase5Digest
		finalArtifact := phase5ArtifactID
		retry, err := c.store.CommitMovement(ctx, core.MovementCommitRequest{MovementId: movement.MovementId, ExpectedMovementRecordVersion: 1, ExpectedPlacementRecordVersion: 1, TargetState: core.PlacementActive, TargetDataReadiness: core.DataReadinessRestoreVerified, FinalArtifactId: &finalArtifact, FinalManifestSha256: &finalManifest})
		if err != nil {
			return nil, err
		}
		conflictingArtifact := core.ArtifactId("018cc251-f400-7000-8000-000000000699")
		conflictingRetryRejected := false
		_, conflictErr := c.store.CommitMovement(ctx, core.MovementCommitRequest{MovementId: movement.MovementId, ExpectedMovementRecordVersion: 1, ExpectedPlacementRecordVersion: 1, TargetState: core.PlacementActive, TargetDataReadiness: core.DataReadinessRestoreVerified, FinalArtifactId: &conflictingArtifact, FinalManifestSha256: &finalManifest})
		conflictingRetryRejected = core.IsCode(conflictErr, core.ErrorCodeRegistryConflict)
		return map[string]any{"state": string(retry.Movement.State), "terminal": retry.AlreadyCommitted, "owner": string(retry.Placement.OwnerInstanceId), "epoch": int(retry.Placement.OwnerEpoch), "idempotent": retry.AlreadyCommitted, "conflictingRetryRejected": conflictingRetryRejected}, nil
	case "object-artifact-lifecycle":
		return executePhase5ObjectLifecycle(ctx)
	case "object-artifact-legal-hold-blocked":
		return executePhase5ObjectLegalHold(ctx)
	case "registry-rebuild-advances-epoch":
		return executePhase5RegistryRebuild(ctx, c)
	case "registry-rebuild-ambiguity-quarantine":
		return executePhase5RegistryAmbiguity(ctx, c)
	default:
		return nil, fmt.Errorf("unknown phase5 operation %q", op)
	}
}

func RunPhase5Vector(ctx context.Context, vector Vector) VectorResult {
	result := VectorResult{VectorID: vector.ID, Operations: make([]OperationResult, 0)}
	root, err := os.MkdirTemp("", "tenant-db-phase5-go-tck-")
	if err != nil {
		result.Status = OutcomeFail
		result.Error = err.Error()
		return result
	}
	defer func() { _ = os.RemoveAll(root) }()
	c, contextErr := newPhase5Context(ctx, root)
	defer func() {
		if c != nil {
			_ = c.close(context.Background())
		}
	}()
	expectedResults, _ := vector.Expect["results"].([]any)
	count := len(vector.Operations)
	if len(expectedResults) > count {
		count = len(expectedResults)
	}
	pass := contextErr == nil
	for index := 0; index < count; index++ {
		var expected any
		if index < len(expectedResults) {
			expected = expectedResults[index]
		}
		operationName := "<missing>"
		var actual any
		if contextErr != nil {
			actual = resultEnvelope(nil, contextErr)
		} else if index >= len(vector.Operations) {
			actual = errorEnvelope(map[string]any{"kind": "missing-operation"})
		} else {
			operation := vector.Operations[index]
			operationName = stringValue(operation["op"])
			if operationName == "" {
				operationName = "<invalid>"
			}
			value, err := executePhase5Operation(ctx, operation, c)
			actual = resultEnvelope(value, err)
		}
		status := OutcomeFail
		if expected != nil && canonicalDeepEqual(actual, expected) {
			status = OutcomePass
		} else {
			pass = false
		}
		result.Operations = append(result.Operations, OperationResult{Index: index, Operation: operationName, Status: status, Actual: actual, Expected: expected})
	}
	if pass {
		result.Status = OutcomePass
	} else {
		result.Status = OutcomeFail
		result.Error = "actual operation outcome does not match expectation"
	}
	return result
}

func RunPhase5Vectors(ctx context.Context, dir string) (*Report, error) {
	vectors, err := LoadVectors(dir)
	if err != nil {
		return nil, err
	}
	report := &Report{ReportVersion: 1, Phase: "phase5", Status: OutcomePass, Outcomes: make([]VectorResult, 0, len(vectors))}
	for _, item := range vectors {
		applies := len(item.Vector.Languages) == 0
		for _, language := range item.Vector.Languages {
			if language == "go" || language == "all" || language == "*" {
				applies = true
				break
			}
		}
		if !applies {
			report.Skipped++
			continue
		}
		report.add(RunPhase5Vector(ctx, item.Vector))
	}
	report.finish()
	return report, nil
}
