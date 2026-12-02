package core

import (
	"context"
	"io"
	"testing"
)

func TestPortSupportingTypesValidateEnums(t *testing.T) {
	for name, err := range map[string]error{
		"attestation":   AttestationKind("heartbeat-timeout-suspect").Validate(),
		"checkpoint":    CheckpointModeTruncate.Validate(),
		"key state":     KeyStateActive.Validate(),
		"audit outcome": AuditOutcomeDenied.Validate(),
		"audit privacy": AuditPrivacyControlPlaneConfidential.Validate(),
	} {
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	if err := AttestationKind("heartbeat-timeout").Validate(); err == nil {
		t.Fatal("invalid attestation kind accepted")
	}
	if err := CheckpointMode("blocking").Validate(); err == nil {
		t.Fatal("invalid checkpoint mode accepted")
	}
}

func TestTransitionCanonicalRoundTrip(t *testing.T) {
	transition := Transition{
		Kind: "tenant-state", ExpectedState: string(TenantActive), TargetState: string(TenantSuspended),
		Evidence: JSONObject{"approval": "approval/1"}, ActorRef: "actor/1", Reason: "operator request",
	}
	data, err := MarshalCanonical(transition)
	if err != nil {
		t.Fatal(err)
	}
	var out Transition
	if err := UnmarshalCanonical(data, &out); err != nil {
		t.Fatal(err)
	}
	if out.Kind != transition.Kind || out.TargetState != transition.TargetState || out.Evidence["approval"] != "approval/1" {
		t.Fatalf("transition mismatch: %#v", out)
	}
}

func TestContextFirstSPIShapesCompile(t *testing.T) {
	// Interface method expressions pin the context-first and stream-shaped
	// portions of the Phase 0 SPI without requiring implementations.
	var _ func(TenantDirectory, context.Context, TenantId) (*TenantRecord, error) = TenantDirectory.GetTenantByID
	var _ func(OwnershipStore, context.Context, DatabaseId) (*PlacementRecord, error) = OwnershipStore.GetPlacement
	var _ func(PlacementResolver, context.Context, TenantId) (*ResolvedTenant, error) = PlacementResolver.ResolveTenant
	var _ func(Router, context.Context, TenantContext, RequestMeta) (*RoutingDecision, error) = Router.RouteRequest
	var _ func(ForwardingAdapter, context.Context, ForwardingRequest) (*ForwardingResponse, error) = ForwardingAdapter.ForwardOnce
	var _ func(TransferTransport, context.Context, ArtifactLocator) (*TenantArtifactManifest, io.ReadCloser, error) = TransferTransport.GetArtifact
	var _ func(StorageAdapter, context.Context, DatabaseId, uint32) (*SafePath, error) = StorageAdapter.ResolveDatabasePath
	var _ func(StorageFence, context.Context, StorageFenceScope) (*StorageFenceLease, error) = StorageFence.AcquireFence
	var _ func(ReplicationAdapter, context.Context, DatabaseId, WriteFence) (*ReplicaBarrierReport, error) = ReplicationAdapter.WaitForReplicaBarrier
	var _ func(KeyProvider, context.Context, string, []byte) ([]byte, error) = KeyProvider.WrapDataKey
	var _ func(AuditSink, context.Context, AuditEvent) error = AuditSink.AppendAuditEvent
	var _ func(ReconcilerAdapter, context.Context, TargetRef, DesiredSchemaRef, ReconcileOptions) (*ReconcileReport, error) = ReconcilerAdapter.ReconcileTarget
	var _ func(ReconciliationExecutor, context.Context, TargetRef, DesiredSchemaRef, ReconcileOptions) (*ReconcileReport, error) = ReconciliationExecutor.ExecuteReconciliation
	var _ func(DatabaseLifecyclePort, context.Context, DatabaseId, *MovementId) (*WriteFence, error) = DatabaseLifecyclePort.FreezeWrites
}
