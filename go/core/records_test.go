package core

import (
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

var (
	testTime      = time.Date(2026, 12, 2, 12, 0, 0, 123000000, time.UTC)
	testTenantKey = TenantKey("018f2f3a-7b1c-7d2e-8f4a-123456789abc")
	testOperation = OperationId("018f2f3a-7b1c-7d2e-8f4a-123456789abd")
	testArtifact  = ArtifactId("018f2f3a-7b1c-7d2e-8f4a-123456789abe")
	testMovement  = MovementId("018f2f3a-7b1c-7d2e-8f4a-123456789abf")
	testBatch     = BatchId("018f2f3a-7b1c-7d2e-8f4a-123456789ab0")
	testPlan      = PlanId("018f2f3a-7b1c-7d2e-8f4a-123456789ab1")
	testErasure   = ErasureId("018f2f3a-7b1c-7d2e-8f4a-123456789ab2")
	testGrant     = GrantId("018f2f3a-7b1c-7d2e-8f4a-123456789ab3")
	testFence     = FenceId("018f2f3a-7b1c-7d2e-8f4a-123456789ab4")
	testDatabase  = DatabaseId("dbt-0123456789abcdef0123456789abcdef")
	testSHA256    = strings.Repeat("0123456789abcdef", 4)
)

func ptr[T any](v T) *T { return &v }

func canonicalRoundTrip[T any](t *testing.T, in T) {
	t.Helper()
	data, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("marshal %T: %v", in, err)
	}
	canonical, err := CanonicalizeJSON(data)
	if err != nil {
		t.Fatalf("marshal %T did not produce valid JSON: %v", in, err)
	}
	if string(data) != string(canonical) {
		t.Fatalf("marshal %T is not canonical\n got: %s\nwant: %s", in, data, canonical)
	}
	out := new(T)
	if err := json.Unmarshal(data, out); err != nil {
		t.Fatalf("unmarshal %T: %v\njson: %s", in, err, data)
	}
	data2, err := json.Marshal(*out)
	if err != nil {
		t.Fatalf("remarshal %T: %v", in, err)
	}
	if string(data) != string(data2) {
		t.Fatalf("round trip %T mismatch\nfirst:  %s\nsecond: %s", in, data, data2)
	}
}

func TestTenantRecordCanonicalRoundTripAndValidation(t *testing.T) {
	tenantID := TenantId("Tenant_123")
	shard := uint32(520)
	namespace := "default"
	record := TenantRecord{
		TenantId: &tenantID, TenantKey: testTenantKey, Isolation: IsolationSQLiteDatabase, State: TenantActive,
		NamespaceId: &namespace, DatabaseId: &testDatabase, ShardId: &shard, LifecycleGeneration: 1,
		CreatedAt: testTime, UpdatedAt: testTime, RecordVersion: 2,
	}
	canonicalRoundTrip(t, record)
	data, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	for _, fragment := range []string{`"tenantId":"Tenant_123"`, `"databaseId":"dbt-0123456789abcdef0123456789abcdef"`, `"lifecycleGeneration":"1"`, `"recordVersion":"2"`} {
		if !strings.Contains(string(data), fragment) {
			t.Fatalf("tenant JSON missing %s: %s", fragment, data)
		}
	}

	erasedTombstone := record
	erasedTombstone.State = TenantErased
	erasedTombstone.TenantId = nil
	canonicalRoundTrip(t, erasedTombstone)

	bad := record
	bad.TenantId = nil
	if _, err := json.Marshal(bad); err == nil {
		t.Fatal("active tenant without tenantId was accepted")
	}
	bad = record
	oversizedShard := uint32(MaxVirtualShardCount)
	bad.ShardId = &oversizedShard
	if _, err := json.Marshal(bad); err == nil {
		t.Fatal("tenant with shardId 4096 was accepted")
	}
	bad = record
	genericDatabaseId := DatabaseId("abc-def")
	bad.DatabaseId = &genericDatabaseId
	if _, err := json.Marshal(bad); err == nil {
		t.Fatal("sqlite-database tenant with generic non-dbt databaseId was accepted")
	}
	bad = record
	bad.Isolation = IsolationSQLiteQuery
	if _, err := json.Marshal(bad); err == nil {
		t.Fatal("sqlite-query tenant carrying databaseId was accepted")
	}
}

func TestLifecycleRetentionAndLegalHoldRoundTrips(t *testing.T) {
	op := LifecycleOperationRecord{
		OperationId: testOperation, IdempotencyKey: "provision-1", TenantKey: testTenantKey,
		Kind: LifecycleOperationProvision, State: LifecycleOperationCompleted, ActorRef: "actor/1", Reason: "initial provisioning",
		CreatedAt: testTime, UpdatedAt: testTime, CompletedAt: ptr(testTime), RecordVersion: 3,
		ArtifactIds: []ArtifactId{testArtifact}, Checkpoint: JSONObject{"step": "publish"},
	}
	canonicalRoundTrip(t, op)

	policy := RetentionPolicy{
		RetentionClass: "production", MovementArtifactRetention: 24 * time.Hour, QuarantineRetention: 7 * 24 * time.Hour,
		BackupRetention: 30 * 24 * time.Hour, ArchiveRetention: 400 * 24 * time.Hour, ExportRetention: 24 * time.Hour,
		DownloadGrantTtl: time.Hour, PrivacyTombstoneRetention: 60 * 24 * time.Hour,
		RequireExplicitProductionReview: true, RecordVersion: 1,
	}
	canonicalRoundTrip(t, policy)
	data, _ := json.Marshal(policy)
	if !strings.Contains(string(data), `"movementArtifactRetention":"86400000000000"`) {
		t.Fatalf("duration was not encoded as nanosecond decimal string: %s", data)
	}

	hold := LegalHold{
		LegalHoldId: "hold-1", TenantKey: &testTenantKey, Scope: "tenant", AuthorityRef: "authority/1",
		Reason: "investigation", CreatedAt: testTime, ExpiresAt: testTime.Add(24 * time.Hour), State: LegalHoldActive, RecordVersion: 1,
	}
	canonicalRoundTrip(t, hold)
}

func manifestFixture() TenantArtifactManifest {
	return TenantArtifactManifest{
		FormatVersion: 1, Envelope: ArtifactEnvelopeTDBA1, ArtifactId: testArtifact, Purpose: ArtifactPurposeExport,
		ArtifactKind: ArtifactKindSQLiteLogicalExport, Engine: EngineSQLite, Isolation: IsolationSQLiteDatabase,
		TenantKey: &testTenantKey, DatabaseId: &testDatabase, Coverage: ArtifactCoverageExportSnapshot,
		PayloadMediaType: "application/vnd.tenant-db.tdbtar1", Compression: ArtifactCompressionNone,
		PayloadByteLength: 5, PayloadSha256: ptr(testSHA256), StoredByteLength: 100, StoredSha256: testSHA256, CreatedAt: testTime,
	}
}

func TestArtifactManifestEncryptionAndCatalogRoundTrips(t *testing.T) {
	manifest := manifestFixture()
	canonicalRoundTrip(t, manifest)

	encryption := ArtifactEncryption{
		Algorithm: ArtifactEncryptionAlgorithmAES256GCM, KeyId: "kek/1",
		WrappedDataKey: base64.RawURLEncoding.EncodeToString([]byte("wrapped-key")),
		Nonce:          base64.RawURLEncoding.EncodeToString([]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11}),
		AADProfile:     ArtifactAADProfileTDBA1v1,
	}
	canonicalRoundTrip(t, encryption)

	encrypted := manifest
	encrypted.Encryption = &encryption
	encrypted.PayloadSha256 = nil
	canonicalRoundTrip(t, encrypted)
	encrypted.PayloadSha256 = ptr(testSHA256)
	if _, err := json.Marshal(encrypted); err == nil {
		t.Fatal("encrypted manifest with cleartext payloadSha256 was accepted")
	}

	artifact := ArtifactRecord{
		ArtifactId: testArtifact, TenantKey: &testTenantKey, DatabaseId: &testDatabase, Purpose: ArtifactPurposeExport,
		State: ArtifactStateAvailable, Locator: ArtifactLocator{"scheme": "memory", "key": "artifacts/random"},
		ManifestSha256: testSHA256, RetentionClass: "production", CreatedAt: testTime, RecordVersion: 1,
	}
	canonicalRoundTrip(t, artifact)
}

func TestDownloadGrantAndPrivacyRecordsRoundTrip(t *testing.T) {
	grant := DownloadGrant{
		GrantId: testGrant, ExportId: testArtifact, TenantKey: testTenantKey, State: DownloadGrantActive,
		RequesterRef: "subject/pseudonym", Delivery: DownloadGrantDeliveryApplicationMediated, ExpiresAt: testTime.Add(time.Hour),
		MaxDownloads: ptr(2), DownloadCount: 1, CreatedAt: testTime, LastDownloadedAt: ptr(testTime), RecordVersion: 1,
	}
	canonicalRoundTrip(t, grant)

	inventory := TenantDataInventory{
		InventoryVersion: "inventory/v1",
		Tables: []TenantDataInventoryTable{{
			Table: "documents", TenantKeyColumn: "tenant_id", Ownership: InventoryOwnershipTenant,
			IncludeInTenantExport: true, ExportOrder: 1, EraseOrder: 2, ForeignKeys: []JSONObject{}, PIIColumns: []string{"email_hash"},
		}},
		ExternalObjectRefs: []JSONObject{{"kind": "application-owned"}},
	}
	canonicalRoundTrip(t, inventory)

	erasure := ErasureRecord{
		ErasureId: testErasure, TenantKey: &testTenantKey, Scope: ErasureScopeTenant, State: ErasurePropagating,
		RequestedAt: testTime, DueAt: testTime.Add(72 * time.Hour),
		CopyPropagation: JSONObject{
			string(CopyClassPrimary):        map[string]any{"state": string(CopyPropagationCompleted)},
			string(CopyClassBackupArtifact): map[string]any{"state": string(CopyPropagationPending)},
		},
		SuppressionRequiredUntil: testTime.Add(365 * 24 * time.Hour), RecordVersion: 1,
	}
	canonicalRoundTrip(t, erasure)
}

func TestOptionalEmptyArraysAndObjectsRoundTrip(t *testing.T) {
	op := LifecycleOperationRecord{
		OperationId: testOperation, IdempotencyKey: "provision-1", TenantKey: testTenantKey,
		Kind: LifecycleOperationProvision, State: LifecycleOperationCompleted, ActorRef: "actor/1", Reason: "initial provisioning",
		CreatedAt: testTime, UpdatedAt: testTime, RecordVersion: 3,
		ArtifactIds: []ArtifactId{}, Checkpoint: JSONObject{},
	}
	data, err := json.Marshal(op)
	if err != nil {
		t.Fatal(err)
	}
	for _, fragment := range []string{`"artifactIds":[]`, `"checkpoint":{}`} {
		if !strings.Contains(string(data), fragment) {
			t.Fatalf("explicit empty optional value missing %s: %s", fragment, data)
		}
	}
	var decoded LifecycleOperationRecord
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatal(err)
	}
	roundTrip, err := json.Marshal(decoded)
	if err != nil {
		t.Fatal(err)
	}
	if string(roundTrip) != string(data) {
		t.Fatalf("empty optional values did not round-trip\nfirst:  %s\nsecond: %s", data, roundTrip)
	}

	inventory := TenantDataInventory{
		InventoryVersion: "inventory/v1",
		Tables: []TenantDataInventoryTable{{
			Table: "documents", TenantKeyColumn: "tenant_id", Ownership: InventoryOwnershipTenant,
			IncludeInTenantExport: true, ForeignKeys: []JSONObject{}, PIIColumns: []string{},
		}},
		ExternalObjectRefs: []JSONObject{},
	}
	data, err = json.Marshal(inventory)
	if err != nil {
		t.Fatal(err)
	}
	for _, fragment := range []string{`"piiColumns":[]`, `"externalObjectRefs":[]`} {
		if !strings.Contains(string(data), fragment) {
			t.Fatalf("explicit empty inventory value missing %s: %s", fragment, data)
		}
	}
}

func TestErasureCopyPropagationValidation(t *testing.T) {
	valid := ErasureRecord{
		ErasureId: testErasure, TenantKey: &testTenantKey, Scope: ErasureScopeTenant, State: ErasurePropagating,
		RequestedAt: testTime, DueAt: testTime.Add(72 * time.Hour),
		CopyPropagation: JSONObject{
			string(CopyClassPrimary): map[string]any{"state": string(CopyPropagationCompleted), "updatedAt": mustCanonicalTimestamp(testTime)},
			string(CopyClassBackupArtifact): map[string]any{
				"state": string(CopyPropagationRetentionException), "evidenceRef": "retention/legal-hold-1", "retentionExceptionExpiresAt": mustCanonicalTimestamp(testTime.Add(time.Hour)),
			},
		},
		SuppressionRequiredUntil: testTime.Add(365 * 24 * time.Hour), RecordVersion: 1,
	}
	canonicalRoundTrip(t, valid)

	for name, mutate := range map[string]func(*ErasureRecord){
		"unknown copy class": func(r *ErasureRecord) {
			r.CopyPropagation = JSONObject{"unknown": map[string]any{"state": "completed"}}
		},
		"non-object entry": func(r *ErasureRecord) { r.CopyPropagation = JSONObject{string(CopyClassPrimary): nil} },
		"missing state":    func(r *ErasureRecord) { r.CopyPropagation = JSONObject{string(CopyClassPrimary): map[string]any{}} },
		"invalid state": func(r *ErasureRecord) {
			r.CopyPropagation = JSONObject{string(CopyClassPrimary): map[string]any{"state": "done"}}
		},
		"retention without evidence": func(r *ErasureRecord) {
			r.CopyPropagation = JSONObject{string(CopyClassPrimary): map[string]any{"state": "retention-exception", "retentionExceptionExpiresAt": mustCanonicalTimestamp(testTime)}}
		},
		"retention without expiry": func(r *ErasureRecord) {
			r.CopyPropagation = JSONObject{string(CopyClassPrimary): map[string]any{"state": "retention-exception", "evidenceRef": "evidence/1"}}
		},
	} {
		record := valid
		mutate(&record)
		if _, err := json.Marshal(record); err == nil {
			t.Fatalf("%s: invalid copyPropagation accepted", name)
		}
	}
}

func mustCanonicalTimestamp(value time.Time) string {
	formatted, err := FormatCanonicalTimestamp(value)
	if err != nil {
		panic(err)
	}
	return formatted
}

func TestPlacementInstanceAndMovementRecordsRoundTrip(t *testing.T) {
	namespace := PlacementNamespace{
		NamespaceId: "default", VirtualShardCount: 1024, QueryPhysicalShardGroupSize: 16,
		HashAlgorithm: PlacementHashSHA256First8BEModV, HashVersion: 1, State: PlacementNamespaceActive,
		CreatedAt: testTime, RecordVersion: 1,
	}
	canonicalRoundTrip(t, namespace)

	physical := PhysicalShardRecord{
		NamespaceId: "default", PhysicalShardIndex: 32, DatabaseId: "sq-32", FirstShardId: 512, ShardCount: 16,
		State: PhysicalShardActive, SchemaUnitId: "sqlite-shard/sq-32", CreatedAt: testTime, UpdatedAt: testTime, RecordVersion: 1,
	}
	canonicalRoundTrip(t, physical)

	instance := InstanceRecord{
		InstanceId: "instance-a", IncarnationId: "boot-1", State: InstanceActive, StorageAffinity: "node-a",
		CapacityWeight: ptr(1.25), Endpoint: ptr("https://internal.invalid"), StartedAt: testTime, RecordVersion: 1,
	}
	canonicalRoundTrip(t, instance)

	assignment := ShardAssignment{
		NamespaceId: "default", ShardId: 512, OwnerInstanceId: "instance-a", State: ShardAssignmentRedistributing,
		Generation: 7, TargetInstanceId: ptr(InstanceId("instance-b")), ActiveBatchId: &testBatch,
		UpdatedAt: testTime, RecordVersion: 4,
	}
	canonicalRoundTrip(t, assignment)

	badPhysical := physical
	badPhysical.FirstShardId = int(MaxVirtualShardCount)
	if _, err := json.Marshal(badPhysical); err == nil {
		t.Fatal("physical shard record with firstShardId 4096 was accepted")
	}
	badAssignment := assignment
	badAssignment.ShardId = int(MaxVirtualShardCount)
	if _, err := json.Marshal(badAssignment); err == nil {
		t.Fatal("shard assignment with shardId 4096 was accepted")
	}

	placement := PlacementRecord{
		DatabaseId: testDatabase, TenantKey: &testTenantKey, ShardId: 520, OwnerInstanceId: "instance-a", OwnerEpoch: 9,
		State: PlacementActive, DataReadiness: DataReadinessLocalReady, StorageUri: "file:///data/root", RecordVersion: 4, UpdatedAt: testTime,
	}
	canonicalRoundTrip(t, placement)
	badPlacement := placement
	badPlacement.ShardId = int(MaxVirtualShardCount)
	if _, err := json.Marshal(badPlacement); err == nil {
		t.Fatal("placement record with shardId 4096 was accepted")
	}
	data, _ := json.Marshal(placement)
	if !strings.Contains(string(data), `"ownerEpoch":"9"`) {
		t.Fatalf("ownerEpoch was not canonical int64 string: %s", data)
	}

	movement := MovementRecord{
		MovementId: testMovement, IdempotencyKey: "move-1", DatabaseId: testDatabase, ShardId: 520, BatchId: &testBatch,
		Kind: MovementKindOperatorMove, SourceInstanceId: "instance-a", TargetInstanceId: "instance-b", SourceOwnerEpoch: 9,
		SourceParticipation: SourceParticipationParticipatingSource, State: MovementSwitching,
		WriteFenceId: &testFence, FinalArtifactId: &testArtifact, BytesCopied: ptr(int64(1234567890123)),
		CreatedAt: testTime, UpdatedAt: testTime, RecordVersion: 11,
	}
	canonicalRoundTrip(t, movement)
	badMovement := movement
	badMovement.ShardId = int(MaxVirtualShardCount)
	if _, err := json.Marshal(badMovement); err == nil {
		t.Fatal("movement record with shardId 4096 was accepted")
	}
}

func TestRedistributionSchemaAndWriteFenceRoundTrip(t *testing.T) {
	plan := RedistributionPlan{
		PlanId: testPlan, NamespaceId: "default", State: RedistributionPlanExecuting,
		MembershipSnapshot: JSONObject{"instances": []any{"instance-a", "instance-b"}}, BatchIds: []BatchId{testBatch},
		Reason: "scale out", CreatedAt: testTime, UpdatedAt: testTime, RecordVersion: 1,
	}
	canonicalRoundTrip(t, plan)

	batch := ShardMovementBatch{
		BatchId: testBatch, PlanId: testPlan, FirstShardId: 512, ShardCount: 16,
		SourceInstanceId: "instance-a", TargetInstanceId: "instance-b", AssignmentGeneration: 7,
		State: ShardMovementBatchExecuting, Items: []ShardMovementBatchItem{{DatabaseId: testDatabase, MovementId: &testMovement, State: "switching", DirectProvisioned: false}},
		CreatedAt: testTime, UpdatedAt: testTime, RecordVersion: 2,
	}
	canonicalRoundTrip(t, batch)
	badBatch := batch
	badBatch.FirstShardId = int(MaxVirtualShardCount)
	if _, err := json.Marshal(badBatch); err == nil {
		t.Fatal("shard movement batch with firstShardId 4096 was accepted")
	}

	schemaFingerprint := SchemaFingerprint(testSHA256)
	unit := SchemaUnitRecord{
		SchemaUnitId: "sqlite-db/dbt-0123456789abcdef0123456789abcdef", Engine: EngineSQLite, Scope: SchemaUnitScopeSQLiteDatabase,
		DatabaseId: &testDatabase, TenantKey: &testTenantKey, TargetSchemaVersion: 12, AppliedSchemaVersion: ptr(int64(11)),
		MinimumToleratedSchemaVersion: 10, SchemaFingerprint: &schemaFingerprint, State: SchemaUnitReconciling,
		Attempts: 2, UpdatedAt: testTime, RecordVersion: 4,
	}
	canonicalRoundTrip(t, unit)

	fence := WriteFence{
		FenceId: testFence, DatabaseId: testDatabase, OwnerEpoch: 9, MovementId: &testMovement, FenceSequence: 44,
		Scope: WriteFenceScopeApplicationWritesAndTenantDBContent, State: WriteFenceActive, CreatedAt: testTime,
	}
	canonicalRoundTrip(t, fence)
}

func TestRecordStrictUnknownAndEnumRejection(t *testing.T) {
	tenantID := TenantId("Tenant_123")
	record := TenantRecord{
		TenantId: &tenantID, TenantKey: testTenantKey, Isolation: IsolationSQLiteDatabase, State: TenantActive,
		DatabaseId: &testDatabase, LifecycleGeneration: 1, CreatedAt: testTime, UpdatedAt: testTime, RecordVersion: 1,
	}
	data, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	var obj map[string]any
	if err := json.Unmarshal(data, &obj); err != nil {
		t.Fatal(err)
	}
	obj["unexpected"] = true
	unknown, _ := json.Marshal(obj)
	var out TenantRecord
	if err := json.Unmarshal(unknown, &out); err == nil || !strings.Contains(err.Error(), "unknown field") {
		t.Fatalf("expected unknown field rejection, got %v", err)
	}
	obj["state"] = "not-a-state"
	delete(obj, "unexpected")
	badEnum, _ := json.Marshal(obj)
	if err := json.Unmarshal(badEnum, &out); err == nil || !strings.Contains(err.Error(), "invalid tenant lifecycle state") {
		t.Fatalf("expected enum rejection, got %v", err)
	}
	obj["state"] = "active"
	obj["tenantKey"] = "not-a-uuid"
	badKey, _ := json.Marshal(obj)
	if err := json.Unmarshal(badKey, &out); err == nil {
		t.Fatal("expected invalid tenant key rejection")
	}
}
