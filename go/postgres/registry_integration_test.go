package postgres

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/jackc/pgx/v5"
)

func resetRegistryIntegrationSchema(t *testing.T) string {
	t.Helper()
	base := testPGURL(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	if _, err := conn.Exec(ctx, `DROP SCHEMA IF EXISTS tenantdb_registry CASCADE`); err != nil {
		t.Fatal(err)
	}
	return base
}

func openRegistryIntegrationStore(t *testing.T) *Registry {
	t.Helper()
	base := resetRegistryIntegrationSchema(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	store, err := OpenRegistry(ctx, RegistryConfig{URL: base})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	return store
}

func registryUUID[T ~string](t *testing.T) T {
	t.Helper()
	v, err := core.NewUUIDv7()
	if err != nil {
		t.Fatal(err)
	}
	return T(v)
}

func registerRegistryInstance(t *testing.T, ctx context.Context, s *Registry, id, affinity string) core.InstanceRecord {
	t.Helper()
	record, err := s.RegisterInstance(ctx, core.InstanceRecord{InstanceId: core.InstanceId(id), IncarnationId: registryUUID[core.IncarnationId](t), State: core.InstanceActive, StorageAffinity: affinity, StartedAt: time.Now().UTC().Truncate(time.Millisecond)})
	if err != nil {
		for e := err; e != nil; e = errors.Unwrap(e) {
			t.Logf("register error chain: %T %v", e, e)
		}
		t.Fatalf("register instance %s: %v", id, err)
	}
	return *record
}

func registryArtifact(t *testing.T, ctx context.Context, s *Registry, databaseID core.DatabaseId, purpose core.ArtifactPurpose, coverage core.ArtifactCoverage) core.ArtifactRecord {
	t.Helper()
	id := registryUUID[core.ArtifactId](t)
	digest := strings.Repeat("a", 64)
	record := core.ArtifactRecord{ArtifactId: id, DatabaseId: &databaseID, Purpose: purpose, Coverage: coverage, State: core.ArtifactStateAvailable, Locator: core.ArtifactLocator{"transport": "test", "artifactId": string(id)}, ManifestSha256: digest, StoredByteLength: 128, StoredSha256: strings.Repeat("b", 64), RetentionClass: "test"}
	if _, err := s.PutArtifactRecord(ctx, record); err != nil {
		t.Fatalf("put artifact: %v", err)
	}
	return record
}

func createActivePlacement(t *testing.T, ctx context.Context, s *Registry, databaseID core.DatabaseId, owner core.InstanceId) core.PlacementRecord {
	t.Helper()
	record := core.PlacementRecord{DatabaseId: databaseID, ShardId: 7, OwnerInstanceId: owner, OwnerEpoch: 1, State: core.PlacementActive, DataReadiness: core.DataReadinessLocalReady, StorageUri: "machine-local://data/" + string(databaseID)}
	out, err := s.CreatePlacement(ctx, record, "placement:"+string(databaseID))
	if err != nil {
		t.Fatalf("create placement: %v", err)
	}
	return *out
}

func TestPostgreSQLRegistryInstanceAndTenantDirectory(t *testing.T) {
	ctx := context.Background()
	store := openRegistryIntegrationStore(t)
	first := registerRegistryInstance(t, ctx, store, "instance-a", "file://"+t.TempDir())
	if first.RecordVersion != 1 {
		t.Fatalf("unexpected first instance version: %d", first.RecordVersion)
	}
	again, err := store.RegisterInstance(ctx, first)
	if err != nil {
		t.Fatal(err)
	}
	if again.RecordVersion != first.RecordVersion {
		t.Fatalf("same incarnation registration was not idempotent: %d vs %d", again.RecordVersion, first.RecordVersion)
	}
	if eligible, err := store.IsStorageCompatible(ctx, first.InstanceId, first.InstanceId); err != nil || !eligible {
		t.Fatalf("same storage compatibility = %v,%v", eligible, err)
	}

	tenantID := core.TenantId("tenant-registry-test")
	tenantKey := registryUUID[core.TenantKey](t)
	databaseID, dbErr := core.NewSQLiteDatabaseId()
	if dbErr != nil {
		t.Fatal(dbErr)
	}
	tenant, err := store.CreateTenant(ctx, core.TenantRecord{TenantKey: tenantKey, TenantId: &tenantID, DatabaseId: &databaseID, Isolation: core.IsolationSQLiteDatabase, State: core.TenantProvisioning}, "tenant-create-1")
	if err != nil {
		t.Fatalf("create tenant: %v", err)
	}
	idem, err := store.CreateTenant(ctx, core.TenantRecord{TenantKey: tenantKey, TenantId: &tenantID, DatabaseId: &databaseID, Isolation: core.IsolationSQLiteDatabase, State: core.TenantProvisioning}, "tenant-create-1")
	if err != nil {
		t.Fatalf("idempotent create tenant: %v", err)
	}
	if idem.RecordVersion != tenant.RecordVersion {
		t.Fatalf("idempotent tenant versions differ")
	}
	conflictKey := registryUUID[core.TenantKey](t)
	if _, err = store.CreateTenant(ctx, core.TenantRecord{TenantKey: conflictKey, TenantId: &tenantID, DatabaseId: &databaseID, Isolation: core.IsolationSQLiteDatabase, State: core.TenantProvisioning}, "tenant-create-2"); err == nil {
		t.Fatal("duplicate live tenantId was accepted")
	}
}

func prepareCommittedMovementFixture(t *testing.T, ctx context.Context, store *Registry, kind core.MovementKind) (core.MovementCommitRequest, core.ArtifactRecord) {
	t.Helper()
	registerRegistryInstance(t, ctx, store, "source-"+string(kind), "volume-x")
	registerRegistryInstance(t, ctx, store, "target-"+string(kind), "volume-x")
	databaseID, err := core.NewSQLiteDatabaseId()
	if err != nil {
		t.Fatal(err)
	}
	placement := createActivePlacement(t, ctx, store, databaseID, core.InstanceId("source-"+string(kind)))
	purpose := core.ArtifactPurposeMovementFinal
	coverage := core.ArtifactCoverageCompletePostFreeze
	if kind == core.MovementKindRestoreFailover {
		purpose, coverage = core.ArtifactPurposeBackup, core.ArtifactCoverageConsistentSnapshot
	}
	artifact := registryArtifact(t, ctx, store, databaseID, purpose, coverage)
	movementID := registryUUID[core.MovementId](t)
	movement := core.MovementRecord{MovementId: movementID, IdempotencyKey: "movement:" + string(movementID), DatabaseId: databaseID, ShardId: placement.ShardId, Kind: kind, SourceInstanceId: placement.OwnerInstanceId, TargetInstanceId: core.InstanceId("target-" + string(kind)), SourceOwnerEpoch: placement.OwnerEpoch, SourceParticipation: core.SourceParticipationParticipatingSource, State: core.MovementInitiated}
	if kind == core.MovementKindRestoreFailover {
		movement.SourceParticipation = core.SourceParticipationAttestedSourceDeath
	}
	started, err := store.StartMovement(ctx, movement)
	if err != nil {
		t.Fatalf("start movement: %v", err)
	}
	current := started
	var writeFence, schemaFreeze core.FenceId
	var placementVersion int64
	var fenceSequence *int64
	if kind != core.MovementKindRestoreFailover {
		writeFence, schemaFreeze = registryUUID[core.FenceId](t), registryUUID[core.FenceId](t)
		frozen, _, err := store.FreezeMovementSchema(ctx, movementID, current.RecordVersion, schemaFreeze)
		if err != nil {
			t.Fatalf("freeze schema: %v", err)
		}
		fenced, fencedPlacement, err := store.FenceMovement(ctx, movementID, frozen.RecordVersion, writeFence, schemaFreeze)
		if err != nil {
			t.Fatalf("fence movement: %v", err)
		}
		current, placementVersion, fenceSequence = fenced, fencedPlacement.RecordVersion, fencedPlacement.WriteFenceSequence
		artifact.Locator["metadata"] = map[string]any{"purpose": string(artifact.Purpose), "coverage": string(artifact.Coverage), "movementId": string(movementID), "writeFenceId": string(writeFence), "writeFenceSequence": *fenceSequence}
		artifact.RecordVersion = 2
		if _, err := store.PutArtifactRecord(ctx, artifact); err != nil {
			t.Fatalf("catalog post-fence artifact lineage: %v", err)
		}
	} else {
		placementNow, err := store.GetPlacement(ctx, databaseID)
		if err != nil {
			t.Fatal(err)
		}
		placementVersion = placementNow.RecordVersion
	}
	finalArtifact := artifact.ArtifactId
	transitioned, err := store.TransitionMovement(ctx, movementID, current.RecordVersion, current.State, core.MovementSwitching, func(m *core.MovementRecord) error { m.FinalArtifactId = &finalArtifact; return nil })
	if err != nil {
		t.Fatalf("transition switching: %v", err)
	}
	readiness := core.DataReadinessCopyVerified
	if kind == core.MovementKindRestoreFailover {
		readiness = core.DataReadinessRestoreVerified
	}
	req := core.MovementCommitRequest{MovementId: movementID, ExpectedMovementRecordVersion: transitioned.RecordVersion, ExpectedPlacementRecordVersion: placementVersion, TargetDataReadiness: readiness, FinalArtifactId: &finalArtifact, FinalManifestSha256: &artifact.ManifestSha256, TargetState: core.PlacementActive, HandoffEvidence: core.JSONObject{"test": true}}
	if kind != core.MovementKindRestoreFailover {
		req.WriteFenceId, req.WriteFenceSequence, req.SchemaFreezeId = &writeFence, fenceSequence, &schemaFreeze
	}
	return req, artifact
}

func TestPostgreSQLOwnershipStoreCommitMovementAtomicAndIdempotent(t *testing.T) {
	ctx := context.Background()
	store := openRegistryIntegrationStore(t)
	req, artifact := prepareCommittedMovementFixture(t, ctx, store, core.MovementKindOperatorMove)
	commit, err := store.CommitMovement(ctx, req)
	if err != nil {
		t.Fatalf("commit movement: %v", err)
	}
	if commit.Placement.OwnerInstanceId != core.InstanceId("target-operator-move") || commit.Placement.OwnerEpoch != 2 || commit.Placement.DataReadiness != core.DataReadinessCopyVerified {
		t.Fatalf("unexpected committed placement: %+v", commit.Placement)
	}
	retry, err := store.CommitMovement(ctx, req)
	if err != nil {
		t.Fatalf("ambiguous retry should resolve terminal commit: %v", err)
	}
	if !retry.AlreadyCommitted {
		t.Fatal("retry did not report AlreadyCommitted")
	}
	if *retry.Movement.FinalArtifactId != artifact.ArtifactId {
		t.Fatal("terminal retry lost artifact lineage")
	}
}

func TestPostgreSQLRestoreFailoverRequiresAcceptedDeathAttestation(t *testing.T) {
	ctx := context.Background()
	store := openRegistryIntegrationStore(t)
	sourceID := core.InstanceId("source-restore-failover")
	req, _ := prepareCommittedMovementFixture(t, ctx, store, core.MovementKindRestoreFailover)
	if _, err := store.CommitMovement(ctx, req); err == nil {
		t.Fatal("restore failover committed without source-death attestation")
	}
	proof := "orchestrator-delete-proof"
	future := time.Now().Add(time.Hour).UTC()
	bad := core.AttestationEvidence{Kind: core.AttestationHeartbeatTimeoutSuspect, AuthorityRef: "test", ProofRef: &proof, CreatedAt: time.Now().UTC().Truncate(time.Millisecond), ExpiresAt: &future}
	if _, err := store.AttestDecommissioned(ctx, sourceID, bad); err == nil {
		t.Fatal("heartbeat-timeout suspicion was accepted as death attestation")
	}
	good := bad
	good.Kind = core.AttestationOrchestratorDeleted
	if _, err := store.AttestDecommissioned(ctx, sourceID, good); err != nil {
		t.Fatalf("valid decommission attestation: %v", err)
	}
	commit, err := store.CommitMovement(ctx, req)
	if err != nil {
		t.Fatalf("attested restore failover commit: %v", err)
	}
	if commit.Placement.OwnerEpoch != 2 || commit.Placement.DataReadiness != core.DataReadinessRestoreVerified {
		t.Fatalf("restore failover did not advance epoch/readiness: %+v", commit.Placement)
	}
}

func seedPGDirectBarrierFixture(t *testing.T, store *Registry) (core.BatchId, core.InstanceId, core.PlacementRecord, core.ShardMovementBatch) {
	t.Helper()
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Millisecond)
	planID := registryUUID[core.PlanId](t)
	batchID := registryUUID[core.BatchId](t)
	target := core.InstanceId("pg-target")
	if _, err := store.CreateRedistributionPlan(ctx, core.RedistributionPlan{PlanId: planID, NamespaceId: "default", State: core.RedistributionPlanExecuting, MembershipSnapshot: core.JSONObject{}, BatchIds: []core.BatchId{batchID}, Reason: "pg-barrier-test", CreatedAt: now, UpdatedAt: now, RecordVersion: 1}, string(planID)); err != nil {
		t.Fatal(err)
	}
	for shard := 0; shard < 8; shard++ {
		assignment := core.ShardAssignment{NamespaceId: "default", ShardId: shard, OwnerInstanceId: "pg-source", Generation: 1, State: core.ShardAssignmentRedistributing, TargetInstanceId: &target, ActiveBatchId: &batchID, UpdatedAt: now, RecordVersion: 1}
		if _, err := store.InitializeShardAssignment(ctx, assignment, "pg-barrier-assignment-"+strconv.Itoa(shard)); err != nil {
			t.Fatal(err)
		}
	}
	batch := core.ShardMovementBatch{BatchId: batchID, PlanId: planID, FirstShardId: 0, ShardCount: 8, SourceInstanceId: "pg-source", TargetInstanceId: target, AssignmentGeneration: 1, State: core.ShardMovementBatchExecuting, Items: []core.ShardMovementBatchItem{}, CreatedAt: now, UpdatedAt: now, RecordVersion: 1}
	if _, err := store.CreateShardMovementBatch(ctx, batch, string(batchID)); err != nil {
		t.Fatal(err)
	}
	databaseID, err := core.NewSQLiteDatabaseId()
	if err != nil {
		t.Fatal(err)
	}
	direct := core.PlacementRecord{DatabaseId: databaseID, ShardId: 0, OwnerInstanceId: target, OwnerEpoch: 1, State: core.PlacementInactive, DataReadiness: core.DataReadinessCopyVerified, StorageUri: "file:///target/direct.db", ActivationBarrierBatchId: &batchID, RecordVersion: 1, UpdatedAt: now}
	provisioned, err := store.CreateDirectProvisionedPlacement(ctx, direct, "pg-barrier-direct:"+string(databaseID))
	if err != nil {
		t.Fatal(err)
	}
	completing, err := store.CompareAndSwapShardMovementBatch(ctx, batchID, provisioned.Batch.RecordVersion, core.Transition{TargetState: string(core.ShardMovementBatchCompleting)})
	if err != nil {
		t.Fatal(err)
	}
	return batchID, target, provisioned.Placement, *completing
}

func TestPostgreSQLShardBatchBarrierAtomicCommitAndRogueRejection(t *testing.T) {
	ctx := context.Background()
	store := openRegistryIntegrationStore(t)
	batchID, target, direct, batch := seedPGDirectBarrierFixture(t, store)
	result, err := store.CommitShardBatch(ctx, core.ShardBatchCommitRequest{BatchId: batchID, ExpectedBatchRecordVersion: batch.RecordVersion, ExpectedAssignmentGeneration: batch.AssignmentGeneration})
	if err != nil {
		t.Fatalf("commit shard batch: %v", err)
	}
	if result.Batch.State != core.ShardMovementBatchCommitted || result.Assignment.OwnerInstanceId != target {
		t.Fatalf("batch result=%+v", result)
	}
	cleared, err := store.GetPlacement(ctx, direct.DatabaseId)
	if err != nil {
		t.Fatal(err)
	}
	if cleared.ActivationBarrierBatchId != nil {
		t.Fatalf("direct barrier not cleared: %+v", cleared)
	}

	// A rogue barriered placement outside batch items must quarantine/fail the
	// batch rather than activate silently.
	store = openRegistryIntegrationStore(t)
	batchID, _, direct, batch = seedPGDirectBarrierFixture(t, store)
	rogueID, err := core.NewSQLiteDatabaseId()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	rogue := core.PlacementRecord{DatabaseId: rogueID, ShardId: 1, OwnerInstanceId: "pg-target", OwnerEpoch: 1, State: core.PlacementInactive, DataReadiness: core.DataReadinessCopyVerified, StorageUri: "file:///target/rogue.db", ActivationBarrierBatchId: &batchID, RecordVersion: 1, UpdatedAt: now}
	if _, err := putRecord(ctx, store, "placements", string(rogueID), &rogue); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CommitShardBatch(ctx, core.ShardBatchCommitRequest{BatchId: batchID, ExpectedBatchRecordVersion: batch.RecordVersion, ExpectedAssignmentGeneration: batch.AssignmentGeneration}); err == nil {
		t.Fatal("rogue activation barrier placement was committed")
	}
	stillBarriered, err := store.GetPlacement(ctx, direct.DatabaseId)
	if err != nil {
		t.Fatal(err)
	}
	if stillBarriered.ActivationBarrierBatchId == nil {
		t.Fatal("rejected commit cleared legitimate activation barrier")
	}
}

func TestPostgreSQLRejectedMovementCommitLeavesAuthorityAndMovementUnchanged(t *testing.T) {
	ctx := context.Background()
	store := openRegistryIntegrationStore(t)
	req, _ := prepareCommittedMovementFixture(t, ctx, store, core.MovementKindOperatorMove)
	// Corrupt the artifact lineage after fixture preparation. Validation must
	// fail before movement/placement mutation and must not clear the source fence.
	badSHA := strings.Repeat("f", 64)
	req.FinalManifestSha256 = &badSHA
	if _, err := store.CommitMovement(ctx, req); err == nil {
		t.Fatal("corrupt digest commit succeeded")
	}
	movement, err := store.GetMovement(ctx, req.MovementId)
	if err != nil {
		t.Fatal(err)
	}
	if movement.State == core.MovementCompleted {
		t.Fatalf("rejected commit mutated movement: %+v", movement)
	}
	placement, err := store.GetPlacement(ctx, movement.DatabaseId)
	if err != nil {
		t.Fatal(err)
	}
	if placement.OwnerInstanceId != movement.SourceInstanceId || placement.OwnerEpoch != 1 || placement.WriteFenceId == nil {
		t.Fatalf("rejected commit changed authority/fence: %+v", placement)
	}
}

func TestPostgreSQLDuplicateConcurrentCommitHasSingleTerminalAuthority(t *testing.T) {
	ctx := context.Background()
	store := openRegistryIntegrationStore(t)
	req, _ := prepareCommittedMovementFixture(t, ctx, store, core.MovementKindOperatorMove)
	type outcome struct {
		result *core.MovementCommitResult
		err    error
	}
	ch := make(chan outcome, 2)
	for i := 0; i < 2; i++ {
		go func() { r, e := store.CommitMovement(ctx, req); ch <- outcome{r, e} }()
	}
	first, second := <-ch, <-ch
	if first.err != nil || second.err != nil {
		t.Fatalf("duplicate identical commits should resolve terminal/idempotent outcomes: %v / %v", first.err, second.err)
	}
	if !first.result.AlreadyCommitted && !second.result.AlreadyCommitted {
		t.Fatal("neither concurrent commit observed terminal idempotency")
	}
	placement, err := store.GetPlacement(ctx, movementDatabaseForRequest(t, ctx, store, req))
	if err != nil {
		t.Fatal(err)
	}
	if placement.OwnerEpoch != 2 {
		t.Fatalf("duplicate commits advanced epoch more than once: %+v", placement)
	}
}

func movementDatabaseForRequest(t *testing.T, ctx context.Context, store *Registry, req core.MovementCommitRequest) core.DatabaseId {
	t.Helper()
	movement, err := store.GetMovement(ctx, req.MovementId)
	if err != nil {
		t.Fatal(err)
	}
	return movement.DatabaseId
}

func TestPostgreSQLShardBatchRejectsInvalidBarrierPlacementShapes(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*core.PlacementRecord)
	}{
		{"wrong owner", func(p *core.PlacementRecord) { p.OwnerInstanceId = "pg-rogue" }},
		{"active state", func(p *core.PlacementRecord) { p.State = core.PlacementActive }},
		{"unverified readiness", func(p *core.PlacementRecord) { p.DataReadiness = core.DataReadinessUnknown }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			store := openRegistryIntegrationStore(t)
			batchID, _, direct, batch := seedPGDirectBarrierFixture(t, store)
			rogueID, err := core.NewSQLiteDatabaseId()
			if err != nil {
				t.Fatal(err)
			}
			now := time.Now().UTC().Truncate(time.Millisecond)
			rogue := core.PlacementRecord{DatabaseId: rogueID, ShardId: 1, OwnerInstanceId: "pg-target", OwnerEpoch: 1, State: core.PlacementInactive, DataReadiness: core.DataReadinessCopyVerified, StorageUri: "file:///target/rogue.db", ActivationBarrierBatchId: &batchID, RecordVersion: 1, UpdatedAt: now}
			tc.mutate(&rogue)
			if _, err := putRecord(ctx, store, "placements", string(rogueID), &rogue); err != nil {
				t.Fatal(err)
			}
			if _, err := store.CommitShardBatch(ctx, core.ShardBatchCommitRequest{BatchId: batchID, ExpectedBatchRecordVersion: batch.RecordVersion, ExpectedAssignmentGeneration: batch.AssignmentGeneration}); err == nil {
				t.Fatal("invalid barrier placement committed")
			}
			stillBarriered, err := store.GetPlacement(ctx, direct.DatabaseId)
			if err != nil {
				t.Fatal(err)
			}
			if stillBarriered.ActivationBarrierBatchId == nil {
				t.Fatal("rejected invalid-shape commit cleared legitimate barrier")
			}
		})
	}
}

func TestPostgreSQLRegistrySchemaInstallIsIdempotent(t *testing.T) {
	base := resetRegistryIntegrationSchema(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := InstallRegistrySchema(ctx, base); err != nil {
		t.Fatal(err)
	}
	if err := InstallRegistrySchema(ctx, base); err != nil {
		t.Fatalf("second schema install: %v", err)
	}
	first, err := OpenRegistry(ctx, RegistryConfig{URL: base})
	if err != nil {
		t.Fatal(err)
	}
	first.Close()
	second, err := OpenRegistry(ctx, RegistryConfig{URL: base, SkipSchemaInstall: true})
	if err != nil {
		t.Fatal(err)
	}
	second.Close()
}

func TestPostgreSQLPlacementActivationBarrierGenericCASRestrictions(t *testing.T) {
	ctx := context.Background()
	store := openRegistryIntegrationStore(t)
	databaseID, err := core.NewSQLiteDatabaseId()
	if err != nil {
		t.Fatal(err)
	}
	batchID := registryUUID[core.BatchId](t)
	now := time.Now().UTC().Truncate(time.Millisecond)
	record := core.PlacementRecord{DatabaseId: databaseID, ShardId: 7, OwnerInstanceId: "owner", OwnerEpoch: 1, State: core.PlacementInactive, DataReadiness: core.DataReadinessLocalReady, StorageUri: "file:///owner.db", ActivationBarrierBatchId: &batchID, RecordVersion: 1, UpdatedAt: now}
	if _, err := store.CreatePlacement(ctx, record, "rogue-barrier-create"); !core.IsCode(err, core.ErrorCodeRegistryConflict) {
		t.Fatalf("barriered create err=%v", err)
	}
	record.ActivationBarrierBatchId = nil
	created, err := store.CreatePlacement(ctx, record, "unbarriered-create")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CompareAndSwapPlacement(ctx, databaseID, created.RecordVersion, core.Transition{Evidence: core.JSONObject{"activationBarrierBatchId": string(batchID)}}); !core.IsCode(err, core.ErrorCodeRegistryConflict) {
		t.Fatalf("barrier-installing CAS err=%v", err)
	}
	after, err := store.GetPlacement(ctx, databaseID)
	if err != nil {
		t.Fatal(err)
	}
	if after.ActivationBarrierBatchId != nil || after.RecordVersion != created.RecordVersion {
		t.Fatalf("barrier CAS mutated placement: %+v", after)
	}
}

func TestPostgreSQLRegistryNotFoundIsDistinctFromStoreFailure(t *testing.T) {
	ctx := context.Background()
	store := openRegistryIntegrationStore(t)
	if _, err := store.GetSchemaUnit(ctx, core.SchemaUnitId("sqlite-db/missing")); !core.IsRecordNotFound(err) {
		t.Fatalf("missing schema unit error=%v", err)
	}
}

func TestPostgreSQLCanonicalRecordsAndObjectLocatorInterop(t *testing.T) {
	ctx := context.Background()
	store := openRegistryIntegrationStore(t)
	for _, table := range []string{"registry_meta", "canonical_records", "idempotency_keys"} {
		var exists bool
		if err := store.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_schema='tenantdb_registry' AND table_name=$1)`, table).Scan(&exists); err != nil || !exists {
			t.Fatalf("canonical table %s exists=%v err=%v", table, exists, err)
		}
	}
	tenantID := core.TenantId("tenant-cross-language")
	tenantKey := registryUUID[core.TenantKey](t)
	databaseID, err := core.NewSQLiteDatabaseId()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	tenant := core.TenantRecord{TenantKey: tenantKey, TenantId: &tenantID, DatabaseId: &databaseID, Isolation: core.IsolationSQLiteDatabase, State: core.TenantActive, CreatedAt: now, UpdatedAt: now, RecordVersion: 1}
	document, err := core.MarshalCanonical(tenant)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.pool.Exec(ctx, `INSERT INTO tenantdb_registry.canonical_records(record_table,record_key,document,record_version) VALUES('tenant_records',$1,$2::jsonb,1)`, string(tenantKey), string(document)); err != nil {
		t.Fatalf("insert canonical tenant row: %v", err)
	}
	loaded, err := store.GetTenantByKey(ctx, tenantKey)
	if err != nil || loaded.TenantKey != tenantKey {
		t.Fatalf("Go did not read canonical tenant row: %+v %v", loaded, err)
	}
	var recordVersionJSON string
	if err := store.pool.QueryRow(ctx, `SELECT document->>'recordVersion' FROM tenantdb_registry.canonical_records WHERE record_table='tenant_records' AND record_key=$1`, string(tenantKey)).Scan(&recordVersionJSON); err != nil || recordVersionJSON != "1" {
		t.Fatalf("canonical bigint JSON representation=%q err=%v", recordVersionJSON, err)
	}

	artifactID := registryUUID[core.ArtifactId](t)
	locator := core.ArtifactLocator{"transport": "object-storage", "artifactId": string(artifactID), "key": "artifacts/" + string(artifactID) + ".tdba", "versionId": "artifact-version", "manifestKey": "artifacts/" + string(artifactID) + ".manifest.json", "manifestVersionId": "manifest-version"}
	artifact := core.ArtifactRecord{ArtifactId: artifactID, DatabaseId: &databaseID, Purpose: core.ArtifactPurposeBackup, Coverage: core.ArtifactCoverageConsistentSnapshot, State: core.ArtifactStateAvailable, Locator: locator, ManifestSha256: strings.Repeat("a", 64), StoredByteLength: 1, StoredSha256: strings.Repeat("b", 64), RetentionClass: "test", CreatedAt: now, RecordVersion: 1}
	artifactDocument, err := core.MarshalCanonical(artifact)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.pool.Exec(ctx, `INSERT INTO tenantdb_registry.canonical_records(record_table,record_key,document,record_version) VALUES('artifact_records',$1,$2::jsonb,1)`, string(artifactID), string(artifactDocument)); err != nil {
		t.Fatalf("insert canonical artifact row: %v", err)
	}
	loadedArtifact, err := store.GetArtifactRecord(ctx, artifactID)
	if err != nil {
		t.Fatalf("Go did not read canonical artifact row: %v", err)
	}
	if loadedArtifact.Locator["transport"] != "object-storage" || loadedArtifact.Locator["key"] != locator["key"] || loadedArtifact.Locator["manifestKey"] != locator["manifestKey"] {
		t.Fatalf("canonical object-storage locator did not round-trip: %v", loadedArtifact.Locator)
	}
}
