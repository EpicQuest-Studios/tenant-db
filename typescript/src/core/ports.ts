import type { CallOptions, Page, PageRequest } from "./call-options.js";
import type { JsonObject, JsonValue } from "./canonical-json.js";
import type { DatabaseId, InstanceId, SchemaFingerprint, TenantId, TenantKey, VirtualShardId } from "./ids.js";
import type {
  ArtifactRecord,
  AttestationEvidence,
  AuditEvent,
  DownloadGrant,
  ErasureRecord,
  InstanceRecord,
  LegalHold,
  LifecycleOperationRecord,
  MovementRecord,
  PhysicalShardRecord,
  PlacementNamespace,
  PlacementRecord,
  RedistributionPlan,
  RetentionPolicy,
  SchemaUnitRecord,
  ShardAssignment,
  ShardMovementBatch,
  TenantArtifactManifest,
  TenantRecord,
} from "./records.js";
import type { UtcTimestamp } from "./timestamps.js";

/**
 * Serializable conditional mutation input used by CAS ports. Transition objects are
 * deliberately data, not closures, so they can cross worker/process/language boundaries.
 */
export interface StoreTransition {
  readonly kind: "state-transition" | "evidence-update" | "terminal";
  readonly expectedState?: string;
  readonly targetState?: string;
  readonly patch?: JsonObject;
  readonly evidence?: JsonObject;
  readonly actorRef: string;
  readonly reason: string;
}

export type SerializableFilter = JsonObject;

export interface TenantDirectory {
  getTenantById(tenantId: TenantId, options?: CallOptions): Promise<TenantRecord>;
  getTenantByKey(tenantKey: TenantKey, options?: CallOptions): Promise<TenantRecord>;
  createTenant(record: TenantRecord, idempotencyKey: string, options?: CallOptions): Promise<TenantRecord>;
  compareAndSwapTenant(
    tenantKey: TenantKey,
    expectedRecordVersion: bigint,
    transition: StoreTransition,
    options?: CallOptions,
  ): Promise<TenantRecord>;
  listTenants(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<TenantRecord>>;

  createLifecycleOperation(record: LifecycleOperationRecord, idempotencyKey: string, options?: CallOptions): Promise<LifecycleOperationRecord>;
  getLifecycleOperation(operationId: string, options?: CallOptions): Promise<LifecycleOperationRecord>;
  compareAndSwapLifecycleOperation(
    operationId: string,
    expectedRecordVersion: bigint,
    transition: StoreTransition,
    options?: CallOptions,
  ): Promise<LifecycleOperationRecord>;
  listLifecycleOperations(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<LifecycleOperationRecord>>;

  putArtifactRecord(record: ArtifactRecord, options?: CallOptions): Promise<ArtifactRecord>;
  getArtifactRecord(artifactId: string, options?: CallOptions): Promise<ArtifactRecord>;
  compareAndSwapArtifact(
    artifactId: string,
    expectedRecordVersion: bigint,
    transition: StoreTransition,
    options?: CallOptions,
  ): Promise<ArtifactRecord>;
  listArtifacts(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<ArtifactRecord>>;

  createDownloadGrant(record: DownloadGrant, idempotencyKey: string, options?: CallOptions): Promise<DownloadGrant>;
  getDownloadGrant(grantId: string, options?: CallOptions): Promise<DownloadGrant>;
  compareAndSwapDownloadGrant(
    grantId: string,
    expectedRecordVersion: bigint,
    transition: StoreTransition,
    options?: CallOptions,
  ): Promise<DownloadGrant>;
  listDownloadGrants(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<DownloadGrant>>;

  putErasureRecord(record: ErasureRecord, idempotencyKey: string, options?: CallOptions): Promise<ErasureRecord>;
  getErasureRecord(erasureId: string, options?: CallOptions): Promise<ErasureRecord>;
  compareAndSwapErasure(
    erasureId: string,
    expectedRecordVersion: bigint,
    transition: StoreTransition,
    options?: CallOptions,
  ): Promise<ErasureRecord>;
  listErasureTombstones(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<ErasureRecord>>;

  getRetentionPolicy(retentionClass: string, options?: CallOptions): Promise<RetentionPolicy>;
  putRetentionPolicy(policy: RetentionPolicy, options?: CallOptions): Promise<RetentionPolicy>;
  putLegalHold(hold: LegalHold, options?: CallOptions): Promise<LegalHold>;
  getLegalHold(legalHoldId: string, options?: CallOptions): Promise<LegalHold>;
  listLegalHolds(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<LegalHold>>;
  compareAndSwapLegalHold(
    legalHoldId: string,
    expectedRecordVersion: bigint,
    transition: StoreTransition,
    options?: CallOptions,
  ): Promise<LegalHold>;

  getSchemaUnit(schemaUnitId: string, options?: CallOptions): Promise<SchemaUnitRecord>;
  compareAndSwapSchemaUnit(
    schemaUnitId: string,
    expectedRecordVersion: bigint,
    transition: StoreTransition,
    options?: CallOptions,
  ): Promise<SchemaUnitRecord>;
  listSchemaUnits(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<SchemaUnitRecord>>;
}

export interface MovementCommitRequest {
  readonly movementId: string;
  readonly expectedMovementRecordVersion: bigint;
  readonly expectedPlacementRecordVersion: bigint;
  readonly targetDataReadiness: string;
  readonly finalArtifactId?: string;
  readonly finalManifestSha256?: string;
  readonly handoffCloseEvidence?: JsonObject;
  readonly writeFenceId?: string;
  readonly writeFenceSequence?: bigint;
  readonly schemaFreezeId?: string;
  readonly targetState: string;
  readonly shardBarrierUpdates?: readonly JsonObject[];
}

export interface MovementCommitResult {
  readonly movement: MovementRecord;
  readonly placement: PlacementRecord;
  readonly terminal: true;
  readonly committedAt: UtcTimestamp;
}

export interface ShardBatchCommitRequest {
  readonly batchId: string;
  readonly expectedBatchRecordVersion: bigint;
  readonly expectedAssignmentRecordVersion: bigint;
  readonly completedItems: readonly JsonObject[];
}

export interface ShardBatchCommitResult {
  readonly batch: ShardMovementBatch;
  readonly assignment: ShardAssignment;
  readonly committedAt: UtcTimestamp;
}

export interface DirectProvisionedPlacementResult {
  readonly placement: PlacementRecord;
  readonly batch: ShardMovementBatch;
}

export interface OwnershipStore {
  getPlacementNamespace(namespaceId: string, options?: CallOptions): Promise<PlacementNamespace>;
  createPlacementNamespace(record: PlacementNamespace, idempotencyKey: string, options?: CallOptions): Promise<PlacementNamespace>;

  getShardAssignment(namespaceId: string, shardId: VirtualShardId, options?: CallOptions): Promise<ShardAssignment>;
  initializeShardAssignment(record: ShardAssignment, idempotencyKey: string, options?: CallOptions): Promise<ShardAssignment>;
  compareAndSwapShardAssignment(
    namespaceId: string,
    shardId: VirtualShardId,
    expectedRecordVersion: bigint,
    transition: StoreTransition,
    options?: CallOptions,
  ): Promise<ShardAssignment>;
  listShardAssignments(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<ShardAssignment>>;

  getPhysicalShard(namespaceId: string, physicalShardIndex: number, options?: CallOptions): Promise<PhysicalShardRecord>;
  createPhysicalShard(record: PhysicalShardRecord, idempotencyKey: string, options?: CallOptions): Promise<PhysicalShardRecord>;
  compareAndSwapPhysicalShard(
    namespaceId: string,
    physicalShardIndex: number,
    expectedRecordVersion: bigint,
    transition: StoreTransition,
    options?: CallOptions,
  ): Promise<PhysicalShardRecord>;
  listPhysicalShards(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<PhysicalShardRecord>>;

  getPlacement(databaseId: DatabaseId, options?: CallOptions): Promise<PlacementRecord>;
  createPlacement(record: PlacementRecord, idempotencyKey: string, options?: CallOptions): Promise<PlacementRecord>;
  compareAndSwapPlacement(
    databaseId: DatabaseId,
    expectedRecordVersion: bigint,
    transition: StoreTransition,
    options?: CallOptions,
  ): Promise<PlacementRecord>;
  resolvePlacement(databaseId: DatabaseId, options?: CallOptions): Promise<PlacementRecord>;
  listPlacements(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<PlacementRecord>>;

  createMovement(record: MovementRecord, idempotencyKey: string, options?: CallOptions): Promise<MovementRecord>;
  getMovement(movementId: string, options?: CallOptions): Promise<MovementRecord>;
  compareAndSwapMovement(
    movementId: string,
    expectedRecordVersion: bigint,
    transition: StoreTransition,
    options?: CallOptions,
  ): Promise<MovementRecord>;
  listMovements(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<MovementRecord>>;

  createRedistributionPlan(record: RedistributionPlan, idempotencyKey: string, options?: CallOptions): Promise<RedistributionPlan>;
  getRedistributionPlan(planId: string, options?: CallOptions): Promise<RedistributionPlan>;
  listRedistributionPlans(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<RedistributionPlan>>;
  compareAndSwapRedistributionPlan(
    planId: string,
    expectedRecordVersion: bigint,
    transition: StoreTransition,
    options?: CallOptions,
  ): Promise<RedistributionPlan>;
  createShardMovementBatch(record: ShardMovementBatch, idempotencyKey: string, options?: CallOptions): Promise<ShardMovementBatch>;
  getShardMovementBatch(batchId: string, options?: CallOptions): Promise<ShardMovementBatch>;
  listShardMovementBatches(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<ShardMovementBatch>>;
  compareAndSwapShardMovementBatch(
    batchId: string,
    expectedRecordVersion: bigint,
    transition: StoreTransition,
    options?: CallOptions,
  ): Promise<ShardMovementBatch>;

  commitMovement(commitRequest: MovementCommitRequest, options?: CallOptions): Promise<MovementCommitResult>;
  commitShardBatch(batchCommitRequest: ShardBatchCommitRequest, options?: CallOptions): Promise<ShardBatchCommitResult>;

  /** Atomically create target-staged direct-provision placement evidence and append its batch item. */
  createDirectProvisionedPlacement(record: PlacementRecord, idempotencyKey: string, options?: CallOptions): Promise<DirectProvisionedPlacementResult>;
}

export interface InstanceDirectory {
  registerInstance(record: InstanceRecord, options?: CallOptions): Promise<InstanceRecord>;
  heartbeat(instanceId: InstanceId, incarnationId: string, expectedRecordVersion: bigint, options?: CallOptions): Promise<InstanceRecord>;
  getInstance(instanceId: InstanceId, options?: CallOptions): Promise<InstanceRecord>;
  self(options?: CallOptions): Promise<InstanceRecord>;
  listEligible(filter: SerializableFilter, pageRequest: PageRequest, options?: CallOptions): Promise<Page<InstanceRecord>>;
  markDraining(instanceId: InstanceId, expectedRecordVersion: bigint, options?: CallOptions): Promise<InstanceRecord>;
  isStorageCompatible(sourceInstanceId: InstanceId, targetInstanceId: InstanceId, options?: CallOptions): Promise<boolean>;
  attestDecommissioned(instanceId: InstanceId, evidence: AttestationEvidence, options?: CallOptions): Promise<InstanceRecord>;
}

export type RouteLocation = "local" | "remote" | "control-plane-only";

export interface ResolvedTenant {
  readonly tenantKey: TenantKey;
  readonly databaseId?: DatabaseId;
  readonly placement?: ResolvedPlacement;
}

export interface ResolvedPlacement {
  readonly databaseId: DatabaseId;
  readonly ownerInstanceId: InstanceId;
  readonly ownerEpoch: bigint;
  readonly placementState: string;
  readonly dataReadiness: string;
  readonly activationBarrierBatchId?: string;
  readonly recordVersion: bigint;
  readonly location: RouteLocation;
  readonly endpoint?: string;
}

export type PlacementInvalidation =
  | { readonly kind: "minimum-record-version"; readonly recordVersion: bigint }
  | { readonly kind: "minimum-owner-epoch"; readonly ownerEpoch: bigint }
  | { readonly kind: "terminal-state"; readonly state: string };

export interface PlacementResolver {
  resolveTenant(tenantId: TenantId, options?: CallOptions): Promise<ResolvedTenant>;
  resolvePlacement(databaseId: DatabaseId, options?: CallOptions): Promise<ResolvedPlacement>;
  invalidate(databaseId: DatabaseId, invalidation: PlacementInvalidation, options?: CallOptions): Promise<void>;
}

export interface TenantContext {
  readonly tenantId: TenantId;
  readonly tenantKey: TenantKey;
  readonly databaseId?: DatabaseId;
  readonly authenticatedPrincipalRef: string;
}

export interface RequestMeta {
  readonly requestId: string;
  readonly channel: string;
  readonly forwarded?: boolean;
  readonly forwardingEvidence?: JsonObject;
  readonly metadata?: JsonObject;
}

export type RouteDecision =
  | { readonly kind: "local-owner"; readonly placement: ResolvedPlacement }
  | { readonly kind: "forward-once"; readonly placement: ResolvedPlacement; readonly endpoint: string }
  | { readonly kind: "control-plane-only" }
  | { readonly kind: "error"; readonly errorCode: string; readonly retryable: boolean };

export interface ForwardingBinding {
  readonly tenantContext?: TenantContext;
  readonly targetEndpoint?: string;
}

export interface Router {
  routeRequest(tenantContext: TenantContext, requestMeta: RequestMeta, options?: CallOptions): Promise<RouteDecision>;
  validateOwner(tenantContext: TenantContext, presentedOwnerEpoch: bigint, options?: CallOptions): Promise<void>;
  markForwarded(requestMeta: RequestMeta, binding?: ForwardingBinding): RequestMeta;
}

export interface ForwardingRequest {
  readonly targetEndpoint: string;
  readonly tenantContext: TenantContext;
  readonly requestMeta: RequestMeta;
  readonly deadlineMs?: number;
  readonly body?: AsyncIterable<Uint8Array>;
}

export interface ForwardingResponse {
  readonly status: number;
  readonly metadata: JsonObject;
  readonly body?: AsyncIterable<Uint8Array>;
}

export interface ForwardingAdapter {
  forwardOnce(request: ForwardingRequest, options?: CallOptions): Promise<ForwardingResponse>;
}

export interface ArtifactVerificationResult {
  readonly valid: boolean;
  readonly storedSha256?: string;
  readonly storedByteLength?: bigint;
  readonly failureCode?: string;
  readonly evidence?: JsonObject;
}

export interface ArtifactDeletionRequest {
  readonly reason: string;
  readonly operationId?: string;
  readonly retentionOverrideApproved?: boolean;
  readonly retentionClass?: string;
  readonly legalHoldId?: string;
  readonly includeVersions?: boolean;
  readonly evidence?: JsonObject;
}

export interface ArtifactDeletionReceipt {
  readonly state: "deleted" | "blocked" | "not-found";
  readonly deletedObjectVersions?: readonly string[];
  readonly blockedReason?: string;
  readonly evidence?: JsonObject;
}

export interface ArtifactWithStream {
  readonly manifest: TenantArtifactManifest;
  readonly stream: AsyncIterable<Uint8Array>;
}

export interface TransferTransport {
  putArtifact(
    manifest: TenantArtifactManifest,
    stream: AsyncIterable<Uint8Array>,
    options?: CallOptions,
  ): Promise<import("./records.js").ArtifactLocator>;
  getArtifact(locator: import("./records.js").ArtifactLocator, options?: CallOptions): Promise<ArtifactWithStream>;
  verifyArtifact(
    locator: import("./records.js").ArtifactLocator,
    expectedManifest: TenantArtifactManifest,
    options?: CallOptions,
  ): Promise<ArtifactVerificationResult>;
  deleteArtifact(
    locator: import("./records.js").ArtifactLocator,
    deletionRequest: ArtifactDeletionRequest,
    options?: CallOptions,
  ): Promise<ArtifactDeletionReceipt>;
}

export type SafePath = string & { readonly __tenantDbBrand: "SafePath" };

export interface FileSet {
  readonly databaseId: DatabaseId;
  readonly logicalPath: SafePath;
  readonly paths: readonly SafePath[];
  readonly purpose: string;
}

export interface QuarantineRecord {
  readonly quarantineId: string;
  readonly originalLogicalPath: string;
  readonly currentPath: string;
  readonly reason: string;
  readonly operationId?: string;
  readonly state: "quarantined" | "restoring" | "purge-pending" | "purged";
  readonly createdAt: UtcTimestamp;
  readonly expiresAt?: UtcTimestamp;
  readonly disposition?: string;
}

export interface PublishReceipt {
  readonly finalPath: SafePath;
  readonly byteLength: bigint;
  readonly sha256: string;
  readonly idempotentReplay: boolean;
}

export interface StorageReport {
  readonly valid: boolean;
  readonly findings: readonly JsonObject[];
}

export interface FileSetInventory {
  readonly databaseId: DatabaseId;
  readonly logicalPath: string;
  readonly state: string;
  readonly byteLength?: bigint;
}

export interface StorageAdapter {
  resolveDatabasePath(databaseId: DatabaseId, shardId: VirtualShardId, options?: CallOptions): Promise<SafePath>;
  createTenantFileSet(databaseId: DatabaseId, purpose: string, options?: CallOptions): Promise<FileSet>;
  quarantineFileSet(databaseId: DatabaseId, reason: string, options?: CallOptions): Promise<QuarantineRecord>;
  publishStagedFile(stagedPath: SafePath, finalPath: SafePath, publishMode: string, options?: CallOptions): Promise<PublishReceipt>;
  fsyncDatabaseAndDirectory(path: SafePath, options?: CallOptions): Promise<void>;
  verifyLocalLayout(options?: CallOptions): Promise<StorageReport>;
  scanFileSets(filter: SerializableFilter, options?: CallOptions): Promise<Page<FileSetInventory>>;
}

export interface StorageFenceLease {
  readonly leaseId: string;
  readonly scope: string;
  readonly fenceToken?: bigint;
  readonly expiresAt?: UtcTimestamp;
}

export interface FenceValidation {
  readonly valid: boolean;
  readonly reason?: string;
}

export interface StorageFence {
  acquireFence(scope: string, options?: CallOptions): Promise<StorageFenceLease>;
  validateFence(lease: StorageFenceLease, options?: CallOptions): Promise<FenceValidation>;
  releaseFence(lease: StorageFenceLease, options?: CallOptions): Promise<void>;
}

export interface ReplicaEnrollment {
  readonly databaseId: DatabaseId;
  readonly replicaLocator: JsonObject;
}

export interface ReplicaPosition {
  readonly databaseId: DatabaseId;
  readonly position: JsonObject;
}

export interface ReplicaBarrierReport {
  readonly reached: boolean;
  readonly position?: JsonObject;
  readonly evidence?: JsonObject;
}

export interface ReplicaPauseReport {
  readonly paused: boolean;
  readonly evidence?: JsonObject;
}

export interface ReplicaDetachReport {
  readonly detached: boolean;
  readonly finalPosition?: JsonObject;
  readonly evidence?: JsonObject;
}

export interface ReplicaPurgeReceipt {
  readonly state: "purged" | "blocked" | "not-found";
  readonly evidence?: JsonObject;
}

export interface OwnedObjectInventory {
  readonly objects: readonly JsonObject[];
}

export interface CheckpointReport {
  readonly databaseId: DatabaseId;
  readonly mode: string;
  readonly checkpointed: boolean;
  readonly evidence?: JsonObject;
}

export interface ReplicationAdapter {
  enrollReplica(databaseId: DatabaseId, localPath: SafePath, replicaConfig: JsonObject, options?: CallOptions): Promise<ReplicaEnrollment>;
  getReplicaPosition(databaseId: DatabaseId, options?: CallOptions): Promise<ReplicaPosition>;
  waitForReplicaBarrier(databaseId: DatabaseId, writeFence: WriteFence, options?: CallOptions): Promise<ReplicaBarrierReport>;
  pauseReplica(databaseId: DatabaseId, reason: string, options?: CallOptions): Promise<ReplicaPauseReport>;
  resumeReplica(databaseId: DatabaseId, options?: CallOptions): Promise<void>;
  detachReplica(databaseId: DatabaseId, finalBarrier?: WriteFence, options?: CallOptions): Promise<ReplicaDetachReport>;
  purgeReplica(replicaLocator: JsonObject, purgeScope: string, options?: CallOptions): Promise<ReplicaPurgeReceipt>;
  ownedObjects(replicaTechnologyVersion: string, options?: CallOptions): Promise<OwnedObjectInventory>;
  checkpointReplicaAware(databaseId: DatabaseId, mode: string, options?: CallOptions): Promise<CheckpointReport>;
}

export type KeyState = "active" | "rotating" | "retired" | "destroyed";

export interface KeyDestructionReceipt {
  readonly keyId: string;
  readonly destroyedAt: UtcTimestamp;
  readonly evidenceHash?: string;
}

export interface KeyProvider {
  wrapDataKey(keyId: string, plaintextDataKey: Uint8Array, options?: CallOptions): Promise<Uint8Array>;
  unwrapDataKey(keyId: string, wrappedDataKey: Uint8Array, options?: CallOptions): Promise<Uint8Array>;
  getKeyState(keyId: string, options?: CallOptions): Promise<KeyState>;
  destroyKey(keyId: string, evidence: JsonObject, options?: CallOptions): Promise<KeyDestructionReceipt>;
}

export interface AuditSink {
  append(event: AuditEvent, options?: CallOptions): Promise<void>;
}

export interface MetricsSink {
  increment(counter: string, labels?: Readonly<Record<string, string>>, value?: number): void;
  observe(histogram: string, value: number, labels?: Readonly<Record<string, string>>): void;
}

export interface LogRecord {
  readonly level: "debug" | "info" | "warn" | "error";
  readonly message: string;
  readonly fields?: JsonObject;
}

export interface Logger {
  log(record: LogRecord): void;
}

export interface WriteFence {
  readonly fenceId: string;
  readonly databaseId: DatabaseId;
  readonly ownerEpoch: bigint;
  readonly movementId?: string;
  readonly fenceSequence: bigint;
  readonly scope: "application-writes-and-tenantdb-content";
  readonly state: "active" | "released" | "superseded";
  readonly createdAt: UtcTimestamp;
  readonly releasedAt?: UtcTimestamp;
}

export interface DrainToken {
  readonly databaseId: DatabaseId;
  readonly generation: bigint;
  readonly deadlineAt: UtcTimestamp;
  readonly reason: string;
  readonly initialLeaseSnapshot: JsonObject;
}

export interface DrainReport {
  readonly databaseId: DatabaseId;
  readonly generation: bigint;
  readonly reason: string;
  readonly deadline: UtcTimestamp;
  readonly initialLeaseCount: number;
  readonly remainingLeaseCount: number;
  readonly cancelledLeaseCount: number;
  readonly leasesByType: JsonObject;
  readonly zeroLeasesReached: boolean;
  readonly leakedWorkRefs: readonly string[];
  readonly durationMs: bigint;
  readonly errorCode?: string;
}

export interface CloseReport {
  readonly databaseId: DatabaseId;
  readonly generation: bigint;
  readonly statementsFinalized: number;
  readonly connectionsClosed: number;
  readonly objectsOutstanding: number;
  readonly closeAttempted: boolean;
  readonly closeVerified: boolean;
  readonly sidecarState: "wal-present" | "wal-empty" | "wal-absent" | "unknown";
  readonly outcome: "verified-closed" | "close-failed-quarantined" | "cancelled" | "failed";
  readonly errorCode?: string;
}

export interface DatabaseLifecyclePort {
  beginDrain(databaseId: DatabaseId, reason: string, deadlineMs: number, options?: CallOptions): Promise<DrainToken>;
  freezeWrites(databaseId: DatabaseId, movementId?: string, options?: CallOptions): Promise<WriteFence>;
  releaseWriteFence(writeFenceId: string, reason: string, options?: CallOptions): Promise<WriteFence>;
  awaitDrain(drainToken: DrainToken, options?: CallOptions): Promise<DrainReport>;
  cancelExpiredLeases(drainToken: DrainToken, options?: CallOptions): Promise<DrainReport>;
  checkpointAfterDrain(databaseId: DatabaseId, mode: string, options?: CallOptions): Promise<CheckpointReport>;
  closeAndVerify(databaseId: DatabaseId, options?: CallOptions): Promise<CloseReport>;
}

export interface DesiredSchemaRef {
  readonly kind: string;
  readonly reference: string;
  readonly objectFilter?: JsonObject;
}

export interface ScratchTargetRef {
  readonly engine: "sqlite" | "postgres";
  readonly reference: string;
}

export interface ReconcileTargetRef {
  readonly engine: "sqlite" | "postgres";
  readonly databaseId?: DatabaseId;
  readonly schemaName?: string;
  readonly connectionAffinityToken?: string;
}

export interface ReconcileOptions {
  readonly callOptions?: CallOptions;
  readonly ownerEpoch?: bigint;
  readonly lifecycleValidationToken?: string;
  readonly singleConnection?: boolean;
  readonly ignoredObjectInventory?: OwnedObjectInventory;
  readonly lockTimeoutMs?: number;
}

export interface ReconcileReport {
  readonly schemaUnitId: string;
  readonly targetSchemaVersion: bigint;
  readonly appliedSchemaVersion?: bigint;
  readonly schemaFingerprint?: SchemaFingerprint;
  readonly appliedObjectSummary?: JsonObject;
  readonly verificationResult?: JsonObject;
  readonly scratchObjectCleanupEvidence?: JsonObject;
  readonly durationMs: bigint;
  readonly attempts: number;
  readonly errorCode?: string;
}

export interface SchemaVerificationReport {
  readonly verified: boolean;
  readonly schemaFingerprint?: SchemaFingerprint;
  readonly findings: readonly JsonObject[];
}

export interface EngineSchemaState {
  readonly schemaFingerprint?: SchemaFingerprint;
  readonly objects: readonly JsonObject[];
}

export interface ReconcilerAdapter {
  fingerprintDesiredSchema(desiredSchemaRef: DesiredSchemaRef, scratchTargetRef: ScratchTargetRef, options?: ReconcileOptions): Promise<SchemaFingerprint>;
  reconcileTarget(targetRef: ReconcileTargetRef, desiredSchemaRef: DesiredSchemaRef, options?: ReconcileOptions): Promise<ReconcileReport>;
  verifyTarget(targetRef: ReconcileTargetRef, desiredSchemaRef: DesiredSchemaRef, options?: CallOptions): Promise<SchemaVerificationReport>;
  readSchemaState(targetRef: ReconcileTargetRef, options?: CallOptions): Promise<EngineSchemaState>;
}

export interface ReconciliationExecutor {
  executeReconciliation(
    targetRef: ReconcileTargetRef,
    desiredSchemaRef: DesiredSchemaRef,
    options: ReconcileOptions,
  ): Promise<ReconcileReport>;
}

/** Deterministic runtime lifecycle required by SPEC.md §7.3. */
export interface TenantDbRuntime {
  start(options?: CallOptions): Promise<void>;
  close(options?: CallOptions): Promise<void>;
  readonly started: boolean;
  readonly closed: boolean;
}

export type PortMetadataValue = JsonValue;
