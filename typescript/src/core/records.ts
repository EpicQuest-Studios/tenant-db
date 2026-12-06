import { canonicalJson, parseCanonicalJson, type JsonObject, type JsonValue } from "./canonical-json.js";
import {
  isGeneratedSqliteDatabaseId,
  isPowerOfTwo,
  MAX_PHYSICAL_SHARD_INDEX,
  MAX_VIRTUAL_SHARD_ID,
  MAX_VIRTUAL_SHARD_COUNT,
  MIN_VIRTUAL_SHARD_COUNT,
  parseDatabaseId,
  parseSchemaFingerprint,
  parseSchemaUnitId,
  parseTenantId,
  parseTenantKey,
  parseUuidV7,
  type DatabaseId,
  type IncarnationId,
  type InstanceId,
  type PhysicalShardIndex,
  type SchemaFingerprint,
  type SchemaUnitId,
  type TenantId,
  type TenantKey,
  type VirtualShardId,
} from "./ids.js";
import { ERROR_CODES } from "./error-codes.js";
import { parseUtcTimestamp, type UtcTimestamp } from "./timestamps.js";

export const ISOLATION_MODES = ["sqlite-query", "sqlite-database", "postgres-query", "postgres-schema"] as const;
export type IsolationMode = (typeof ISOLATION_MODES)[number];

export const TENANT_LIFECYCLE_STATES = [
  "provisioning",
  "active",
  "suspended",
  "archiving",
  "archived",
  "restoring",
  "deleting",
  "deleted",
  "purging",
  "purged",
  "erasing",
  "erased",
] as const;
export type TenantLifecycleState = (typeof TENANT_LIFECYCLE_STATES)[number];

export const LIFECYCLE_OPERATION_KINDS = [
  "provision",
  "suspend",
  "resume",
  "archive",
  "restore",
  "export",
  "delete",
  "purge",
  "erase",
] as const;
export type LifecycleOperationKind = (typeof LIFECYCLE_OPERATION_KINDS)[number];

export const LIFECYCLE_OPERATION_STATES = [
  "pending",
  "running",
  "blocked",
  "waiting-approval",
  "completed",
  "failed",
  "cancelled",
] as const;
export type LifecycleOperationState = (typeof LIFECYCLE_OPERATION_STATES)[number];

export const LEGAL_HOLD_STATES = ["active", "expired", "released"] as const;
export type LegalHoldState = (typeof LEGAL_HOLD_STATES)[number];

export const ARTIFACT_PURPOSES = [
  "movement-prefetch",
  "movement-final",
  "backup",
  "archive",
  "export",
  "restore-test",
] as const;
export type ArtifactPurpose = (typeof ARTIFACT_PURPOSES)[number];

export const ARTIFACT_RECORD_STATES = [
  "staging",
  "published",
  "available",
  "expired",
  "purge-pending",
  "purged",
  "failed",
] as const;
export type ArtifactRecordState = (typeof ARTIFACT_RECORD_STATES)[number];

export const ARTIFACT_KINDS = [
  "sqlite-database-image",
  "sqlite-logical-export",
  "postgres-copy-bundle",
  "postgres-schema-dump",
  "jsonl-table-bundle",
] as const;
export type ArtifactKind = (typeof ARTIFACT_KINDS)[number];

export const ARTIFACT_ENGINES = ["sqlite", "postgres"] as const;
export type ArtifactEngine = (typeof ARTIFACT_ENGINES)[number];

export const ARTIFACT_COVERAGES = [
  "prefetch-nonauthoritative",
  "consistent-snapshot",
  "complete-post-freeze",
  "archive-point",
  "export-snapshot",
] as const;
export type ArtifactCoverage = (typeof ARTIFACT_COVERAGES)[number];

export const ARTIFACT_COMPRESSIONS = ["none", "zstd"] as const;
export type ArtifactCompression = (typeof ARTIFACT_COMPRESSIONS)[number];

export const DOWNLOAD_GRANT_STATES = ["active", "expired", "revoked", "exhausted", "purged"] as const;
export type DownloadGrantState = (typeof DOWNLOAD_GRANT_STATES)[number];

export const DOWNLOAD_GRANT_DELIVERIES = ["application-mediated", "signed-url"] as const;
export type DownloadGrantDelivery = (typeof DOWNLOAD_GRANT_DELIVERIES)[number];

export const INVENTORY_OWNERSHIPS = ["tenant", "shared-reference", "internal", "derived"] as const;
export type InventoryOwnership = (typeof INVENTORY_OWNERSHIPS)[number];

export const ERASURE_SCOPES = ["tenant", "data-subject"] as const;
export type ErasureScope = (typeof ERASURE_SCOPES)[number];

export const ERASURE_STATES = [
  "pending",
  "approved",
  "quiescing",
  "deleting",
  "propagating",
  "completed",
  "blocked",
  "failed",
  "cancelled",
] as const;
export type ErasureState = (typeof ERASURE_STATES)[number];

export const COPY_CLASSES = [
  "primary",
  "quarantine",
  "transfer-artifact",
  "backup-artifact",
  "archive-artifact",
  "export-artifact",
  "download-cache",
  "replica",
  "object-version",
  "control-plane",
  "control-plane-backup",
  "log-trace",
  "delivered-copy",
] as const;
export type CopyClass = (typeof COPY_CLASSES)[number];

export const COPY_PROPAGATION_STATES = [
  "pending",
  "in-progress",
  "completed",
  "blocked",
  "not-applicable",
  "retention-exception",
] as const;
export type CopyPropagationState = (typeof COPY_PROPAGATION_STATES)[number];

export const PLACEMENT_NAMESPACE_STATES = ["active", "frozen", "retired"] as const;
export type PlacementNamespaceState = (typeof PLACEMENT_NAMESPACE_STATES)[number];

export const PHYSICAL_SHARD_STATES = ["planned", "provisioning", "active", "deleting", "retired"] as const;
export type PhysicalShardState = (typeof PHYSICAL_SHARD_STATES)[number];

export const INSTANCE_STATES = ["joining", "active", "draining", "offline", "decommissioned"] as const;
export type InstanceState = (typeof INSTANCE_STATES)[number];

export const SHARD_ASSIGNMENT_STATES = ["active", "redistributing", "draining", "inactive"] as const;
export type ShardAssignmentState = (typeof SHARD_ASSIGNMENT_STATES)[number];

export const PLACEMENT_STATES = [
  "inactive",
  "provisioning",
  "activating",
  "active",
  "moving-out",
  "moving-in",
  "quiesced",
  "restoring",
  "fenced",
  "deleting",
  "quarantined",
  "failed",
] as const;
export type PlacementState = (typeof PLACEMENT_STATES)[number];

export const DATA_READINESS_STATES = [
  "unknown",
  "local-ready",
  "copy-verified",
  "restore-verified",
  "handoff-closed",
] as const;
export type DataReadiness = (typeof DATA_READINESS_STATES)[number];

export const MOVEMENT_KINDS = [
  "rebalance",
  "scale-in",
  "scale-out",
  "operator-move",
  "restore-failover",
  "hot-tenant-move",
  "same-storage-handoff",
] as const;
export type MovementKind = (typeof MOVEMENT_KINDS)[number];

export const SOURCE_PARTICIPATION_STATES = ["participating-source", "attested-source-death"] as const;
export type SourceParticipation = (typeof SOURCE_PARTICIPATION_STATES)[number];

export const MOVEMENT_STATES = [
  "planned",
  "initiated",
  "prefetching",
  "quiescing",
  "final-copying",
  "handoff-closing",
  "verifying",
  "switching",
  "completed",
  "aborting",
  "aborted",
  "blocked",
  "failed",
] as const;
export type MovementState = (typeof MOVEMENT_STATES)[number];

export const REDISTRIBUTION_PLAN_STATES = ["planned", "executing", "completed", "aborted", "failed"] as const;
export type RedistributionPlanState = (typeof REDISTRIBUTION_PLAN_STATES)[number];

export const SHARD_MOVEMENT_BATCH_STATES = [
  "planned",
  "executing",
  "completing",
  "committed",
  "aborting",
  "aborted",
  "failed",
] as const;
export type ShardMovementBatchState = (typeof SHARD_MOVEMENT_BATCH_STATES)[number];

export const SCHEMA_UNIT_SCOPES = [
  "sqlite-database",
  "sqlite-physical-shard",
  "postgres-query-shared",
  "postgres-schema",
] as const;
export type SchemaUnitScope = (typeof SCHEMA_UNIT_SCOPES)[number];

export const SCHEMA_UNIT_STATES = [
  "pending",
  "claimed",
  "reconciling",
  "verifying",
  "current",
  "failed-retryable",
  "failed-final",
  "blocked",
] as const;
export type SchemaUnitState = (typeof SCHEMA_UNIT_STATES)[number];

export const ATTESTATION_KINDS = [
  "operator-approved",
  "orchestrator-deleted",
  "storage-detached",
  "instance-terminated",
  "heartbeat-timeout-suspect",
] as const;
export type AttestationKind = (typeof ATTESTATION_KINDS)[number];

export const AUDIT_OUTCOMES = ["success", "failure", "denied"] as const;
export type AuditOutcome = (typeof AUDIT_OUTCOMES)[number];

export const AUDIT_PRIVACY_CLASSES = ["public-operational", "control-plane-confidential", "privileged"] as const;
export type AuditPrivacyClass = (typeof AUDIT_PRIVACY_CLASSES)[number];

/** Canonical record durations are signed int64 nanoseconds in the TypeScript binding. */
export type DurationNanoseconds = bigint;

export interface TenantRecord {
  readonly tenantId?: TenantId;
  readonly tenantKey: TenantKey;
  readonly isolation: IsolationMode;
  readonly state: TenantLifecycleState;
  readonly namespaceId?: string;
  readonly databaseId?: DatabaseId;
  readonly shardId?: VirtualShardId;
  readonly physicalShardIndex?: PhysicalShardIndex;
  readonly schemaName?: string;
  readonly schemaUnitId?: SchemaUnitId;
  readonly retentionClass?: string;
  readonly retentionUntil?: UtcTimestamp;
  readonly legalHoldId?: string;
  readonly lifecycleGeneration: bigint;
  readonly createdAt: UtcTimestamp;
  readonly updatedAt: UtcTimestamp;
  readonly recordVersion: bigint;
}

export interface LifecycleOperationRecord {
  readonly operationId: string;
  readonly idempotencyKey: string;
  readonly tenantKey: TenantKey;
  readonly tenantIdHash?: string;
  readonly kind: LifecycleOperationKind;
  readonly state: LifecycleOperationState;
  readonly priorTenantState?: TenantLifecycleState;
  readonly targetTenantState?: TenantLifecycleState;
  readonly artifactIds?: readonly string[];
  readonly checkpoint?: JsonObject;
  readonly errorCode?: string;
  readonly actorRef: string;
  readonly reason: string;
  readonly approvalRef?: string;
  readonly createdAt: UtcTimestamp;
  readonly updatedAt: UtcTimestamp;
  readonly completedAt?: UtcTimestamp;
  readonly recordVersion: bigint;
}

export interface RetentionPolicy {
  readonly retentionClass: string;
  readonly movementArtifactRetention: DurationNanoseconds;
  readonly quarantineRetention: DurationNanoseconds;
  readonly backupRetention: DurationNanoseconds;
  readonly archiveRetention: DurationNanoseconds;
  readonly exportRetention: DurationNanoseconds;
  readonly downloadGrantTtl: DurationNanoseconds;
  readonly privacyTombstoneRetention: DurationNanoseconds;
  readonly requireExplicitProductionReview: boolean;
  readonly recordVersion: bigint;
}

export interface LegalHold {
  readonly legalHoldId: string;
  readonly tenantKey?: TenantKey;
  readonly scope: string;
  readonly authorityRef: string;
  readonly reason: string;
  readonly createdAt: UtcTimestamp;
  readonly expiresAt: UtcTimestamp;
  readonly state: LegalHoldState;
  readonly recordVersion: bigint;
}

export interface ArtifactLocator {
  /** Legacy TypeScript discriminator/URI. New object-storage locators also carry the canonical flat fields below. */
  readonly kind?: string;
  readonly uri?: string;
  readonly objectVersion?: string;
  /** Canonical cross-language object locator fields (Go-compatible flat shape). */
  readonly transport?: string;
  readonly backend?: string;
  readonly artifactId?: string;
  readonly key?: string;
  readonly versionId?: string;
  readonly manifestKey?: string;
  readonly manifestVersionId?: string;
  readonly metadata?: JsonObject;
}

export interface ArtifactRecord {
  readonly artifactId: string;
  readonly tenantKey?: TenantKey;
  readonly databaseId?: DatabaseId;
  readonly purpose: ArtifactPurpose;
  readonly coverage?: ArtifactCoverage;
  readonly state: ArtifactRecordState;
  readonly locator: ArtifactLocator;
  readonly manifestSha256: string;
  readonly storedByteLength?: bigint;
  readonly storedSha256?: string;
  readonly retentionClass: string;
  readonly retainUntil?: UtcTimestamp;
  readonly legalHoldId?: string;
  readonly createdAt: UtcTimestamp;
  readonly validatedAt?: UtcTimestamp;
  readonly purgedAt?: UtcTimestamp;
  readonly recordVersion: bigint;
}

export interface ArtifactEncryption {
  readonly algorithm: "AES-256-GCM";
  readonly keyId: string;
  readonly wrappedDataKey: string;
  readonly nonce: string;
  readonly aadProfile: "tdba1-v1";
}

export interface TableArtifactEntry {
  readonly table: string;
  readonly tenantKeyColumn?: string;
  readonly exportOrder: number;
  readonly eraseOrder: number;
  readonly rowCount: bigint;
  readonly byteLength: bigint;
  readonly checksumSha256: string;
  readonly foreignKeys: readonly JsonObject[];
  readonly includeInArtifact: boolean;
  readonly exclusionReason?: string;
}

export interface SharedDependencyEntry {
  readonly kind: "extension" | "type" | "function" | "sequence" | "shared-reference-table";
  readonly name: string;
  readonly ownership: "shared" | "tenant" | "internal";
  readonly version?: string;
  readonly requiredForRestore: boolean;
  readonly metadata?: JsonObject;
}

export interface TenantArtifactManifestHeader {
  readonly formatVersion: 1;
  readonly envelope: "tdba1";
  readonly artifactId: string;
  readonly purpose: ArtifactPurpose;
  readonly artifactKind: ArtifactKind;
  readonly engine: ArtifactEngine;
  readonly isolation: IsolationMode;
  readonly tenantKey?: TenantKey;
  readonly databaseId?: DatabaseId;
  readonly schemaName?: string;
  readonly shardId?: VirtualShardId;
  readonly sourceInstanceId?: InstanceId;
  readonly sourceOwnerEpoch?: bigint;
  readonly movementId?: string;
  readonly writeFenceId?: string;
  readonly writeFenceSequence?: bigint;
  readonly backupSequence?: bigint;
  readonly coverage: ArtifactCoverage;
  readonly schemaUnitId?: SchemaUnitId;
  readonly targetSchemaVersion?: bigint;
  readonly appliedSchemaVersion?: bigint;
  readonly schemaFingerprint?: SchemaFingerprint;
  readonly sqliteApplicationId?: number;
  readonly tenantDbMetadataVersion?: bigint;
  readonly tableManifest?: readonly TableArtifactEntry[];
  readonly sharedDependencyManifest?: readonly SharedDependencyEntry[];
  readonly payloadMediaType: string;
  readonly compression: ArtifactCompression;
  readonly encryption?: ArtifactEncryption;
  readonly payloadByteLength: bigint;
  readonly payloadSha256?: string;
  readonly createdAt: UtcTimestamp;
}

export interface TenantArtifactManifest extends TenantArtifactManifestHeader {
  readonly storedByteLength: bigint;
  readonly storedSha256: string;
}

export interface DownloadGrant {
  readonly grantId: string;
  readonly exportId: string;
  readonly tenantKey: TenantKey;
  readonly state: DownloadGrantState;
  readonly requesterRef: string;
  readonly delivery: DownloadGrantDelivery;
  readonly expiresAt: UtcTimestamp;
  readonly maxDownloads?: number;
  readonly downloadCount: number;
  readonly createdAt: UtcTimestamp;
  readonly lastDownloadedAt?: UtcTimestamp;
  readonly revokedAt?: UtcTimestamp;
  readonly recordVersion: bigint;
}

export interface TenantDataInventoryTable {
  readonly table: string;
  readonly tenantKeyColumn: string;
  readonly ownership: InventoryOwnership;
  readonly includeInTenantExport: boolean;
  readonly exportOrder: number;
  readonly eraseOrder: number;
  readonly foreignKeys: readonly JsonObject[];
  readonly piiColumns?: readonly string[];
  readonly exclusionReason?: string;
}

export interface TenantDataInventory {
  readonly inventoryVersion: string;
  readonly tables: readonly TenantDataInventoryTable[];
  readonly externalObjectRefs?: readonly JsonObject[];
}

export interface LegalException {
  readonly type: string;
  readonly authorityRef: string;
  readonly expiresAt: UtcTimestamp;
}

export interface CopyPropagationEntry {
  readonly state: CopyPropagationState;
  readonly evidenceRef?: string;
  readonly retentionExceptionExpiresAt?: UtcTimestamp;
  readonly updatedAt?: UtcTimestamp;
}

export type CopyPropagation = Partial<Record<CopyClass, CopyPropagationEntry>>;

export interface ErasureRecord {
  readonly erasureId: string;
  readonly tenantKey?: TenantKey;
  readonly dataSubjectRef?: string;
  readonly scope: ErasureScope;
  readonly state: ErasureState;
  readonly legalException?: LegalException;
  readonly requestedAt: UtcTimestamp;
  readonly dueAt: UtcTimestamp;
  readonly copyPropagation: CopyPropagation;
  readonly suppressionRequiredUntil: UtcTimestamp;
  readonly evidenceHash?: string;
  readonly completedAt?: UtcTimestamp;
  readonly recordVersion: bigint;
}

export interface PlacementNamespace {
  readonly namespaceId: string;
  readonly virtualShardCount: number;
  readonly queryPhysicalShardGroupSize: number;
  readonly hashAlgorithm: "sha256-first8be-mod-v";
  readonly hashVersion: 1;
  readonly state: PlacementNamespaceState;
  readonly createdAt: UtcTimestamp;
  readonly recordVersion: bigint;
}

export interface PhysicalShardRecord {
  readonly namespaceId: string;
  readonly physicalShardIndex: PhysicalShardIndex;
  readonly databaseId: DatabaseId;
  readonly firstShardId: VirtualShardId;
  readonly shardCount: number;
  readonly state: PhysicalShardState;
  readonly schemaUnitId: SchemaUnitId;
  readonly createdAt: UtcTimestamp;
  readonly updatedAt: UtcTimestamp;
  readonly recordVersion: bigint;
}

export interface InstanceRecord {
  readonly instanceId: InstanceId;
  readonly incarnationId: IncarnationId;
  readonly state: InstanceState;
  readonly storageAffinity: string;
  readonly capacityWeight?: number;
  readonly endpoint?: string;
  readonly startedAt: UtcTimestamp;
  readonly lastHeartbeatAt?: UtcTimestamp;
  readonly metadata?: JsonObject;
  readonly recordVersion: bigint;
}

export interface ShardAssignment {
  readonly namespaceId: string;
  readonly shardId: VirtualShardId;
  readonly ownerInstanceId: InstanceId;
  readonly state: ShardAssignmentState;
  readonly generation: bigint;
  readonly targetInstanceId?: InstanceId;
  readonly activeBatchId?: string;
  readonly updatedAt: UtcTimestamp;
  readonly recordVersion: bigint;
}

export interface PlacementRecord {
  readonly databaseId: DatabaseId;
  readonly tenantKey?: TenantKey;
  readonly shardId: VirtualShardId;
  readonly physicalShardIndex?: PhysicalShardIndex;
  readonly ownerInstanceId: InstanceId;
  readonly ownerEpoch: bigint;
  /** Monotonic placement-authority generation assigned by ownership/redistribution/rebuild workflows. */
  readonly placementGeneration?: bigint;
  readonly state: PlacementState;
  readonly dataReadiness: DataReadiness;
  readonly targetInstanceId?: InstanceId;
  readonly activeMovementId?: string;
  readonly activationBarrierBatchId?: string;
  readonly writeFenceId?: string;
  readonly writeFenceSequence?: bigint;
  readonly schemaFreezeId?: string;
  readonly storageUri: string;
  readonly schemaFingerprint?: SchemaFingerprint;
  /** Durable registry-loss recovery/quarantine evidence when this record was reconstructed or ambiguous. */
  readonly recoveryEvidence?: JsonObject;
  readonly recordVersion: bigint;
  readonly updatedAt: UtcTimestamp;
}

export interface MovementRecord {
  readonly movementId: string;
  readonly idempotencyKey: string;
  readonly databaseId: DatabaseId;
  readonly shardId: VirtualShardId;
  readonly batchId?: string;
  readonly kind: MovementKind;
  readonly sourceInstanceId: InstanceId;
  readonly targetInstanceId: InstanceId;
  readonly sourceOwnerEpoch: bigint;
  readonly sourceParticipation: SourceParticipation;
  readonly state: MovementState;
  readonly schemaFreezeId?: string;
  readonly writeFenceId?: string;
  readonly prefetchArtifactId?: string;
  readonly finalArtifactId?: string;
  readonly bytesCopied?: bigint;
  readonly errorCode?: string;
  readonly evidence?: JsonObject;
  readonly createdAt: UtcTimestamp;
  readonly updatedAt: UtcTimestamp;
  readonly recordVersion: bigint;
}

export interface RedistributionPlan {
  readonly planId: string;
  readonly namespaceId: string;
  readonly state: RedistributionPlanState;
  readonly membershipSnapshot: JsonObject;
  readonly batchIds: readonly string[];
  readonly reason: string;
  readonly createdAt: UtcTimestamp;
  readonly updatedAt: UtcTimestamp;
  readonly recordVersion: bigint;
}

export interface ShardMovementBatchItem {
  readonly databaseId: DatabaseId;
  readonly movementId?: string;
  readonly state: string;
  readonly directProvisioned: boolean;
}

export interface ShardMovementBatch {
  readonly batchId: string;
  readonly planId: string;
  readonly firstShardId: VirtualShardId;
  readonly shardCount: number;
  readonly sourceInstanceId: InstanceId;
  readonly targetInstanceId: InstanceId;
  readonly assignmentGeneration: bigint;
  readonly state: ShardMovementBatchState;
  readonly items: readonly ShardMovementBatchItem[];
  readonly createdAt: UtcTimestamp;
  readonly updatedAt: UtcTimestamp;
  readonly recordVersion: bigint;
}

export interface SchemaUnitRecord {
  readonly schemaUnitId: SchemaUnitId;
  readonly engine: ArtifactEngine;
  readonly scope: SchemaUnitScope;
  readonly databaseId?: DatabaseId;
  readonly tenantKey?: TenantKey;
  readonly schemaName?: string;
  readonly targetSchemaVersion: bigint;
  readonly appliedSchemaVersion?: bigint;
  readonly minimumToleratedSchemaVersion: bigint;
  readonly schemaFingerprint?: SchemaFingerprint;
  readonly state: SchemaUnitState;
  readonly claimedBy?: string;
  readonly claimToken?: string;
  readonly claimExpiresAt?: UtcTimestamp;
  readonly attempts: number;
  readonly lastError?: string;
  readonly updatedAt: UtcTimestamp;
  readonly recordVersion: bigint;
}

export interface AttestationEvidence {
  readonly kind: AttestationKind;
  readonly authorityRef: string;
  readonly proofRef?: string;
  readonly createdAt: UtcTimestamp;
  readonly expiresAt?: UtcTimestamp;
  readonly reversible: boolean;
}

export interface AuditEvent {
  readonly eventId: string;
  readonly eventType: string;
  readonly actorRef: string;
  readonly tenantKey?: TenantKey;
  readonly operationId?: string;
  readonly artifactId?: string;
  readonly outcome: AuditOutcome;
  readonly reason?: string;
  readonly evidenceHash?: string;
  readonly createdAt: UtcTimestamp;
  readonly privacyClass: AuditPrivacyClass;
}

export type RecordValidationReason =
  | "invalid-document"
  | "unknown-field"
  | "missing-field"
  | "invalid-field-type"
  | "invalid-field-value";

export class RecordValidationError extends Error {
  readonly kind = "invalid-record";
  readonly reason: RecordValidationReason;
  readonly recordType: string;
  readonly fieldPath: string | undefined;

  constructor(recordType: string, reason: RecordValidationReason, message: string, fieldPath?: string) {
    super(fieldPath === undefined ? `${recordType}: ${message}` : `${recordType}.${fieldPath}: ${message}`);
    this.name = "RecordValidationError";
    this.reason = reason;
    this.recordType = recordType;
    this.fieldPath = fieldPath;
  }
}

type FieldSpec =
  | { readonly type: "string"; readonly minLength?: number }
  | { readonly type: "boolean" }
  | { readonly type: "integer"; readonly min?: number; readonly max?: number }
  | { readonly type: "number" }
  | { readonly type: "bigint" }
  | { readonly type: "timestamp" }
  | { readonly type: "enum"; readonly values: readonly string[] }
  | { readonly type: "object" }
  | { readonly type: "array"; readonly element?: FieldSpec }
  | { readonly type: "json" }
  | { readonly type: "tenantId" }
  | { readonly type: "tenantKey" }
  | { readonly type: "databaseId" }
  | { readonly type: "uuidv7" }
  | { readonly type: "schemaFingerprint" }
  | { readonly type: "schemaUnitId" }

type RecordFields = { readonly [fieldName: string]: FieldSpec };

export interface RecordCodec<T> {
  readonly recordType: string;
  readonly fields: readonly string[];
  readonly requiredFields: readonly string[];
  serialize(record: T): JsonObject;
  deserialize(document: unknown): T;
}

const INT64_MIN = -(1n << 63n);
const INT64_MAX = (1n << 63n) - 1n;
const INT64_DECIMAL_PATTERN = /^(?:0|-?[1-9]\d*)$/;

function isObjectDocument(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function validateInt64Range(value: bigint, recordType: string, field: string): bigint {
  if (value < INT64_MIN || value > INT64_MAX) {
    throw new RecordValidationError(recordType, "invalid-field-value", "signed int64 value is out of range", field);
  }
  return value;
}

function ensureCanonicalJsonValue(value: unknown, recordType: string, field: string): JsonValue {
  try {
    canonicalJson(value as JsonValue);
  } catch (error) {
    throw new RecordValidationError(
      recordType,
      "invalid-field-value",
      error instanceof Error ? error.message : "value is not canonicalizable JSON",
      field,
    );
  }
  return value as JsonValue;
}

function deserializeField(spec: FieldSpec, value: unknown, recordType: string, field: string): unknown {
  switch (spec.type) {
    case "string":
      if (typeof value !== "string") {
        throw new RecordValidationError(recordType, "invalid-field-type", "expected string", field);
      }
      if (value.length < (spec.minLength ?? 0)) {
        throw new RecordValidationError(recordType, "invalid-field-value", "string must not be empty", field);
      }
      return value;
    case "boolean":
      if (typeof value !== "boolean") {
        throw new RecordValidationError(recordType, "invalid-field-type", "expected boolean", field);
      }
      return value;
    case "integer":
      if (!Number.isSafeInteger(value)) {
        throw new RecordValidationError(recordType, "invalid-field-type", "expected safe integer", field);
      }
      if ((spec.min !== undefined && (value as number) < spec.min) || (spec.max !== undefined && (value as number) > spec.max)) {
        throw new RecordValidationError(recordType, "invalid-field-value", `integer outside [${spec.min ?? "-infinity"},${spec.max ?? "infinity"}]`, field);
      }
      return value;
    case "number":
      if (typeof value !== "number" || !Number.isFinite(value) || Object.is(value, -0)) {
        throw new RecordValidationError(recordType, "invalid-field-type", "expected finite non-negative-zero number", field);
      }
      if (Number.isInteger(value) && Math.abs(value) > Number.MAX_SAFE_INTEGER) {
        throw new RecordValidationError(recordType, "invalid-field-type", "integer numbers outside the exact safe-integer range are not canonical control-plane values", field);
      }
      return value;
    case "bigint": {
      if (typeof value !== "string" || !INT64_DECIMAL_PATTERN.test(value)) {
        throw new RecordValidationError(recordType, "invalid-field-type", "expected canonical decimal string for signed int64", field);
      }
      return validateInt64Range(BigInt(value), recordType, field);
    }
    case "timestamp":
      if (typeof value !== "string") {
        throw new RecordValidationError(recordType, "invalid-field-type", "expected timestamp string", field);
      }
      try {
        return parseUtcTimestamp(value);
      } catch (error) {
        throw new RecordValidationError(recordType, "invalid-field-value", error instanceof Error ? error.message : "invalid timestamp", field);
      }
    case "enum":
      if (typeof value !== "string") {
        throw new RecordValidationError(recordType, "invalid-field-type", "expected string enum value", field);
      }
      if (!spec.values.includes(value)) {
        throw new RecordValidationError(recordType, "invalid-field-value", `expected one of ${spec.values.join(", ")}`, field);
      }
      return value;
    case "object":
      if (!isObjectDocument(value)) {
        throw new RecordValidationError(recordType, "invalid-field-type", "expected object", field);
      }
      return ensureCanonicalJsonValue(value, recordType, field);
    case "array":
      if (!Array.isArray(value)) {
        throw new RecordValidationError(recordType, "invalid-field-type", "expected array", field);
      }
      if (spec.element !== undefined) {
        return value.map((element) => deserializeField(spec.element as FieldSpec, element, recordType, field));
      }
      return ensureCanonicalJsonValue(value, recordType, field);
    case "json":
      return ensureCanonicalJsonValue(value, recordType, field);
    case "tenantId":
      if (typeof value !== "string") {
        throw new RecordValidationError(recordType, "invalid-field-type", "expected string", field);
      }
      try {
        return parseTenantId(value);
      } catch (error) {
        throw new RecordValidationError(recordType, "invalid-field-value", error instanceof Error ? error.message : "invalid TenantId", field);
      }
    case "tenantKey":
      if (typeof value !== "string") {
        throw new RecordValidationError(recordType, "invalid-field-type", "expected string", field);
      }
      try {
        return parseTenantKey(value);
      } catch (error) {
        throw new RecordValidationError(recordType, "invalid-field-value", error instanceof Error ? error.message : "invalid TenantKey", field);
      }
    case "databaseId":
      if (typeof value !== "string") {
        throw new RecordValidationError(recordType, "invalid-field-type", "expected string", field);
      }
      try {
        return parseDatabaseId(value);
      } catch (error) {
        throw new RecordValidationError(recordType, "invalid-field-value", error instanceof Error ? error.message : "invalid DatabaseId", field);
      }
    case "uuidv7":
      if (typeof value !== "string") {
        throw new RecordValidationError(recordType, "invalid-field-type", "expected string", field);
      }
      try {
        return parseUuidV7(value, field);
      } catch (error) {
        throw new RecordValidationError(recordType, "invalid-field-value", error instanceof Error ? error.message : "invalid UUIDv7", field);
      }
    case "schemaFingerprint":
      if (typeof value !== "string") {
        throw new RecordValidationError(recordType, "invalid-field-type", "expected string", field);
      }
      try {
        return parseSchemaFingerprint(value);
      } catch (error) {
        throw new RecordValidationError(recordType, "invalid-field-value", error instanceof Error ? error.message : "invalid SchemaFingerprint", field);
      }
    case "schemaUnitId":
      if (typeof value !== "string") {
        throw new RecordValidationError(recordType, "invalid-field-type", "expected string", field);
      }
      try {
        return parseSchemaUnitId(value);
      } catch (error) {
        throw new RecordValidationError(recordType, "invalid-field-value", error instanceof Error ? error.message : "invalid SchemaUnitId", field);
      }
  }
}

function serializeField(spec: FieldSpec, value: unknown, recordType: string, field: string): JsonValue {
  switch (spec.type) {
    case "bigint":
      if (typeof value !== "bigint") {
        throw new RecordValidationError(recordType, "invalid-field-type", "internal value must be bigint for signed int64 field", field);
      }
      return validateInt64Range(value, recordType, field).toString();
    case "integer":
    case "number":
    case "boolean":
    case "string":
    case "enum":
    case "tenantId":
    case "tenantKey":
    case "databaseId":
    case "uuidv7":
    case "schemaFingerprint":
    case "schemaUnitId":
    case "timestamp": {
      const deserialized = deserializeField(spec, value, recordType, field);
      return deserialized as JsonValue;
    }
    case "array":
      if (!Array.isArray(value)) {
        throw new RecordValidationError(recordType, "invalid-field-type", "expected array", field);
      }
      if (spec.element !== undefined) {
        return value.map((element) => serializeField(spec.element as FieldSpec, element, recordType, field)) as JsonValue;
      }
      return ensureCanonicalJsonValue(value, recordType, field);
    case "object":
    case "json":
      return ensureCanonicalJsonValue(value, recordType, field);
  }
}

type RecordPostValidator<T> = (record: T) => void;

function createRecordCodec<T>(
  recordType: string,
  fields: RecordFields,
  requiredFields: readonly string[],
  postValidate?: RecordPostValidator<T>,
): RecordCodec<T> {
  const fieldNames = Object.keys(fields);
  for (const required of requiredFields) {
    if (!(required in fields)) {
      throw new Error(`record codec ${recordType} declares unknown required field ${required}`);
    }
  }
  return {
    recordType,
    fields: fieldNames,
    requiredFields,
    serialize(record: T): JsonObject {
      if (!isObjectDocument(record)) {
        throw new RecordValidationError(recordType, "invalid-document", "record must be an object");
      }
      const result: Record<string, JsonValue> = {};
      for (const key of Object.keys(record)) {
        if (!(key in fields)) {
          throw new RecordValidationError(recordType, "unknown-field", `unknown field ${JSON.stringify(key)}`, key);
        }
      }
      for (const required of requiredFields) {
        if ((record as Record<string, unknown>)[required] === undefined) {
          throw new RecordValidationError(recordType, "missing-field", `required field ${required} is missing`, required);
        }
      }
      for (const [field, spec] of Object.entries(fields)) {
        const value = (record as Record<string, unknown>)[field];
        if (value !== undefined) {
          result[field] = serializeField(spec, value, recordType, field);
        }
      }
      postValidate?.(record);
      return result;
    },
    deserialize(document: unknown): T {
      if (!isObjectDocument(document)) {
        throw new RecordValidationError(recordType, "invalid-document", "wire document must be an object");
      }
      for (const key of Object.keys(document)) {
        if (!(key in fields)) {
          throw new RecordValidationError(recordType, "unknown-field", `unknown field ${JSON.stringify(key)}`, key);
        }
      }
      for (const required of requiredFields) {
        if (!(required in document) || document[required] === undefined) {
          throw new RecordValidationError(recordType, "missing-field", `required field ${required} is missing`, required);
        }
      }
      const result: Record<string, unknown> = {};
      for (const [field, spec] of Object.entries(fields)) {
        const value = document[field];
        if (value !== undefined) {
          result[field] = deserializeField(spec, value, recordType, field);
        }
      }
      const typedResult = result as T;
      postValidate?.(typedResult);
      return typedResult;
    },
  };
}

function enumSpec(values: readonly string[]): FieldSpec {
  return { type: "enum", values };
}

const stringField: FieldSpec = { type: "string", minLength: 1 };
const optionalStringField: FieldSpec = { type: "string" };
const booleanField: FieldSpec = { type: "boolean" };
const bigintField: FieldSpec = { type: "bigint" };
const timestampField: FieldSpec = { type: "timestamp" };
const objectField: FieldSpec = { type: "object" };
const arrayField: FieldSpec = { type: "array" };
const uuidV7ArrayField: FieldSpec = { type: "array", element: { type: "uuidv7" } };
const objectArrayField: FieldSpec = { type: "array", element: { type: "object" } };
const integerField: FieldSpec = { type: "integer", min: 0 };
const tenantIdField: FieldSpec = { type: "tenantId" };
const tenantKeyField: FieldSpec = { type: "tenantKey" };
const databaseIdField: FieldSpec = { type: "databaseId" };
const uuidV7Field: FieldSpec = { type: "uuidv7" };
const schemaFingerprintField: FieldSpec = { type: "schemaFingerprint" };
const schemaUnitIdField: FieldSpec = { type: "schemaUnitId" };
const errorCodeField: FieldSpec = enumSpec(ERROR_CODES);
const physicalShardIndexField: FieldSpec = { type: "integer", min: 0, max: MAX_PHYSICAL_SHARD_INDEX };

function validateTenantRecordCrossFields(record: TenantRecord): void {
  if (record.state !== "erased" && record.tenantId === undefined) {
    throw new RecordValidationError("TenantRecord", "missing-field", "tenantId is required except in minimized erased tombstones", "tenantId");
  }
  if (record.isolation === "sqlite-database" && record.databaseId === undefined) {
    throw new RecordValidationError("TenantRecord", "missing-field", "databaseId is required for sqlite-database", "databaseId");
  }
  if (record.isolation === "sqlite-database" && record.databaseId !== undefined && !isGeneratedSqliteDatabaseId(record.databaseId)) {
    throw new RecordValidationError("TenantRecord", "invalid-field-value", "databaseId must be dbt- plus 32 lowercase hex characters for sqlite-database", "databaseId");
  }
  if (record.isolation !== "sqlite-database" && record.databaseId !== undefined) {
    throw new RecordValidationError("TenantRecord", "invalid-field-value", "databaseId is forbidden unless isolation is sqlite-database", "databaseId");
  }
  if (record.isolation === "sqlite-query" && record.physicalShardIndex === undefined) {
    throw new RecordValidationError("TenantRecord", "missing-field", "physicalShardIndex is required for sqlite-query", "physicalShardIndex");
  }
  if (record.isolation !== "sqlite-query" && record.physicalShardIndex !== undefined) {
    throw new RecordValidationError("TenantRecord", "invalid-field-value", "physicalShardIndex is forbidden unless isolation is sqlite-query", "physicalShardIndex");
  }
  if (record.isolation !== "postgres-schema" && record.schemaName !== undefined) {
    throw new RecordValidationError("TenantRecord", "invalid-field-value", "schemaName is forbidden unless isolation is postgres-schema", "schemaName");
  }
}

function validatePlacementNamespaceCrossFields(record: PlacementNamespace): void {
  if (!isPowerOfTwo(record.virtualShardCount)) {
    throw new RecordValidationError("PlacementNamespace", "invalid-field-value", `virtualShardCount must be a power of two in [${MIN_VIRTUAL_SHARD_COUNT},${MAX_VIRTUAL_SHARD_COUNT}]`, "virtualShardCount");
  }
  if (!isPowerOfTwo(record.queryPhysicalShardGroupSize)) {
    throw new RecordValidationError("PlacementNamespace", "invalid-field-value", "queryPhysicalShardGroupSize must be a power of two in [1,64]", "queryPhysicalShardGroupSize");
  }
}

function validateShardGroupCount(recordType: string, shardCount: number): void {
  if (!isPowerOfTwo(shardCount) || shardCount < 1 || shardCount > 64) {
    throw new RecordValidationError(recordType, "invalid-field-value", "shardCount must be a power of two in [1,64]", "shardCount");
  }
}

function validatePhysicalShardRecordCrossFields(record: PhysicalShardRecord): void {
  validateShardGroupCount("PhysicalShardRecord", record.shardCount);
}

function validateShardMovementBatchCrossFields(record: ShardMovementBatch): void {
  validateShardMovementBatchItems(record);
}

function validateBase64UrlNoPadding(value: unknown, field: string, recordType: string): number {
  if (typeof value !== "string") {
    throw new RecordValidationError(recordType, "invalid-field-type", "expected string", `encryption.${field}`);
  }
  if (value.length === 0 || !/^[A-Za-z0-9_-]+$/.test(value) || value.length % 4 === 1) {
    throw new RecordValidationError(recordType, "invalid-field-value", `${field} must be non-empty base64url without padding`, `encryption.${field}`);
  }
  return Math.floor((value.length * 6) / 8);
}

function validateLegalExceptionCrossFields(legalException: unknown): void {
  if (legalException === undefined) {
    return;
  }
  if (!isObjectDocument(legalException)) {
    throw new RecordValidationError("ErasureRecord", "invalid-field-type", "legalException must be an object", "legalException");
  }
  const allowed = new Set(["type", "authorityRef", "expiresAt"]);
  for (const key of Object.keys(legalException)) {
    if (!allowed.has(key)) {
      throw new RecordValidationError("ErasureRecord", "unknown-field", `unknown field ${JSON.stringify(key)}`, `legalException.${key}`);
    }
  }
  for (const required of allowed) {
    if (legalException[required] === undefined) {
      throw new RecordValidationError("ErasureRecord", "missing-field", `required field ${required} is missing`, `legalException.${required}`);
    }
  }
  for (const field of ["type", "authorityRef"] as const) {
    if (typeof legalException[field] !== "string") {
      throw new RecordValidationError("ErasureRecord", "invalid-field-type", "expected string", `legalException.${field}`);
    }
    if (legalException[field].length === 0) {
      throw new RecordValidationError("ErasureRecord", "invalid-field-value", "string must not be empty", `legalException.${field}`);
    }
  }
  if (typeof legalException.expiresAt !== "string") {
    throw new RecordValidationError("ErasureRecord", "invalid-field-type", "expected timestamp string", "legalException.expiresAt");
  }
  try {
    parseUtcTimestamp(legalException.expiresAt);
  } catch (error) {
    throw new RecordValidationError("ErasureRecord", "invalid-field-value", error instanceof Error ? error.message : "invalid timestamp", "legalException.expiresAt");
  }
}

function validateNestedObjectShape(recordType: string, value: unknown, field: string, allowed: readonly string[], required: readonly string[]): JsonObject {
  if (!isObjectDocument(value)) {
    throw new RecordValidationError(recordType, "invalid-field-type", `${field} must be an object`, field);
  }
  const allowedSet = new Set(allowed);
  for (const key of Object.keys(value)) {
    if (!allowedSet.has(key)) {
      throw new RecordValidationError(recordType, "unknown-field", `unknown field ${JSON.stringify(key)}`, `${field}.${key}`);
    }
  }
  for (const key of required) {
    if (value[key] === undefined) {
      throw new RecordValidationError(recordType, "missing-field", `required field ${key} is missing`, `${field}.${key}`);
    }
  }
  return value as JsonObject;
}

function validateNestedNonEmptyString(recordType: string, object: JsonObject, key: string, field: string): void {
  if (typeof object[key] !== "string") {
    throw new RecordValidationError(recordType, "invalid-field-type", "expected string", `${field}.${key}`);
  }
  if ((object[key] as string).length === 0) {
    throw new RecordValidationError(recordType, "invalid-field-value", "string must not be empty", `${field}.${key}`);
  }
}

function validateCopyPropagationEntry(copyClass: CopyClass, entry: unknown): void {
  const field = `copyPropagation.${copyClass}`;
  const propagation = validateNestedObjectShape(
    "ErasureRecord",
    entry,
    field,
    ["state", "evidenceRef", "retentionExceptionExpiresAt", "updatedAt"],
    ["state"],
  );
  if (typeof propagation.state !== "string") {
    throw new RecordValidationError("ErasureRecord", "invalid-field-type", "expected string", `${field}.state`);
  }
  if (!COPY_PROPAGATION_STATES.includes(propagation.state as CopyPropagationState)) {
    throw new RecordValidationError("ErasureRecord", "invalid-field-value", "invalid copy propagation state", `${field}.state`);
  }
  if (propagation.evidenceRef !== undefined) {
    validateNestedNonEmptyString("ErasureRecord", propagation, "evidenceRef", field);
  }
  for (const key of ["retentionExceptionExpiresAt", "updatedAt"] as const) {
    if (propagation[key] !== undefined) {
      if (typeof propagation[key] !== "string") {
        throw new RecordValidationError("ErasureRecord", "invalid-field-type", "expected timestamp string", `${field}.${key}`);
      }
      try {
        parseUtcTimestamp(propagation[key]);
      } catch (error) {
        throw new RecordValidationError("ErasureRecord", "invalid-field-value", error instanceof Error ? error.message : "invalid timestamp", `${field}.${key}`);
      }
    }
  }
  if (propagation.state === "retention-exception") {
    if (propagation.evidenceRef === undefined) {
      throw new RecordValidationError("ErasureRecord", "missing-field", "retention-exception requires explicit legal/retention evidence", `${field}.evidenceRef`);
    }
    if (propagation.retentionExceptionExpiresAt === undefined) {
      throw new RecordValidationError("ErasureRecord", "missing-field", "retention-exception requires an absolute expiry", `${field}.retentionExceptionExpiresAt`);
    }
  }
}

function validateErasureRecordCrossFields(record: ErasureRecord): void {
  validateLegalExceptionCrossFields(record.legalException);
  if (!isObjectDocument(record.copyPropagation)) {
    throw new RecordValidationError("ErasureRecord", "invalid-field-type", "copyPropagation must be an object", "copyPropagation");
  }
  for (const [copyClass, entry] of Object.entries(record.copyPropagation)) {
    if (!COPY_CLASSES.includes(copyClass as CopyClass)) {
      throw new RecordValidationError("ErasureRecord", "invalid-field-value", "copyPropagation key must be a stable copy class", "copyPropagation");
    }
    validateCopyPropagationEntry(copyClass as CopyClass, entry);
  }
}

function validateTenantDataInventoryCrossFields(record: TenantDataInventory): void {
  const allowed = ["table", "tenantKeyColumn", "ownership", "includeInTenantExport", "exportOrder", "eraseOrder", "foreignKeys", "piiColumns", "exclusionReason"] as const;
  const required = ["table", "tenantKeyColumn", "ownership", "includeInTenantExport", "exportOrder", "eraseOrder", "foreignKeys"] as const;
  record.tables.forEach((tableValue, index) => {
    const field = `tables[${index}]`;
    const table = validateNestedObjectShape("TenantDataInventory", tableValue, field, allowed, required);
    validateNestedNonEmptyString("TenantDataInventory", table, "table", field);
    validateNestedNonEmptyString("TenantDataInventory", table, "tenantKeyColumn", field);
    if (typeof table.ownership !== "string") {
      throw new RecordValidationError("TenantDataInventory", "invalid-field-type", "expected string", `${field}.ownership`);
    }
    if (!INVENTORY_OWNERSHIPS.includes(table.ownership as InventoryOwnership)) {
      throw new RecordValidationError("TenantDataInventory", "invalid-field-value", "invalid inventory ownership", `${field}.ownership`);
    }
    if (typeof table.includeInTenantExport !== "boolean") {
      throw new RecordValidationError("TenantDataInventory", "invalid-field-type", "expected boolean", `${field}.includeInTenantExport`);
    }
    for (const key of ["exportOrder", "eraseOrder"] as const) {
      if (typeof table[key] !== "number" || !Number.isSafeInteger(table[key])) {
        throw new RecordValidationError("TenantDataInventory", "invalid-field-type", "expected safe integer", `${field}.${key}`);
      }
      if ((table[key] as number) < 0) {
        throw new RecordValidationError("TenantDataInventory", "invalid-field-value", "order must not be negative", `${field}.${key}`);
      }
    }
    if (!Array.isArray(table.foreignKeys)) {
      throw new RecordValidationError("TenantDataInventory", "invalid-field-type", "expected array", `${field}.foreignKeys`);
    }
    table.foreignKeys.forEach((foreignKey, foreignKeyIndex) => {
      if (!isObjectDocument(foreignKey)) {
        throw new RecordValidationError("TenantDataInventory", "invalid-field-type", "foreign key entry must be an object", `${field}.foreignKeys[${foreignKeyIndex}]`);
      }
    });
    if (table.piiColumns !== undefined) {
      if (!Array.isArray(table.piiColumns)) {
        throw new RecordValidationError("TenantDataInventory", "invalid-field-type", "expected array", `${field}.piiColumns`);
      }
      table.piiColumns.forEach((column, columnIndex) => {
        if (typeof column !== "string") {
          throw new RecordValidationError("TenantDataInventory", "invalid-field-type", "expected string", `${field}.piiColumns[${columnIndex}]`);
        }
        if (column.length === 0) {
          throw new RecordValidationError("TenantDataInventory", "invalid-field-value", "string must not be empty", `${field}.piiColumns[${columnIndex}]`);
        }
      });
    }
    if (table.exclusionReason !== undefined) {
      validateNestedNonEmptyString("TenantDataInventory", table, "exclusionReason", field);
    }
  });
}

function validateShardMovementBatchItems(record: ShardMovementBatch): void {
  validateShardGroupCount("ShardMovementBatch", record.shardCount);
  const allowed = ["databaseId", "movementId", "state", "directProvisioned"] as const;
  const required = ["databaseId", "state", "directProvisioned"] as const;
  record.items.forEach((itemValue, index) => {
    const field = `items[${index}]`;
    const item = validateNestedObjectShape("ShardMovementBatch", itemValue, field, allowed, required);
    try {
      parseDatabaseId(item.databaseId);
    } catch (error) {
      throw new RecordValidationError("ShardMovementBatch", "invalid-field-value", error instanceof Error ? error.message : "invalid DatabaseId", `${field}.databaseId`);
    }
    if (item.movementId !== undefined) {
      try {
        parseUuidV7(item.movementId, `${field}.movementId`);
      } catch (error) {
        throw new RecordValidationError("ShardMovementBatch", "invalid-field-value", error instanceof Error ? error.message : "invalid UUIDv7", `${field}.movementId`);
      }
    }
    validateNestedNonEmptyString("ShardMovementBatch", item, "state", field);
    if (typeof item.directProvisioned !== "boolean") {
      throw new RecordValidationError("ShardMovementBatch", "invalid-field-type", "expected boolean", `${field}.directProvisioned`);
    }
  });
}

function validateArtifactEncryptionCrossFields(recordType: string, encryption: unknown): void {
  if (encryption === undefined) {
    return;
  }
  if (!isObjectDocument(encryption)) {
    throw new RecordValidationError(recordType, "invalid-field-type", "encryption must be an object", "encryption");
  }
  const allowed = new Set(["algorithm", "keyId", "wrappedDataKey", "nonce", "aadProfile"]);
  for (const key of Object.keys(encryption)) {
    if (!allowed.has(key)) {
      throw new RecordValidationError(recordType, "unknown-field", `unknown field ${JSON.stringify(key)}`, `encryption.${key}`);
    }
  }
  for (const required of allowed) {
    if (encryption[required] === undefined) {
      throw new RecordValidationError(recordType, "missing-field", `required field ${required} is missing`, `encryption.${required}`);
    }
  }
  if (typeof encryption.algorithm !== "string" || typeof encryption.aadProfile !== "string") {
    throw new RecordValidationError(recordType, "invalid-field-type", "expected string", "encryption");
  }
  if (encryption.algorithm !== "AES-256-GCM" || encryption.aadProfile !== "tdba1-v1") {
    throw new RecordValidationError(recordType, "invalid-field-value", "unsupported artifact encryption algorithm or aadProfile", "encryption");
  }
  if (typeof encryption.keyId !== "string") {
    throw new RecordValidationError(recordType, "invalid-field-type", "expected string", "encryption.keyId");
  }
  if (encryption.keyId.length === 0) {
    throw new RecordValidationError(recordType, "invalid-field-value", "keyId must not be empty", "encryption.keyId");
  }
  validateBase64UrlNoPadding(encryption.wrappedDataKey, "wrappedDataKey", recordType);
  if (validateBase64UrlNoPadding(encryption.nonce, "nonce", recordType) !== 12) {
    throw new RecordValidationError(recordType, "invalid-field-value", "nonce must decode to 12 bytes", "encryption.nonce");
  }
}

function validateManifestCrossFields(recordType: string, record: TenantArtifactManifestHeader): void {
  if (record.payloadByteLength < 0n || ("storedByteLength" in record && (record as TenantArtifactManifest).storedByteLength < 0n)) {
    throw new RecordValidationError(recordType, "invalid-field-value", "byte lengths must not be negative");
  }
  validateArtifactEncryptionCrossFields(recordType, record.encryption);
  if (record.encryption !== undefined && record.payloadSha256 !== undefined) {
    throw new RecordValidationError(recordType, "invalid-field-value", "payloadSha256 must be omitted for encrypted artifacts", "payloadSha256");
  }
  if (record.encryption === undefined && record.payloadSha256 === undefined) {
    throw new RecordValidationError(recordType, "missing-field", "unencrypted artifacts must include payloadSha256", "payloadSha256");
  }
}

function validateTenantArtifactManifestHeaderCrossFields(record: TenantArtifactManifestHeader): void {
  validateManifestCrossFields("TenantArtifactManifestHeader", record);
}

function validateTenantArtifactManifestCrossFields(record: TenantArtifactManifest): void {
  validateManifestCrossFields("TenantArtifactManifest", record);
}

export const tenantRecordCodec = createRecordCodec<TenantRecord>(
  "TenantRecord",
  {
    tenantId: tenantIdField,
    tenantKey: tenantKeyField,
    isolation: enumSpec(ISOLATION_MODES),
    state: enumSpec(TENANT_LIFECYCLE_STATES),
    namespaceId: stringField,
    databaseId: databaseIdField,
    shardId: { type: "integer", min: 0, max: MAX_VIRTUAL_SHARD_ID },
    physicalShardIndex: physicalShardIndexField,
    schemaName: stringField,
    schemaUnitId: schemaUnitIdField,
    retentionClass: stringField,
    retentionUntil: timestampField,
    legalHoldId: stringField,
    lifecycleGeneration: bigintField,
    createdAt: timestampField,
    updatedAt: timestampField,
    recordVersion: bigintField,
  },
  ["tenantKey", "isolation", "state", "lifecycleGeneration", "createdAt", "updatedAt", "recordVersion"],
  validateTenantRecordCrossFields,
);

export const lifecycleOperationRecordCodec = createRecordCodec<LifecycleOperationRecord>(
  "LifecycleOperationRecord",
  {
    operationId: uuidV7Field,
    idempotencyKey: stringField,
    tenantKey: tenantKeyField,
    tenantIdHash: stringField,
    kind: enumSpec(LIFECYCLE_OPERATION_KINDS),
    state: enumSpec(LIFECYCLE_OPERATION_STATES),
    priorTenantState: enumSpec(TENANT_LIFECYCLE_STATES),
    targetTenantState: enumSpec(TENANT_LIFECYCLE_STATES),
    artifactIds: uuidV7ArrayField,
    checkpoint: objectField,
    errorCode: errorCodeField,
    actorRef: stringField,
    reason: optionalStringField,
    approvalRef: stringField,
    createdAt: timestampField,
    updatedAt: timestampField,
    completedAt: timestampField,
    recordVersion: bigintField,
  },
  ["operationId", "idempotencyKey", "tenantKey", "kind", "state", "actorRef", "reason", "createdAt", "updatedAt", "recordVersion"],
);

export const retentionPolicyCodec = createRecordCodec<RetentionPolicy>(
  "RetentionPolicy",
  {
    retentionClass: stringField,
    movementArtifactRetention: bigintField,
    quarantineRetention: bigintField,
    backupRetention: bigintField,
    archiveRetention: bigintField,
    exportRetention: bigintField,
    downloadGrantTtl: bigintField,
    privacyTombstoneRetention: bigintField,
    requireExplicitProductionReview: booleanField,
    recordVersion: bigintField,
  },
  [
    "retentionClass",
    "movementArtifactRetention",
    "quarantineRetention",
    "backupRetention",
    "archiveRetention",
    "exportRetention",
    "downloadGrantTtl",
    "privacyTombstoneRetention",
    "requireExplicitProductionReview",
    "recordVersion",
  ],
);

export const legalHoldCodec = createRecordCodec<LegalHold>(
  "LegalHold",
  {
    legalHoldId: stringField,
    tenantKey: tenantKeyField,
    scope: stringField,
    authorityRef: stringField,
    reason: optionalStringField,
    createdAt: timestampField,
    expiresAt: timestampField,
    state: enumSpec(LEGAL_HOLD_STATES),
    recordVersion: bigintField,
  },
  ["legalHoldId", "scope", "authorityRef", "reason", "createdAt", "expiresAt", "state", "recordVersion"],
);

export const artifactRecordCodec = createRecordCodec<ArtifactRecord>(
  "ArtifactRecord",
  {
    artifactId: uuidV7Field,
    tenantKey: tenantKeyField,
    databaseId: databaseIdField,
    purpose: enumSpec(ARTIFACT_PURPOSES),
    coverage: enumSpec(ARTIFACT_COVERAGES),
    state: enumSpec(ARTIFACT_RECORD_STATES),
    locator: objectField,
    manifestSha256: schemaFingerprintField,
    storedByteLength: bigintField,
    storedSha256: schemaFingerprintField,
    retentionClass: stringField,
    retainUntil: timestampField,
    legalHoldId: stringField,
    createdAt: timestampField,
    validatedAt: timestampField,
    purgedAt: timestampField,
    recordVersion: bigintField,
  },
  ["artifactId", "purpose", "state", "locator", "manifestSha256", "retentionClass", "createdAt", "recordVersion"],
);

const tenantArtifactManifestHeaderFields = {
  formatVersion: { type: "integer", min: 1, max: 1 } as FieldSpec,
  envelope: enumSpec(["tdba1"]),
  artifactId: uuidV7Field,
  purpose: enumSpec(ARTIFACT_PURPOSES),
  artifactKind: enumSpec(ARTIFACT_KINDS),
  engine: enumSpec(ARTIFACT_ENGINES),
  isolation: enumSpec(ISOLATION_MODES),
  tenantKey: tenantKeyField,
  databaseId: databaseIdField,
  schemaName: stringField,
  shardId: { type: "integer", min: 0, max: MAX_VIRTUAL_SHARD_ID } as FieldSpec,
  sourceInstanceId: stringField,
  sourceOwnerEpoch: bigintField,
  movementId: uuidV7Field,
  writeFenceId: uuidV7Field,
  writeFenceSequence: bigintField,
  backupSequence: bigintField,
  coverage: enumSpec(ARTIFACT_COVERAGES),
  schemaUnitId: schemaUnitIdField,
  targetSchemaVersion: bigintField,
  appliedSchemaVersion: bigintField,
  schemaFingerprint: schemaFingerprintField,
  sqliteApplicationId: { type: "integer", min: -2147483648, max: 2147483647 } as FieldSpec,
  tenantDbMetadataVersion: bigintField,
  tableManifest: objectArrayField,
  sharedDependencyManifest: objectArrayField,
  payloadMediaType: stringField,
  compression: enumSpec(ARTIFACT_COMPRESSIONS),
  encryption: objectField,
  payloadByteLength: bigintField,
  payloadSha256: schemaFingerprintField,
  createdAt: timestampField,
};

const tenantArtifactManifestRequiredFields = [
  "formatVersion",
  "envelope",
  "artifactId",
  "purpose",
  "artifactKind",
  "engine",
  "isolation",
  "coverage",
  "payloadMediaType",
  "compression",
  "payloadByteLength",
  "createdAt",
] as const;

export const tenantArtifactManifestHeaderCodec = createRecordCodec<TenantArtifactManifestHeader>(
  "TenantArtifactManifestHeader",
  tenantArtifactManifestHeaderFields,
  tenantArtifactManifestRequiredFields,
  validateTenantArtifactManifestHeaderCrossFields,
);

export const tenantArtifactManifestCodec = createRecordCodec<TenantArtifactManifest>(
  "TenantArtifactManifest",
  {
    ...tenantArtifactManifestHeaderFields,
    storedByteLength: bigintField,
    storedSha256: schemaFingerprintField,
  },
  [...tenantArtifactManifestRequiredFields, "storedByteLength", "storedSha256"],
  validateTenantArtifactManifestCrossFields,
);

export const downloadGrantCodec = createRecordCodec<DownloadGrant>(
  "DownloadGrant",
  {
    grantId: uuidV7Field,
    exportId: uuidV7Field,
    tenantKey: tenantKeyField,
    state: enumSpec(DOWNLOAD_GRANT_STATES),
    requesterRef: stringField,
    delivery: enumSpec(DOWNLOAD_GRANT_DELIVERIES),
    expiresAt: timestampField,
    maxDownloads: { type: "integer", min: 1 } as FieldSpec,
    downloadCount: integerField,
    createdAt: timestampField,
    lastDownloadedAt: timestampField,
    revokedAt: timestampField,
    recordVersion: bigintField,
  },
  ["grantId", "exportId", "tenantKey", "state", "requesterRef", "delivery", "expiresAt", "downloadCount", "createdAt", "recordVersion"],
);

export const tenantDataInventoryCodec = createRecordCodec<TenantDataInventory>(
  "TenantDataInventory",
  {
    inventoryVersion: stringField,
    tables: objectArrayField,
    externalObjectRefs: objectArrayField,
  },
  ["inventoryVersion", "tables"],
  validateTenantDataInventoryCrossFields,
);

export const erasureRecordCodec = createRecordCodec<ErasureRecord>(
  "ErasureRecord",
  {
    erasureId: uuidV7Field,
    tenantKey: tenantKeyField,
    dataSubjectRef: stringField,
    scope: enumSpec(ERASURE_SCOPES),
    state: enumSpec(ERASURE_STATES),
    legalException: objectField,
    requestedAt: timestampField,
    dueAt: timestampField,
    copyPropagation: objectField,
    suppressionRequiredUntil: timestampField,
    evidenceHash: stringField,
    completedAt: timestampField,
    recordVersion: bigintField,
  },
  ["erasureId", "scope", "state", "requestedAt", "dueAt", "copyPropagation", "suppressionRequiredUntil", "recordVersion"],
  validateErasureRecordCrossFields,
);

export const placementNamespaceCodec = createRecordCodec<PlacementNamespace>(
  "PlacementNamespace",
  {
    namespaceId: stringField,
    virtualShardCount: { type: "integer", min: MIN_VIRTUAL_SHARD_COUNT, max: MAX_VIRTUAL_SHARD_COUNT } as FieldSpec,
    queryPhysicalShardGroupSize: { type: "integer", min: 1, max: 64 } as FieldSpec,
    hashAlgorithm: enumSpec(["sha256-first8be-mod-v"]),
    hashVersion: { type: "integer", min: 1, max: 1 } as FieldSpec,
    state: enumSpec(PLACEMENT_NAMESPACE_STATES),
    createdAt: timestampField,
    recordVersion: bigintField,
  },
  ["namespaceId", "virtualShardCount", "queryPhysicalShardGroupSize", "hashAlgorithm", "hashVersion", "state", "createdAt", "recordVersion"],
  validatePlacementNamespaceCrossFields,
);

export const physicalShardRecordCodec = createRecordCodec<PhysicalShardRecord>(
  "PhysicalShardRecord",
  {
    namespaceId: stringField,
    physicalShardIndex: physicalShardIndexField,
    databaseId: databaseIdField,
    firstShardId: { type: "integer", min: 0, max: MAX_VIRTUAL_SHARD_ID } as FieldSpec,
    shardCount: { type: "integer", min: 1, max: 64 } as FieldSpec,
    state: enumSpec(PHYSICAL_SHARD_STATES),
    schemaUnitId: schemaUnitIdField,
    createdAt: timestampField,
    updatedAt: timestampField,
    recordVersion: bigintField,
  },
  ["namespaceId", "physicalShardIndex", "databaseId", "firstShardId", "shardCount", "state", "schemaUnitId", "createdAt", "updatedAt", "recordVersion"],
  validatePhysicalShardRecordCrossFields,
);

export const instanceRecordCodec = createRecordCodec<InstanceRecord>(
  "InstanceRecord",
  {
    instanceId: stringField,
    incarnationId: stringField,
    state: enumSpec(INSTANCE_STATES),
    storageAffinity: stringField,
    capacityWeight: { type: "number" } as FieldSpec,
    endpoint: stringField,
    startedAt: timestampField,
    lastHeartbeatAt: timestampField,
    metadata: objectField,
    recordVersion: bigintField,
  },
  ["instanceId", "incarnationId", "state", "storageAffinity", "startedAt", "recordVersion"],
);

export const shardAssignmentCodec = createRecordCodec<ShardAssignment>(
  "ShardAssignment",
  {
    namespaceId: stringField,
    shardId: { type: "integer", min: 0, max: MAX_VIRTUAL_SHARD_ID } as FieldSpec,
    ownerInstanceId: stringField,
    state: enumSpec(SHARD_ASSIGNMENT_STATES),
    generation: bigintField,
    targetInstanceId: stringField,
    activeBatchId: uuidV7Field,
    updatedAt: timestampField,
    recordVersion: bigintField,
  },
  ["namespaceId", "shardId", "ownerInstanceId", "state", "generation", "updatedAt", "recordVersion"],
);

export const placementRecordCodec = createRecordCodec<PlacementRecord>(
  "PlacementRecord",
  {
    databaseId: databaseIdField,
    tenantKey: tenantKeyField,
    shardId: { type: "integer", min: 0, max: MAX_VIRTUAL_SHARD_ID } as FieldSpec,
    physicalShardIndex: physicalShardIndexField,
    ownerInstanceId: stringField,
    ownerEpoch: bigintField,
    placementGeneration: bigintField,
    state: enumSpec(PLACEMENT_STATES),
    dataReadiness: enumSpec(DATA_READINESS_STATES),
    targetInstanceId: stringField,
    activeMovementId: uuidV7Field,
    activationBarrierBatchId: uuidV7Field,
    writeFenceId: uuidV7Field,
    writeFenceSequence: bigintField,
    schemaFreezeId: uuidV7Field,
    storageUri: stringField,
    schemaFingerprint: schemaFingerprintField,
    recoveryEvidence: objectField,
    recordVersion: bigintField,
    updatedAt: timestampField,
  },
  ["databaseId", "shardId", "ownerInstanceId", "ownerEpoch", "state", "dataReadiness", "storageUri", "recordVersion", "updatedAt"],
);

export const movementRecordCodec = createRecordCodec<MovementRecord>(
  "MovementRecord",
  {
    movementId: uuidV7Field,
    idempotencyKey: stringField,
    databaseId: databaseIdField,
    shardId: { type: "integer", min: 0, max: MAX_VIRTUAL_SHARD_ID } as FieldSpec,
    batchId: uuidV7Field,
    kind: enumSpec(MOVEMENT_KINDS),
    sourceInstanceId: stringField,
    targetInstanceId: stringField,
    sourceOwnerEpoch: bigintField,
    sourceParticipation: enumSpec(SOURCE_PARTICIPATION_STATES),
    state: enumSpec(MOVEMENT_STATES),
    schemaFreezeId: uuidV7Field,
    writeFenceId: uuidV7Field,
    prefetchArtifactId: uuidV7Field,
    finalArtifactId: uuidV7Field,
    bytesCopied: bigintField,
    errorCode: errorCodeField,
    evidence: objectField,
    createdAt: timestampField,
    updatedAt: timestampField,
    recordVersion: bigintField,
  },
  [
    "movementId",
    "idempotencyKey",
    "databaseId",
    "shardId",
    "kind",
    "sourceInstanceId",
    "targetInstanceId",
    "sourceOwnerEpoch",
    "sourceParticipation",
    "state",
    "createdAt",
    "updatedAt",
    "recordVersion",
  ],
);

export const redistributionPlanCodec = createRecordCodec<RedistributionPlan>(
  "RedistributionPlan",
  {
    planId: uuidV7Field,
    namespaceId: stringField,
    state: enumSpec(REDISTRIBUTION_PLAN_STATES),
    membershipSnapshot: objectField,
    batchIds: uuidV7ArrayField,
    reason: optionalStringField,
    createdAt: timestampField,
    updatedAt: timestampField,
    recordVersion: bigintField,
  },
  ["planId", "namespaceId", "state", "membershipSnapshot", "batchIds", "reason", "createdAt", "updatedAt", "recordVersion"],
);

export const shardMovementBatchCodec = createRecordCodec<ShardMovementBatch>(
  "ShardMovementBatch",
  {
    batchId: uuidV7Field,
    planId: uuidV7Field,
    firstShardId: { type: "integer", min: 0, max: MAX_VIRTUAL_SHARD_ID } as FieldSpec,
    shardCount: { type: "integer", min: 1, max: 64 } as FieldSpec,
    sourceInstanceId: stringField,
    targetInstanceId: stringField,
    assignmentGeneration: bigintField,
    state: enumSpec(SHARD_MOVEMENT_BATCH_STATES),
    items: objectArrayField,
    createdAt: timestampField,
    updatedAt: timestampField,
    recordVersion: bigintField,
  },
  [
    "batchId",
    "planId",
    "firstShardId",
    "shardCount",
    "sourceInstanceId",
    "targetInstanceId",
    "assignmentGeneration",
    "state",
    "items",
    "createdAt",
    "updatedAt",
    "recordVersion",
  ],
  validateShardMovementBatchCrossFields,
);

export const schemaUnitRecordCodec = createRecordCodec<SchemaUnitRecord>(
  "SchemaUnitRecord",
  {
    schemaUnitId: schemaUnitIdField,
    engine: enumSpec(ARTIFACT_ENGINES),
    scope: enumSpec(SCHEMA_UNIT_SCOPES),
    databaseId: databaseIdField,
    tenantKey: tenantKeyField,
    schemaName: stringField,
    targetSchemaVersion: bigintField,
    appliedSchemaVersion: bigintField,
    minimumToleratedSchemaVersion: bigintField,
    schemaFingerprint: schemaFingerprintField,
    state: enumSpec(SCHEMA_UNIT_STATES),
    claimedBy: stringField,
    claimToken: stringField,
    claimExpiresAt: timestampField,
    attempts: integerField,
    lastError: stringField,
    updatedAt: timestampField,
    recordVersion: bigintField,
  },
  ["schemaUnitId", "engine", "scope", "targetSchemaVersion", "minimumToleratedSchemaVersion", "state", "attempts", "updatedAt", "recordVersion"],
);

export const attestationEvidenceCodec = createRecordCodec<AttestationEvidence>(
  "AttestationEvidence",
  {
    kind: enumSpec(ATTESTATION_KINDS),
    authorityRef: stringField,
    proofRef: stringField,
    createdAt: timestampField,
    expiresAt: timestampField,
    reversible: booleanField,
  },
  ["kind", "authorityRef", "createdAt", "reversible"],
);

export const auditEventCodec = createRecordCodec<AuditEvent>(
  "AuditEvent",
  {
    eventId: stringField,
    eventType: stringField,
    actorRef: stringField,
    tenantKey: tenantKeyField,
    operationId: uuidV7Field,
    artifactId: uuidV7Field,
    outcome: enumSpec(AUDIT_OUTCOMES),
    reason: optionalStringField,
    evidenceHash: stringField,
    createdAt: timestampField,
    privacyClass: enumSpec(AUDIT_PRIVACY_CLASSES),
  },
  ["eventId", "eventType", "actorRef", "outcome", "createdAt", "privacyClass"],
);

export const recordCodecs = {
  TenantRecord: tenantRecordCodec,
  LifecycleOperationRecord: lifecycleOperationRecordCodec,
  RetentionPolicy: retentionPolicyCodec,
  LegalHold: legalHoldCodec,
  ArtifactRecord: artifactRecordCodec,
  TenantArtifactManifestHeader: tenantArtifactManifestHeaderCodec,
  TenantArtifactManifest: tenantArtifactManifestCodec,
  DownloadGrant: downloadGrantCodec,
  TenantDataInventory: tenantDataInventoryCodec,
  ErasureRecord: erasureRecordCodec,
  PlacementNamespace: placementNamespaceCodec,
  PhysicalShardRecord: physicalShardRecordCodec,
  InstanceRecord: instanceRecordCodec,
  ShardAssignment: shardAssignmentCodec,
  PlacementRecord: placementRecordCodec,
  MovementRecord: movementRecordCodec,
  RedistributionPlan: redistributionPlanCodec,
  ShardMovementBatch: shardMovementBatchCodec,
  SchemaUnitRecord: schemaUnitRecordCodec,
  AttestationEvidence: attestationEvidenceCodec,
  AuditEvent: auditEventCodec,
} as const;

export type RecordCodecName = keyof typeof recordCodecs;

export function serializeControlPlaneRecord<T>(codec: RecordCodec<T>, record: T): string {
  return canonicalJson(codec.serialize(record));
}

export function deserializeControlPlaneRecord<T>(codec: RecordCodec<T>, canonicalDocument: string): T {
  return codec.deserialize(parseCanonicalJson(canonicalDocument));
}
