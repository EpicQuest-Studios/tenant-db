import { randomBytes } from "node:crypto";
import { existsSync } from "node:fs";
import { assertOperationCanStart, checkInvocation, createOperationDeadline, type CallOptions } from "../core/call-options.js";
import { TenantDbError } from "../core/errors.js";
import { computeVirtualShard, isGeneratedSqliteDatabaseId, isTenantKey, parseDatabaseId, parseSchemaFingerprint, parseSchemaUnitId, parseTenantId, parseUuidV7, type DatabaseId, type InstanceId, type TenantId, type TenantKey, type VirtualShardId } from "../core/ids.js";
import type { AuditSink, KeyProvider, OwnershipStore, ReplicationAdapter, TenantDbRuntime, TenantDirectory, TransferTransport } from "../core/ports.js";
import { tenantRecordCodec, type LifecycleOperationRecord, type PlacementRecord, type SchemaUnitRecord, type TenantRecord } from "../core/records.js";
import { epochMillisecondsToTimestamp } from "../core/timestamps.js";
import type { ExecuteResult, SqlBindParameters, TenantDatabase, TenantTransaction, TransactionOptions } from "../core/index.js";
import { createSqliteBackend } from "./backend.js";
import { SqliteHandleManager, type SqliteLease } from "./handle-manager.js";
import { assertTenantLifecycleAdmission, assertPlacementActivation, assertOwnerEpoch } from "../core/lifecycle-validation.js";
import { assertCanonicalExistingFileSet, canonicalDatabaseFileSet, prepareCanonicalFileSet, publishStagedFileSet, quarantineFileSet, stagingDatabaseFileSet, type SqliteFileSetPaths } from "./path-safety.js";
import type { SqliteBackend, SqliteBackendRequest, SqliteEngineOptions, SqliteReconcileWorkerResult, SqliteStreamNextResult, TenantDbSchemaStateRow } from "./types.js";
import { SQLITE_DEFAULTS } from "./types.js";
import { SqliteLifecycleService } from "./lifecycle.js";
import { isSqliteCrashFault } from "./crash-fault.js";

export interface SqliteTenantRuntimeOptions extends SqliteEngineOptions {
  readonly storageRoot: string;
  readonly instanceId: InstanceId;
  readonly tenantDirectory: TenantDirectory;
  readonly ownershipStore: OwnershipStore;
  readonly namespaceId?: string;
  readonly virtualShardCount?: number;
  readonly backend?: SqliteBackend;
  readonly replicationAdapter?: Pick<ReplicationAdapter, "ownedObjects">;
  readonly replicationTechnologyVersion?: string;
  readonly artifactTransport?: TransferTransport;
  readonly keyProvider?: KeyProvider;
  readonly auditSink?: AuditSink;
  readonly defaultEncryptionKeyId?: string;
}

export interface ProvisionSqliteTenantRequest {
  readonly tenantId: TenantId;
  readonly actorRef: string;
  readonly reason: string;
  readonly tenantKey?: TenantKey;
  readonly databaseId?: DatabaseId;
  readonly targetSchemaVersion?: bigint;
  readonly minimumToleratedSchemaVersion?: bigint;
  readonly desiredSchemaSql?: string;
  readonly expectedSchemaFingerprint?: string;
}

export interface ProvisionSqliteTenantResult {
  readonly tenant: TenantRecord;
  readonly operation: LifecycleOperationRecord;
  readonly placement: PlacementRecord;
  readonly databaseId: DatabaseId;
}

export interface DeleteSqliteTenantResult {
  readonly tenant: TenantRecord;
  readonly operation: LifecycleOperationRecord;
  readonly quarantineId: string;
  readonly closeVerified: boolean;
}

export interface SqliteSchemaReconcileInput {
  readonly desiredSql: string;
  readonly targetSchemaVersion: bigint;
  readonly minimumToleratedSchemaVersion?: bigint;
  readonly expectedFingerprint?: string;
  readonly ignoredObjectPrefixes?: readonly string[];
  readonly ignoredObjectNames?: readonly string[];
  readonly lockTimeoutMs?: number;
  readonly verifyOnly?: boolean;
}

function uuidV7(): string {
  const bytes = randomBytes(16);
  const now = BigInt(Date.now());
  bytes[0] = Number((now >> 40n) & 0xffn); bytes[1] = Number((now >> 32n) & 0xffn); bytes[2] = Number((now >> 24n) & 0xffn);
  bytes[3] = Number((now >> 16n) & 0xffn); bytes[4] = Number((now >> 8n) & 0xffn); bytes[5] = Number(now & 0xffn);
  bytes[6] = (bytes[6]! & 0x0f) | 0x70; bytes[8] = (bytes[8]! & 0x3f) | 0x80;
  const hex = [...bytes].map((b) => b.toString(16).padStart(2, "0")).join("");
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

function databaseId(): DatabaseId {
  return parseDatabaseId(`dbt-${randomBytes(16).toString("hex")}`);
}

function now() { return epochMillisecondsToTimestamp(Date.now()); }

class Mutex {
  private tail: Promise<void> = Promise.resolve();
  acquire(): Promise<() => void> {
    let release!: () => void;
    const next = new Promise<void>((resolve) => { release = resolve; });
    const previous = this.tail;
    this.tail = previous.then(() => next, () => next);
    return previous.then(() => release, () => release);
  }
}

function assertRuntimeSql(sql: string, op: string): void {
  if (typeof sql !== "string" || sql.length === 0 || sql.includes("\0")) {
    throw new TenantDbError("MIGRATION_FAILED", { op, backend: "sqlite", retryable: false, message: "SQL text must be non-empty and NUL-free" });
  }
}

export class SqliteTenantRuntime implements TenantDbRuntime {
  readonly directory: TenantDirectory;
  readonly ownership: OwnershipStore;
  readonly backend: SqliteBackend;
  readonly handles: SqliteHandleManager;
  readonly lifecycle: SqliteLifecycleService | undefined;
  private readonly mutexes = new Map<string, Mutex>();
  private readonly provisionMutex = new Mutex();
  private starting: Promise<void> | undefined;
  private closing: Promise<void> | undefined;
  private startedFlag = false;
  private closedFlag = false;

  constructor(readonly options: SqliteTenantRuntimeOptions) {
    if (options.storageRoot.length === 0) throw new TypeError("storageRoot is required");
    this.directory = options.tenantDirectory;
    this.ownership = options.ownershipStore;
    this.backend = options.backend ?? createSqliteBackend(options);
    this.handles = new SqliteHandleManager(this.backend, options);
    this.lifecycle = options.artifactTransport === undefined ? undefined : new SqliteLifecycleService({
      runtime: this,
      transport: options.artifactTransport,
      ...(options.keyProvider === undefined ? {} : { keyProvider: options.keyProvider }),
      ...(options.auditSink === undefined ? {} : { auditSink: options.auditSink }),
      ...(options.defaultEncryptionKeyId === undefined ? {} : { defaultEncryptionKeyId: options.defaultEncryptionKeyId }),
    });
  }

  get started(): boolean { return this.startedFlag; }
  get closed(): boolean { return this.closedFlag; }

  async start(callOptions?: CallOptions): Promise<void> {
    assertOperationCanStart(callOptions, "sqlite.runtime.start");
    if (this.closedFlag) throw new TenantDbError("DATABASE_CLOSED", { op: "sqlite.runtime.start", backend: "sqlite", retryable: false, message: "runtime is closed" });
    this.starting ??= this.backend.start().then(() => { this.startedFlag = true; });
    await this.starting;
  }

  async close(callOptions?: CallOptions): Promise<void> {
    assertOperationCanStart(callOptions, "sqlite.runtime.close");
    this.closing ??= (async () => {
      this.closedFlag = true;
      const reports = await this.handles.closeAll();
      await this.backend.close(callOptions);
      const failed = reports.find((report) => !report.closeVerified);
      if (failed !== undefined) {
        throw new TenantDbError("DATABASE_CLOSED", { op: "sqlite.runtime.close", backend: "sqlite", retryable: false, message: "one or more SQLite handles could not be verified closed" });
      }
    })();
    await this.closing;
  }

  async provisionTenant(request: ProvisionSqliteTenantRequest, idempotencyKey: string, callOptions?: CallOptions): Promise<ProvisionSqliteTenantResult> {
    const release = await this.provisionMutex.acquire();
    try {
      return await this.provisionTenantLocked(request, idempotencyKey, callOptions);
    } finally {
      release();
    }
  }

  private async provisionTenantLocked(request: ProvisionSqliteTenantRequest, idempotencyKey: string, callOptions?: CallOptions): Promise<ProvisionSqliteTenantResult> {
    const op = "sqlite.provisionTenant";
    assertOperationCanStart(callOptions, op);
    await this.start(callOptions);
    if (this.closedFlag) throw new TenantDbError("DATABASE_CLOSED", { op, backend: "sqlite", retryable: false, message: "runtime is closed" });
    const tenantId = parseTenantId(request.tenantId);
    const namespaceId = this.options.namespaceId ?? "default";
    const candidateTenantKey = request.tenantKey ?? parseUuidV7<TenantKey>(uuidV7(), "tenantKey");
    if (!isTenantKey(candidateTenantKey)) throw new TypeError("tenantKey must be UUIDv7");
    const candidateDatabaseId = request.databaseId ?? databaseId();
    if (!isGeneratedSqliteDatabaseId(candidateDatabaseId)) throw new TypeError("sqlite-database databaseId must be dbt- plus 32 lowercase hex characters");
    const candidateShardId = computeVirtualShard(tenantId, this.options.virtualShardCount ?? 1024);
    const createdAt = now();
    const candidateSchemaUnitId = parseSchemaUnitId(`sqlite-db/${candidateDatabaseId}`);
    const tenantSeed = tenantRecordCodec.deserialize(tenantRecordCodec.serialize({
      tenantId, tenantKey: candidateTenantKey, isolation: "sqlite-database", state: "provisioning", namespaceId,
      databaseId: candidateDatabaseId, shardId: candidateShardId, schemaUnitId: candidateSchemaUnitId,
      lifecycleGeneration: 1n, createdAt, updatedAt: createdAt, recordVersion: 1n,
    } as TenantRecord));
    let tenantCurrent = await this.directory.createTenant(tenantSeed, idempotencyKey, callOptions);
    const tenantKey = tenantCurrent.tenantKey;
    const dbId = tenantCurrent.databaseId!;
    const shardId = tenantCurrent.shardId!;
    const schemaUnitId = tenantCurrent.schemaUnitId ?? parseSchemaUnitId(`sqlite-db/${dbId}`);
    const targetVersion = request.targetSchemaVersion ?? 0n;
    const minimumVersion = request.minimumToleratedSchemaVersion ?? 0n;

    const operationSeed: LifecycleOperationRecord = {
      operationId: parseUuidV7(uuidV7(), "operationId"), idempotencyKey, tenantKey, kind: "provision", state: "running", priorTenantState: undefined,
      targetTenantState: "active", artifactIds: undefined, checkpoint: undefined, errorCode: undefined,
      actorRef: request.actorRef, reason: request.reason, approvalRef: undefined, createdAt, updatedAt: createdAt,
      completedAt: undefined, recordVersion: 1n,
    } as unknown as LifecycleOperationRecord;
    let operationCurrent = await this.directory.createLifecycleOperation(operationSeed, idempotencyKey, callOptions);
    if (operationCurrent.kind !== "provision" || operationCurrent.tenantKey !== tenantKey || operationCurrent.idempotencyKey !== idempotencyKey) {
      throw new TenantDbError("LIFECYCLE_OPERATION_CONFLICT", { op, backend: "sqlite", retryable: false, message: "idempotency key resolved to a different provision operation" });
    }

    const paths = canonicalDatabaseFileSet(this.options.storageRoot, dbId, shardId);
    const validatePlacement = (placement: PlacementRecord): void => {
      if (placement.databaseId !== dbId || placement.tenantKey !== tenantKey || placement.shardId !== shardId
          || placement.ownerInstanceId !== this.options.instanceId || placement.ownerEpoch < 1n
          || placement.storageUri !== `file://${paths.databasePath}`) {
        throw new TenantDbError("LIFECYCLE_OPERATION_CONFLICT", { op, backend: "sqlite", retryable: false, message: "placement evidence does not match the expected tenant database incarnation" });
      }
    };
    await this.ensureProvisionSchemaUnit(schemaUnitId, dbId, tenantKey, targetVersion, minimumVersion, callOptions);
    let placementCurrent = await this.ensureProvisionPlacement(dbId, tenantKey, shardId, paths.databasePath, idempotencyKey, validatePlacement, callOptions);

    if (operationCurrent.state === "completed") {
      return await this.validatedProvisionResult(tenantKey, operationCurrent.operationId, dbId, shardId, tenantCurrent.lifecycleGeneration, validatePlacement, callOptions);
    }
    if (operationCurrent.state === "failed") {
      operationCurrent = await this.casOperationState(operationCurrent.operationId, "running", "failed", { errorCode: null, completedAt: null }, callOptions);
    }
    if (operationCurrent.state !== "running") {
      throw new TenantDbError("LIFECYCLE_OPERATION_CONFLICT", { op, backend: "sqlite", retryable: false, message: "provision operation is not running or recoverable" });
    }

    const fail = async (cause: unknown): Promise<never> => {
      const code = cause instanceof TenantDbError ? cause.code : "PROVISIONING_FAILED";
      const joined: unknown[] = [cause];
      try {
        await this.casPlacementState(dbId, "failed", "", {}, validatePlacement, callOptions);
      } catch (placementError) {
        joined.push(placementError);
      }
      try {
        await this.casOperationState(operationCurrent.operationId, "failed", "running", { errorCode: code, completedAt: now() }, callOptions);
      } catch (operationError) {
        joined.push(operationError);
      }
      const aggregate = joined.length === 1 ? cause : new AggregateError(joined.slice(1), "SQLite provisioning failure evidence could not be fully persisted", { cause });
      if (cause instanceof TenantDbError) {
        throw new TenantDbError(code, { op, backend: "sqlite", isolation: "sqlite-database", retryable: cause.retryable, message: cause.message, cause: aggregate });
      }
      throw new TenantDbError("PROVISIONING_FAILED", { op, backend: "sqlite", isolation: "sqlite-database", retryable: true, message: "SQLite tenant provisioning failed", cause: aggregate });
    };
    try {
      const stagingPaths = stagingDatabaseFileSet(this.options.storageRoot, "provision", operationCurrent.operationId, dbId);
      if (existsSync(stagingPaths.databasePath) || existsSync(stagingPaths.walPath) || existsSync(stagingPaths.shmPath)) {
        quarantineFileSet(this.options.storageRoot, dbId, stagingPaths);
      }
      if (!existsSync(paths.databasePath)) {
        prepareCanonicalFileSet(stagingPaths, this.options.storageRoot);
        await this.openHandle(dbId, stagingPaths, shardId, {
          ownerEpoch: placementCurrent.ownerEpoch,
          initializeMetadata: {
            namespaceId,
            expectation: { tenantKey, shardId, databaseId: dbId, isolation: "sqlite-database", lifecycleGeneration: tenantCurrent.lifecycleGeneration },
            schemaUnitId, targetSchemaVersion: targetVersion, minimumToleratedSchemaVersion: minimumVersion, createdAtUnixMs: BigInt(Date.now()),
          },
        });
        const close = await this.handles.evict(dbId, "provision-publish", 5000, callOptions);
        if (!close.closeVerified) throw new TenantDbError("PROVISIONING_FAILED", { op, backend: "sqlite", retryable: true, message: "staged SQLite database close could not be verified before publication" });
        try {
          publishStagedFileSet(this.options.storageRoot, stagingPaths, paths);
        } catch (publishError) {
          if (!existsSync(paths.databasePath)) throw publishError;
        }
      }

      await this.openHandle(dbId, paths, shardId, {
        ownerEpoch: placementCurrent.ownerEpoch,
        validateMetadata: {
          tenantKey, shardId, databaseId: dbId, isolation: "sqlite-database", lifecycleGeneration: tenantCurrent.lifecycleGeneration,
        },
      });
      let schemaFingerprint: string | undefined;
      if (request.desiredSchemaSql !== undefined) {
        const reconciliation = await this.reconcileDatabase(dbId, {
          desiredSql: request.desiredSchemaSql, targetSchemaVersion: targetVersion, minimumToleratedSchemaVersion: minimumVersion,
          ...(request.expectedSchemaFingerprint === undefined ? {} : { expectedFingerprint: request.expectedSchemaFingerprint }),
        }, callOptions);
        schemaFingerprint = reconciliation.schemaState?.schemaFingerprint ?? reconciliation.desiredFingerprint;
        await this.repairProvisionSchemaUnit(schemaUnitId, dbId, tenantKey, targetVersion, minimumVersion, schemaFingerprint, callOptions);
      }

      if (placementCurrent.state === "failed") {
        placementCurrent = await this.casPlacementState(dbId, "provisioning", "failed", {}, validatePlacement, callOptions);
      }
      if (placementCurrent.state === "provisioning") {
        placementCurrent = await this.casPlacementState(dbId, "activating", "provisioning", {}, validatePlacement, callOptions);
      }
      if (placementCurrent.state !== "activating" && placementCurrent.state !== "active") {
        throw new TenantDbError("LIFECYCLE_OPERATION_CONFLICT", { op, backend: "sqlite", retryable: false, message: "placement state is not recoverable for provisioning" });
      }
      if (placementCurrent.state === "activating") {
        placementCurrent = await this.casPlacementState(dbId, "active", "activating", { dataReadiness: "local-ready" }, validatePlacement, callOptions);
      }
      const reloadedTenant = await this.directory.getTenantByKey(tenantKey, callOptions);
      if (reloadedTenant.state === "provisioning") {
        tenantCurrent = await this.casTenantActive(tenantKey, reloadedTenant, request.actorRef, request.reason, callOptions);
      } else if (reloadedTenant.state === "active") {
        tenantCurrent = reloadedTenant;
      } else {
        throw new TenantDbError("TENANT_STATE_CONFLICT", { op, backend: "sqlite", retryable: false, message: "tenant state is not recoverable for activation" });
      }
      operationCurrent = await this.casOperationState(operationCurrent.operationId, "completed", "running", { completedAt: now() }, callOptions);
      const finalPlacement = await this.ownership.resolvePlacement(dbId, callOptions);
      validatePlacement(finalPlacement);
      return { tenant: tenantCurrent, operation: operationCurrent, placement: finalPlacement, databaseId: dbId };
    } catch (error) {
      if (isSqliteCrashFault(error)) throw error;
      return await fail(error);
    }
  }

  private async putSchemaUnit(record: SchemaUnitRecord, callOptions?: CallOptions): Promise<void> {
    const directory = this.directory as TenantDirectory & { putSchemaUnit(record: SchemaUnitRecord, options?: CallOptions): Promise<SchemaUnitRecord> };
    await directory.putSchemaUnit(record, callOptions);
  }

  private async ensureProvisionSchemaUnit(schemaUnitId: SchemaUnitRecord["schemaUnitId"], dbId: DatabaseId, tenantKey: TenantKey, targetVersion: bigint, minimumVersion: bigint, callOptions?: CallOptions): Promise<void> {
    const existingPage = await this.directory.listSchemaUnits({ schemaUnitId }, { limit: 1 }, callOptions);
    const existing = existingPage.items[0];
    if (existing === undefined) {
      await this.putSchemaUnit({
        schemaUnitId, engine: "sqlite", scope: "sqlite-database", databaseId: dbId, tenantKey,
        targetSchemaVersion: targetVersion, minimumToleratedSchemaVersion: minimumVersion,
        state: "pending", attempts: 0, updatedAt: now(), recordVersion: 1n,
      } as SchemaUnitRecord, callOptions);
      return;
    }
    if (existing.engine !== "sqlite" || existing.scope !== "sqlite-database" || existing.databaseId !== dbId || existing.tenantKey !== tenantKey
        || existing.targetSchemaVersion !== targetVersion || existing.minimumToleratedSchemaVersion !== minimumVersion) {
      throw new TenantDbError("LIFECYCLE_OPERATION_CONFLICT", { op: "sqlite.provisionTenant.schemaUnit", backend: "sqlite", retryable: false, message: "schema unit evidence does not match the provision request" });
    }
  }

  private async repairProvisionSchemaUnit(schemaUnitId: SchemaUnitRecord["schemaUnitId"], dbId: DatabaseId, tenantKey: TenantKey, targetVersion: bigint, minimumVersion: bigint, schemaFingerprint: string | undefined, callOptions?: CallOptions): Promise<void> {
    const current = await this.directory.getSchemaUnit(schemaUnitId, callOptions);
    if (current.state === "current" && current.appliedSchemaVersion === targetVersion
        && (schemaFingerprint === undefined || current.schemaFingerprint === schemaFingerprint)) return;
    await this.putSchemaUnit({
      ...current,
      databaseId: dbId,
      tenantKey,
      targetSchemaVersion: targetVersion,
      appliedSchemaVersion: targetVersion,
      minimumToleratedSchemaVersion: minimumVersion,
      ...(schemaFingerprint === undefined ? {} : { schemaFingerprint: parseSchemaFingerprint(schemaFingerprint) }),
      state: "current",
      updatedAt: now(),
      recordVersion: current.recordVersion + 1n,
    } as SchemaUnitRecord, callOptions);
  }

  private async ensureProvisionPlacement(dbId: DatabaseId, tenantKey: TenantKey, shardId: VirtualShardId, databasePath: string, idempotencyKey: string, validate: (placement: PlacementRecord) => void, callOptions?: CallOptions): Promise<PlacementRecord> {
    try {
      const existing = await this.ownership.getPlacement(dbId, callOptions);
      validate(existing);
      if (!["provisioning", "activating", "active", "failed"].includes(existing.state)) {
        throw new TenantDbError("LIFECYCLE_OPERATION_CONFLICT", { op: "sqlite.provisionTenant.placement", backend: "sqlite", retryable: false, message: "placement state conflicts with provisioning recovery" });
      }
      return existing;
    } catch (error) {
      if (!(error instanceof TenantDbError) || error.code !== "OWNER_NOT_FOUND") throw error;
    }
    const created = await this.ownership.createPlacement({
      databaseId: dbId, tenantKey, shardId, ownerInstanceId: this.options.instanceId, ownerEpoch: 1n,
      state: "provisioning", dataReadiness: "unknown", storageUri: `file://${databasePath}`,
      recordVersion: 1n, updatedAt: now(),
    } as PlacementRecord, idempotencyKey, callOptions);
    validate(created);
    return created;
  }

  private async casPlacementState(dbId: DatabaseId, targetState: PlacementRecord["state"], expectedState: PlacementRecord["state"] | "", patch: Record<string, unknown>, validate: (placement: PlacementRecord) => void, callOptions?: CallOptions): Promise<PlacementRecord> {
    const current = await this.ownership.getPlacement(dbId, callOptions);
    validate(current);
    if (current.state === targetState) return current;
    if (expectedState !== "" && current.state !== expectedState) {
      throw new TenantDbError("LIFECYCLE_OPERATION_CONFLICT", { op: "sqlite.provisionTenant.placementCas", backend: "sqlite", retryable: false, message: "placement state does not match provisioning transition expectation", recordVersion: current.recordVersion });
    }
    try {
      const updated = await this.ownership.compareAndSwapPlacement(dbId, current.recordVersion, {
        kind: "state-transition", ...(expectedState === "" ? {} : { expectedState }), targetState, patch: patch as never, actorRef: "embedded-control-plane", reason: "provision-recovery",
      }, callOptions);
      validate(updated);
      return updated;
    } catch (error) {
      if (isSqliteCrashFault(error)) throw error;
      const reloaded = await this.ownership.getPlacement(dbId, callOptions).catch(() => undefined);
      if (reloaded !== undefined && reloaded.state === targetState) {
        validate(reloaded);
        return reloaded;
      }
      throw error;
    }
  }

  private async casTenantActive(tenantKey: TenantKey, current: TenantRecord, actorRef: string, reason: string, callOptions?: CallOptions): Promise<TenantRecord> {
    try {
      return await this.directory.compareAndSwapTenant(tenantKey, current.recordVersion, {
        kind: "state-transition", expectedState: "provisioning", targetState: "active", actorRef, reason,
      }, callOptions);
    } catch (error) {
      if (isSqliteCrashFault(error)) throw error;
      const reloaded = await this.directory.getTenantByKey(tenantKey, callOptions).catch(() => undefined);
      if (reloaded !== undefined && reloaded.state === "active" && reloaded.lifecycleGeneration === current.lifecycleGeneration && reloaded.databaseId === current.databaseId) return reloaded;
      throw error;
    }
  }

  private async casOperationState(operationId: string, targetState: LifecycleOperationRecord["state"], expectedState: LifecycleOperationRecord["state"], patch: Record<string, unknown>, callOptions?: CallOptions): Promise<LifecycleOperationRecord> {
    const current = await this.directory.getLifecycleOperation(operationId, callOptions);
    if (current.state === targetState) return current;
    if (current.state !== expectedState) {
      throw new TenantDbError("LIFECYCLE_OPERATION_CONFLICT", { op: "sqlite.provisionTenant.operationCas", backend: "sqlite", retryable: false, message: "lifecycle operation state does not match transition expectation", recordVersion: current.recordVersion });
    }
    try {
      return await this.directory.compareAndSwapLifecycleOperation(operationId, current.recordVersion, {
        kind: "terminal", expectedState, targetState, patch: patch as never, actorRef: "embedded-control-plane", reason: "provision-recovery",
      }, callOptions);
    } catch (error) {
      if (isSqliteCrashFault(error)) throw error;
      const reloaded = await this.directory.getLifecycleOperation(operationId, callOptions).catch(() => undefined);
      if (reloaded !== undefined && reloaded.state === targetState && reloaded.kind === current.kind && reloaded.tenantKey === current.tenantKey && reloaded.idempotencyKey === current.idempotencyKey) return reloaded;
      throw error;
    }
  }

  private async validatedProvisionResult(tenantKey: TenantKey, operationId: string, dbId: DatabaseId, shardId: VirtualShardId, lifecycleGeneration: bigint, validatePlacement: (placement: PlacementRecord) => void, callOptions?: CallOptions): Promise<ProvisionSqliteTenantResult> {
    const tenant = await this.directory.getTenantByKey(tenantKey, callOptions);
    const operation = await this.directory.getLifecycleOperation(operationId, callOptions);
    const placement = await this.ownership.resolvePlacement(dbId, callOptions);
    validatePlacement(placement);
    if (tenant.state !== "active" || placement.state !== "active" || operation.state !== "completed") {
      throw new TenantDbError("LIFECYCLE_OPERATION_CONFLICT", { op: "sqlite.provisionTenant.recovery", backend: "sqlite", retryable: false, message: "completed provision evidence is not in the expected terminal state" });
    }
    const paths = canonicalDatabaseFileSet(this.options.storageRoot, dbId, shardId);
    assertCanonicalExistingFileSet(paths, this.options.storageRoot);
    await this.openHandle(dbId, paths, shardId, {
      ownerEpoch: placement.ownerEpoch,
      validateMetadata: { tenantKey, shardId, databaseId: dbId, isolation: "sqlite-database", lifecycleGeneration },
    });
    return { tenant, operation, placement, databaseId: dbId };
  }

  async withTenant<T>(tenantId: TenantId, callback: (database: TenantDatabase) => T | Promise<T>, callOptions?: CallOptions): Promise<T> {
    const op = "sqlite.withTenant";
    assertOperationCanStart(callOptions, op);
    await this.start(callOptions);
    const tenant = await this.directory.getTenantById(parseTenantId(tenantId), callOptions);
    assertTenantLifecycleAdmission(tenant.state, op);
    if (tenant.isolation !== "sqlite-database" || tenant.databaseId === undefined || tenant.shardId === undefined) {
      throw new TenantDbError("TENANT_STATE_CONFLICT", { op, backend: "sqlite", retryable: false, message: "tenant is not a sqlite-database tenant" });
    }
    const placement = await this.ownership.resolvePlacement(tenant.databaseId, callOptions);
    assertPlacementActivation(placement, this.options.instanceId, op);
    assertOwnerEpoch(placement, placement.ownerEpoch, op);
    const paths = canonicalDatabaseFileSet(this.options.storageRoot, tenant.databaseId, tenant.shardId);
    assertCanonicalExistingFileSet(paths, this.options.storageRoot);
    await this.openHandle(tenant.databaseId, paths, tenant.shardId, {
      ownerEpoch: placement.ownerEpoch,
      validateMetadata: {
        tenantKey: tenant.tenantKey, shardId: tenant.shardId, databaseId: tenant.databaseId,
        isolation: "sqlite-database", lifecycleGeneration: tenant.lifecycleGeneration,
      },
    });
    const revalidated = await this.ownership.resolvePlacement(tenant.databaseId, callOptions);
    assertPlacementActivation(revalidated, this.options.instanceId, op);
    const handleEpoch = this.handles.ownerEpoch(tenant.databaseId);
    if (handleEpoch !== revalidated.ownerEpoch) {
      throw new TenantDbError("STALE_EPOCH", { op, backend: "sqlite", retryable: false, message: "open SQLite handle belongs to a stale owner epoch", ownerEpoch: revalidated.ownerEpoch, recordVersion: revalidated.recordVersion });
    }
    const context = { tenantId: tenant.tenantId!, tenantKey: tenant.tenantKey, databaseId: tenant.databaseId, authenticatedPrincipalRef: "embedded-control-plane" };
    const facade = new SqliteTenantDatabaseImpl(this, tenant.databaseId, context);
    return await callback(facade);
  }

  async deleteTenant(tenantId: TenantId, reason: string, idempotencyKey: string, callOptions?: CallOptions): Promise<DeleteSqliteTenantResult> {
    const op = "sqlite.deleteTenant";
    assertOperationCanStart(callOptions, op);
    await this.start(callOptions);
    const tenant0 = await this.directory.getTenantById(parseTenantId(tenantId), callOptions);
    if (tenant0.state === "deleted" || tenant0.state === "purged" || tenant0.state === "erased") throw assertTenantLifecycleAdmissionError(tenant0.state, op);
    if (!["active", "suspended", "provisioning", "archived"].includes(tenant0.state)) throw assertTenantLifecycleAdmissionError(tenant0.state, op);
    const actor = "embedded-control-plane";
    const operationId = parseUuidV7(uuidV7(), "operationId");
    const createdAt = now();
    let operation = await this.directory.createLifecycleOperation({
      operationId, idempotencyKey, tenantKey: tenant0.tenantKey, kind: "delete", state: "running", priorTenantState: tenant0.state,
      targetTenantState: "deleted", actorRef: actor, reason, createdAt, updatedAt: createdAt, recordVersion: 1n,
    } as LifecycleOperationRecord, idempotencyKey, callOptions);
    let tenant = await this.directory.compareAndSwapTenant(tenant0.tenantKey, tenant0.recordVersion, {
      kind: "state-transition", targetState: "deleting", actorRef: actor, reason,
    }, callOptions);
    const dbId = tenant.databaseId!;
    const placement0 = await this.ownership.resolvePlacement(dbId, callOptions);
    await this.ownership.compareAndSwapPlacement(dbId, placement0.recordVersion, {
      kind: "state-transition", targetState: "deleting", patch: { ownerEpoch: (placement0.ownerEpoch + 1n).toString() }, actorRef: actor, reason,
    }, callOptions);
    const close = await this.handles.fence(dbId, "tenant-delete", 5000, true, callOptions);
    if (!close.closeVerified) {
      throw new TenantDbError("DATABASE_CORRUPT", { op, backend: "sqlite", retryable: false, message: "tenant deletion could not verify SQLite close; file set is quarantined" });
    }
    const paths = canonicalDatabaseFileSet(this.options.storageRoot, dbId, tenant.shardId!);
    const quarantine = quarantineFileSet(this.options.storageRoot, dbId, paths);
    tenant = await this.directory.compareAndSwapTenant(tenant.tenantKey, tenant.recordVersion, {
      kind: "terminal", expectedState: "deleting", targetState: "deleted", actorRef: actor, reason,
    }, callOptions);
    operation = await this.directory.compareAndSwapLifecycleOperation(operation.operationId, operation.recordVersion, {
      kind: "terminal", expectedState: "running", targetState: "completed", patch: { completedAt: now() }, actorRef: actor, reason,
    }, callOptions);
    return { tenant, operation, quarantineId: quarantine.quarantineId, closeVerified: close.closeVerified };
  }

  async reconcileTenantSchema(tenantId: TenantId, input: SqliteSchemaReconcileInput, callOptions?: CallOptions): Promise<SqliteReconcileWorkerResult> {
    const op = "sqlite.reconcileTenantSchema";
    assertOperationCanStart(callOptions, op);
    const tenant = await this.directory.getTenantById(parseTenantId(tenantId), callOptions);
    assertTenantLifecycleAdmission(tenant.state, op);
    const placement = await this.ownership.resolvePlacement(tenant.databaseId!, callOptions);
    if (placement.schemaFreezeId !== undefined) {
      throw new TenantDbError("SCHEMA_FROZEN", { op, backend: "sqlite", retryable: false, message: "schema reconciliation is frozen by movement", ownerEpoch: placement.ownerEpoch, recordVersion: placement.recordVersion });
    }
    const result = await this.reconcileDatabase(tenant.databaseId!, input, callOptions);
    const revalidated = await this.ownership.resolvePlacement(tenant.databaseId!, callOptions);
    if (revalidated.schemaFreezeId !== undefined) {
      throw new TenantDbError("SCHEMA_FROZEN", { op, backend: "sqlite", retryable: false, message: "schema freeze was acquired during reconciliation", ownerEpoch: revalidated.ownerEpoch, recordVersion: revalidated.recordVersion });
    }
    return result;
  }

  async reconcileDatabase(databaseId: DatabaseId, input: SqliteSchemaReconcileInput, callOptions?: CallOptions): Promise<SqliteReconcileWorkerResult> {
    const generation = this.handles.generation(databaseId);
    if (generation === undefined) throw new TenantDbError("DATABASE_CLOSED", { op: "sqlite.reconcileDatabase", backend: "sqlite", retryable: false, message: "database is not open" });
    const lease = this.handles.acquire(databaseId, "reconciliation", "sqlite.reconcileDatabase", generation);
    try {
      const owned = this.options.replicationAdapter === undefined ? undefined : await this.options.replicationAdapter.ownedObjects(this.options.replicationTechnologyVersion ?? "unknown", callOptions);
      const ownedNames = new Set<string>();
      const ownedPrefixes = new Set<string>();
      for (const object of owned?.objects ?? []) {
        if (typeof object.name === "string") ownedNames.add(object.name);
        if (typeof object.objectName === "string") ownedNames.add(object.objectName);
        if (typeof object.prefix === "string") ownedPrefixes.add(object.prefix);
        if (typeof object.namePrefix === "string") ownedPrefixes.add(object.namePrefix);
      }
      const result = await this.backend.invoke<SqliteReconcileWorkerResult>({
        kind: "reconcile", databaseId, generation, desiredSql: input.desiredSql, targetSchemaVersion: input.targetSchemaVersion,
        minimumToleratedSchemaVersion: input.minimumToleratedSchemaVersion ?? 0n, schemaUnitId: `sqlite-db/${databaseId}`,
        ...(input.expectedFingerprint === undefined ? {} : { expectedFingerprint: parseSchemaFingerprint(input.expectedFingerprint) }),
        ignoredObjectPrefixes: [...new Set(["_tenant_db_", ...ownedPrefixes, ...(input.ignoredObjectPrefixes ?? [])])],
        ignoredObjectNames: [...new Set([...ownedNames, ...(input.ignoredObjectNames ?? [])])], lockTimeoutMs: input.lockTimeoutMs ?? 5000,
        verifyOnly: input.verifyOnly === true, updateSchemaState: input.verifyOnly !== true,
      }, callOptions);
      return result;
    } finally { lease.release(); }
  }

  async readSchemaState(databaseId: DatabaseId, callOptions?: CallOptions): Promise<TenantDbSchemaStateRow> {
    const generation = this.handles.generation(databaseId);
    if (generation === undefined) throw new TenantDbError("DATABASE_CLOSED", { op: "sqlite.readSchemaState", backend: "sqlite", retryable: false, message: "database is not open" });
    const lease = this.handles.acquire(databaseId, "operation", "sqlite.readSchemaState", generation);
    try { return await this.backend.invoke<TenantDbSchemaStateRow>({ kind: "read-schema-state", databaseId, generation }, callOptions); }
    finally { lease.release(); }
  }

  poolReport() { return this.handles.poolReport(); }

  async openHandle(databaseId: DatabaseId, paths: SqliteFileSetPaths, shardId: number, metadata: object): Promise<bigint> {
    const { ownerEpoch, ...backendMetadata } = metadata as Record<string, unknown> & { ownerEpoch?: bigint };
    const open = await this.handles.open(databaseId, paths, {
      busyTimeoutMs: this.options.busyTimeoutMs ?? SQLITE_DEFAULTS.busyTimeoutMs,
      statementCachePerDatabase: this.options.statementCachePerDatabase ?? SQLITE_DEFAULTS.statementCachePerDatabase,
      ...(backendMetadata as Record<string, unknown>),
    } as never, undefined, ownerEpoch);
    return open.generation;
  }

  mutexFor(databaseId: DatabaseId): Mutex {
    let mutex = this.mutexes.get(databaseId);
    if (mutex === undefined) { mutex = new Mutex(); this.mutexes.set(databaseId, mutex); }
    return mutex;
  }
}

function assertTenantLifecycleAdmissionError(state: TenantRecord["state"], op: string): TenantDbError {
  try { assertTenantLifecycleAdmission(state, op); } catch (error) { return error as TenantDbError; }
  return new TenantDbError("TENANT_STATE_CONFLICT", { op, retryable: false, message: "tenant state does not permit deletion" });
}

function sqliteRowsStream<T>(runtime: SqliteTenantRuntime, databaseId: DatabaseId, sql: string, params: SqlBindParameters | undefined, options?: CallOptions): AsyncIterable<T> {
  return {
    [Symbol.asyncIterator]() {
      let finished = false;
      let cleaning: Promise<void> | undefined;
      let cursorId: string | undefined;
      let lease: SqliteLease | undefined;
      let generation: bigint | undefined;
      const cleanup = async (): Promise<void> => {
        cleaning ??= (async () => {
          if (cursorId !== undefined && generation !== undefined) {
            try { await runtime.backend.invoke({ kind: "stream-close", databaseId, generation, cursorId }); } catch { /* cursor may already be closed */ }
          }
          lease?.release();
        })();
        await cleaning;
      };
      return {
        async next(): Promise<IteratorResult<T>> {
          if (finished) {
            throw new TenantDbError("DATABASE_CLOSED", { op: "sqlite.stream.next", backend: "sqlite", retryable: false, message: "SQLite row stream is closed" });
          }
          try {
            if (cursorId === undefined) {
              generation = runtime.handles.generation(databaseId);
              if (generation === undefined) throw new TenantDbError("DATABASE_CLOSED", { op: "sqlite.stream", backend: "sqlite", retryable: false, message: "database handle is closed" });
              lease = runtime.handles.acquire(databaseId, "rows", "sqlite.stream", generation);
              cursorId = uuidV7();
              await runtime.backend.invoke({ kind: "stream-open", databaseId, generation, cursorId, sql, ...(params === undefined ? {} : { params }) }, options);
            }
            checkInvocation(options, "sqlite.stream");
            const batch = await runtime.backend.invoke<SqliteStreamNextResult>({ kind: "stream-next", databaseId, generation: generation!, cursorId, batchSize: 1 }, options);
            const row = batch.rows[0];
            if (row !== undefined) return { done: false, value: row as T };
            if (batch.done || row === undefined) {
              finished = true;
              await cleanup();
              return { done: true, value: undefined };
            }
            return { done: true, value: undefined };
          } catch (error) {
            finished = true;
            await cleanup();
            throw error;
          }
        },
        async return(): Promise<IteratorResult<T>> {
          finished = true;
          await cleanup();
          return { done: true, value: undefined };
        },
      };
    },
  };
}

class SqliteTenantDatabaseImpl implements TenantDatabase {
  constructor(readonly runtime: SqliteTenantRuntime, readonly databaseId: DatabaseId, readonly tenantContext: TenantDatabase["tenantContext"]) {}

  execute(sql: string, params?: SqlBindParameters, options?: CallOptions): Promise<ExecuteResult> {
    return this.transaction((tx) => tx.execute(sql, params, options), undefined, options);
  }
  async query<T = Record<string, unknown>>(sql: string, params?: SqlBindParameters, options?: CallOptions): Promise<readonly T[]> {
    const op = "sqlite.query";
    assertOperationCanStart(options, op);
    assertRuntimeSql(sql, op);
    const mutex = this.runtime.mutexFor(this.databaseId);
    const releaseMutex = await mutex.acquire();
    let lease: SqliteLease | undefined;
    try {
      const generation = this.runtime.handles.generation(this.databaseId);
      if (generation === undefined) throw new TenantDbError("DATABASE_CLOSED", { op, backend: "sqlite", retryable: false, message: "database handle is closed" });
      lease = this.runtime.handles.acquire(this.databaseId, "operation", op, generation);
      return await runtimeInvoke(this.runtime, { kind: "query-readonly", databaseId: this.databaseId, generation, sql, ...(params === undefined ? {} : { params }) }, options) as readonly T[];
    } catch (error) {
      releaseMutex();
      throw error;
    } finally {
      lease?.release();
      releaseMutex();
    }
  }
  stream<T = Record<string, unknown>>(sql: string, params?: SqlBindParameters, options?: CallOptions): AsyncIterable<T> {
    return sqliteRowsStream<T>(this.runtime, this.databaseId, sql, params, options);
  }

  async transaction<T>(callback: (transaction: TenantTransaction) => T | Promise<T>, txOptions: TransactionOptions = {}, callOptions?: CallOptions): Promise<T> {
    const op = "sqlite.transaction";
    assertOperationCanStart(callOptions, op);
    assertRuntimeSql("SELECT 1", op);
    if (txOptions.postgresIsolation !== undefined) {
      throw new TenantDbError("MIGRATION_FAILED", { op, backend: "sqlite", retryable: false, message: "postgresIsolation is not valid for SQLite" });
    }
    const mode = txOptions.mode ?? (txOptions.readOnly === true ? "deferred" : "immediate");
    if (mode === "exclusive") throw new TenantDbError("MIGRATION_FAILED", { op, backend: "sqlite", retryable: false, message: "exclusive transactions are maintenance-only in SQLite" });
    const mutex = this.runtime.mutexFor(this.databaseId);
    const releaseMutex = await mutex.acquire();
    let generation: bigint;
    let lease: SqliteLease;
    try {
      const currentGeneration = this.runtime.handles.generation(this.databaseId);
      if (currentGeneration === undefined) throw new TenantDbError("DATABASE_CLOSED", { op, backend: "sqlite", retryable: false, message: "database handle is closed" });
      generation = currentGeneration;
      lease = this.runtime.handles.acquire(this.databaseId, "transaction", op, generation);
    } catch (error) {
      releaseMutex();
      throw error;
    }
    const timeoutMs = txOptions.timeoutMs ?? (txOptions.readOnly === true ? SQLITE_DEFAULTS.maxReadTransactionMs : SQLITE_DEFAULTS.maxWriteTransactionMs);
    const tx = new SqliteTenantTransaction(this.runtime, this.databaseId, generation, lease, 0, timeoutMs);
    try {
      await runtimeInvoke(this.runtime, { kind: "transaction-control", databaseId: this.databaseId, generation, action: "begin", mode, readOnly: txOptions.readOnly === true }, callOptions);
      const result = await tx.runCallbackGuard(callback);
      await runtimeInvoke(this.runtime, { kind: "transaction-control", databaseId: this.databaseId, generation, action: "commit" }, callOptions);
      return result;
    } catch (error) {
      try { await runtimeInvoke(this.runtime, { kind: "transaction-control", databaseId: this.databaseId, generation, action: "rollback" }); } catch { /* preserve callback error */ }
      throw error;
    } finally {
      lease.release();
      releaseMutex();
    }
  }
}

async function runtimeInvoke(runtime: SqliteTenantRuntime, request: SqliteBackendRequest, options?: CallOptions): Promise<unknown> {
  const deadline = createOperationDeadline(options);
  deadline?.check("sqlite.invoke");
  const result = await runtime.backend.invoke(request, options);
  deadline?.check("sqlite.invoke");
  return result;
}

class TransactionFacadeScope {
  private active = true;
  private readonly children = new Set<TransactionFacadeScope>();
  constructor(readonly token: bigint, private readonly parent?: TransactionFacadeScope) {
    parent?.children.add(this);
  }
  createChild(token: bigint): TransactionFacadeScope {
    return new TransactionFacadeScope(token, this);
  }
  invalidate(): void {
    if (!this.active) return;
    this.active = false;
    for (const child of [...this.children]) child.invalidate();
    this.children.clear();
    this.parent?.children.delete(this);
  }
  get usable(): boolean {
    return this.active && (this.parent?.usable ?? true);
  }
}

class SqliteTenantTransaction implements TenantTransaction {
  private static nextScopeToken = 1n;
  private readonly scope: TransactionFacadeScope;
  constructor(
    private readonly runtime: SqliteTenantRuntime,
    private readonly databaseId: DatabaseId,
    private readonly generation: bigint,
    private readonly lease: SqliteLease,
    private readonly depth: number,
    private readonly timeoutMs: number,
    scope?: TransactionFacadeScope,
  ) {
    this.scope = scope ?? new TransactionFacadeScope(SqliteTenantTransaction.nextScopeToken++);
  }

  async execute(sql: string, params?: SqlBindParameters, options?: CallOptions): Promise<ExecuteResult> {
    this.assertUsable("sqlite.tx.execute");
    assertRuntimeSql(sql, "sqlite.tx.execute");
    return await this.runtime.backend.invoke<ExecuteResult>({ kind: "execute", databaseId: this.databaseId, generation: this.generation, sql, ...(params === undefined ? {} : { params }) }, options);
  }

  async query<T = Record<string, unknown>>(sql: string, params?: SqlBindParameters, options?: CallOptions): Promise<readonly T[]> {
    this.assertUsable("sqlite.tx.query");
    assertRuntimeSql(sql, "sqlite.tx.query");
    return await this.runtime.backend.invoke<readonly T[]>({ kind: "query", databaseId: this.databaseId, generation: this.generation, sql, ...(params === undefined ? {} : { params }) }, options) as readonly T[];
  }

  stream<T = Record<string, unknown>>(sql: string, params?: SqlBindParameters, options?: CallOptions): AsyncIterable<T> {
    this.assertUsable("sqlite.tx.stream");
    return sqliteRowsStream<T>(this.runtime, this.databaseId, sql, params, options);
  }

  async transaction<T>(callback: (transaction: TenantTransaction) => T | Promise<T>, options: TransactionOptions = {}, callOptions?: CallOptions): Promise<T> {
    this.assertUsable("sqlite.tx.nested");
    if (options.mode !== undefined || options.readOnly !== undefined || options.postgresIsolation !== undefined) {
      throw new TenantDbError("MIGRATION_FAILED", { op: "sqlite.tx.nested", backend: "sqlite", retryable: false, message: "nested SQLite savepoints cannot change transaction mode, read-only enforcement, or PostgreSQL isolation" });
    }
    const token = SqliteTenantTransaction.nextScopeToken++;
    const name = `tdb_sp_${token.toString(10)}`;
    await this.runtime.backend.invoke({ kind: "transaction-control", databaseId: this.databaseId, generation: this.generation, action: "savepoint", savepoint: name }, callOptions);
    const childScope = this.scope.createChild(token);
    const nested = new SqliteTenantTransaction(this.runtime, this.databaseId, this.generation, this.lease, this.depth + 1, this.timeoutMs, childScope);
    try {
      const result = await callback(nested);
      await this.runtime.backend.invoke({ kind: "transaction-control", databaseId: this.databaseId, generation: this.generation, action: "release-savepoint", savepoint: name }, callOptions);
      return result;
    } catch (error) {
      try { await this.runtime.backend.invoke({ kind: "transaction-control", databaseId: this.databaseId, generation: this.generation, action: "rollback-to-savepoint", savepoint: name }); } catch { /* preserve nested error */ }
      throw error;
    } finally {
      childScope.invalidate();
    }
  }

  async runCallbackGuard<T>(callback: (transaction: TenantTransaction) => T | Promise<T>): Promise<T> {
    const timeout = this.timeoutMs;
    let timer: NodeJS.Timeout | undefined;
    try {
      return await Promise.race([
        Promise.resolve().then(() => callback(this)),
        new Promise<T>((_resolve, reject) => {
          timer = setTimeout(() => reject(new TenantDbError("DEADLINE_EXCEEDED", { op: "sqlite.transaction.callback", backend: "sqlite", retryable: false, message: "SQLite transaction callback timeout expired" })), timeout);
          timer.unref();
        }),
      ]);
    } finally {
      if (timer !== undefined) clearTimeout(timer);
      this.scope.invalidate();
    }
  }

  private assertUsable(op: string): void {
    this.lease.assertValid(op);
    if (!this.scope.usable) throw new TenantDbError("DATABASE_CLOSED", { op, backend: "sqlite", retryable: false, message: "transaction facade is outside its lexical scope" });
  }
}
