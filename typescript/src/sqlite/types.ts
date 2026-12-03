import type { CallOptions } from "../core/call-options.js";
import type { JsonObject } from "../core/canonical-json.js";
import type { DatabaseId } from "../core/ids.js";
import type { ExecuteResult, SqlBindParameters } from "../core/tenant-api.js";
import type { UtcTimestamp } from "../core/timestamps.js";

export type SqliteExecutionMode = "direct" | "worker";

export type SqliteLeaseType =
  | "operation"
  | "transaction"
  | "rows"
  | "backup"
  | "reconciliation"
  | "checkpoint"
  | "restore"
  | "maintenance"
  | "provisioning";

export type SqliteHandleState =
  | "opening"
  | "active"
  | "draining"
  | "closing"
  | "closed"
  | "deleting"
  | "fenced"
  | "failed"
  | "quarantined";

export interface SqliteQueueMetrics {
  readonly depth: number;
  readonly running: number;
  readonly oldestWaitMs: number;
  readonly perWorker: readonly {
    readonly workerIndex: number;
    readonly queued: number;
    readonly running: number;
    readonly oldestWaitMs: number;
  }[];
}

export interface HandleReport {
  readonly databaseId: DatabaseId;
  readonly generation: bigint;
  readonly ownerEpoch?: bigint;
  readonly state: SqliteHandleState;
  readonly leaseCount: number;
  readonly leasesByType: JsonObject;
  readonly statementCacheEntries: number;
  readonly openCursors: number;
  readonly workerIndex?: number;
  readonly createdAt: UtcTimestamp;
  readonly openedAt?: UtcTimestamp;
  readonly lastUsedAt: UtcTimestamp;
  readonly closeAttempted: boolean;
  readonly closeVerified: boolean;
}

export interface PoolReport {
  readonly executionMode: SqliteExecutionMode;
  readonly workerCount: number;
  readonly maxOpenDatabases: number;
  readonly openDatabaseCount: number;
  readonly activeDatabaseCount: number;
  readonly openingDatabaseCount: number;
  readonly drainingDatabaseCount: number;
  readonly closingDatabaseCount: number;
  readonly failedDatabaseCount: number;
  readonly quarantinedDatabaseCount: number;
  readonly totalLeaseCount: number;
  readonly statementCacheEntries: number;
  readonly processStatementCacheCap: number;
  readonly queue: SqliteQueueMetrics;
  readonly handles: readonly HandleReport[];
  readonly generatedAt: UtcTimestamp;
}

export interface SqliteEngineOptions {
  readonly executionMode?: SqliteExecutionMode;
  readonly workerCount?: number;
  readonly maxOpenDatabases?: number;
  readonly maxQueuedOperations?: number;
  readonly busyTimeoutMs?: number;
  readonly transactionCallbackTimeoutMs?: number;
  readonly idleCloseMs?: number;
  readonly statementCachePerDatabase?: number;
  readonly processStatementCacheCap?: number;
  readonly maxConcurrentOperationsPerWorker?: number;
}

export const SQLITE_DEFAULTS = {
  maxOpenDatabases: 128,
  idleCloseMs: 300_000,
  statementCachePerDatabase: 32,
  processStatementCacheCap: 2048,
  maxWriteTransactionMs: 30_000,
  maxReadTransactionMs: 30_000,
  busyTimeoutMs: 5000,
  journalSizeLimitBytes: 64 * 1024 * 1024,
  cacheSize: -1024,
  mmapSize: 0,
  walAutocheckpoint: 1000,
  pageSize: 4096,
  applicationId: 0x544e4442,
  metadataVersion: 1,
} as const;

export interface TenantDbIdentityRow {
  readonly namespaceId: string;
  readonly shardId: bigint;
  readonly databaseId: DatabaseId;
  readonly tenantKey?: string;
  readonly isolation: "sqlite-query" | "sqlite-database";
  readonly physicalShardIndex?: bigint;
  readonly lifecycleGeneration: bigint;
  readonly metadataVersion: bigint;
  readonly createdAtUnixMs: bigint;
}

export interface TenantDbSchemaStateRow {
  readonly schemaUnitId: string;
  readonly targetSchemaVersion: bigint;
  readonly appliedSchemaVersion?: bigint;
  readonly minimumToleratedSchemaVersion: bigint;
  readonly schemaFingerprint?: string;
  readonly state: "pending" | "claimed" | "reconciling" | "verifying" | "current" | "failed-retryable" | "failed-final" | "blocked";
  readonly updatedAtUnixMs: bigint;
}

export interface SqliteMetadataExpectation {
  readonly tenantKey?: string;
  readonly shardId: bigint;
  readonly databaseId: DatabaseId;
  readonly isolation: "sqlite-query" | "sqlite-database";
  readonly lifecycleGeneration?: bigint;
  readonly physicalShardIndex?: bigint;
}

export interface SqliteOpenDatabaseRequest {
  readonly databaseId: DatabaseId;
  readonly generation: bigint;
  readonly path: string;
  readonly busyTimeoutMs: number;
  readonly statementCachePerDatabase: number;
  readonly initializeMetadata?: {
    readonly namespaceId: string;
    readonly expectation: SqliteMetadataExpectation;
    readonly schemaUnitId: string;
    readonly targetSchemaVersion: bigint;
    readonly minimumToleratedSchemaVersion: bigint;
    readonly createdAtUnixMs: bigint;
  };
  readonly validateMetadata?: SqliteMetadataExpectation;
}

export interface SqliteOpenDatabaseResult {
  readonly databaseId: DatabaseId;
  readonly generation: bigint;
  readonly sqliteVersion: string;
  readonly applicationId: number;
  readonly userVersion: number;
  readonly journalMode: string;
}

interface DatabaseRequestBase {
  readonly databaseId: DatabaseId;
  readonly generation: bigint;
}

export interface SqliteExecuteRequest extends DatabaseRequestBase {
  readonly kind: "execute";
  readonly sql: string;
  readonly params?: SqlBindParameters;
}

export interface SqliteExecScriptRequest extends DatabaseRequestBase {
  readonly kind: "exec-script";
  readonly sql: string;
}

export interface SqliteQueryRequest extends DatabaseRequestBase {
  readonly kind: "query";
  readonly sql: string;
  readonly params?: SqlBindParameters;
}

export interface SqliteQueryReadOnlyRequest extends DatabaseRequestBase {
  readonly kind: "query-readonly";
  readonly sql: string;
  readonly params?: SqlBindParameters;
}

export interface SqliteStreamOpenRequest extends DatabaseRequestBase {
  readonly kind: "stream-open";
  readonly cursorId: string;
  readonly sql: string;
  readonly params?: SqlBindParameters;
}

export interface SqliteStreamNextRequest extends DatabaseRequestBase {
  readonly kind: "stream-next";
  readonly cursorId: string;
  readonly batchSize: number;
}

export interface SqliteStreamCloseRequest extends DatabaseRequestBase {
  readonly kind: "stream-close";
  readonly cursorId: string;
}

export interface SqliteTransactionControlRequest extends DatabaseRequestBase {
  readonly kind: "transaction-control";
  readonly action: "begin" | "commit" | "rollback" | "savepoint" | "release-savepoint" | "rollback-to-savepoint";
  readonly mode?: "deferred" | "immediate" | "exclusive";
  readonly readOnly?: boolean;
  readonly savepoint?: string;
}

export interface SqliteCheckpointRequest extends DatabaseRequestBase {
  readonly kind: "checkpoint";
  readonly mode: "passive" | "full" | "restart" | "truncate";
}

export interface SqliteCloseDatabaseRequest extends DatabaseRequestBase {
  readonly kind: "close-database";
}

export interface SqliteBackupDatabaseRequest extends DatabaseRequestBase {
  readonly kind: "backup-database";
  readonly destinationPath: string;
  readonly rate?: number;
}

export interface SqliteVacuumIntoRequest extends DatabaseRequestBase {
  readonly kind: "vacuum-into";
  readonly destinationPath: string;
}

export interface SqliteReconcileRequest extends DatabaseRequestBase {
  readonly kind: "reconcile";
  readonly desiredSql: string;
  readonly targetSchemaVersion: bigint;
  readonly minimumToleratedSchemaVersion: bigint;
  readonly schemaUnitId: string;
  readonly expectedFingerprint?: string;
  readonly ignoredObjectPrefixes: readonly string[];
  readonly ignoredObjectNames: readonly string[];
  readonly lockTimeoutMs: number;
  readonly verifyOnly: boolean;
  readonly updateSchemaState: boolean;
}

export interface SqliteReadSchemaStateRequest extends DatabaseRequestBase {
  readonly kind: "read-schema-state";
}

export type SqliteBackendRequest =
  | ({ readonly kind: "open-database" } & SqliteOpenDatabaseRequest)
  | SqliteExecuteRequest
  | SqliteExecScriptRequest
  | SqliteQueryRequest
  | SqliteQueryReadOnlyRequest
  | SqliteStreamOpenRequest
  | SqliteStreamNextRequest
  | SqliteStreamCloseRequest
  | SqliteTransactionControlRequest
  | SqliteCheckpointRequest
  | SqliteBackupDatabaseRequest
  | SqliteVacuumIntoRequest
  | SqliteReconcileRequest
  | SqliteReadSchemaStateRequest
  | SqliteCloseDatabaseRequest;

export interface SqliteReconcileWorkerResult {
  readonly outcome: "up-to-date" | "reconciled" | "verified" | "skipped";
  readonly desiredFingerprint: string;
  readonly actualFingerprintBefore: string;
  readonly actualFingerprintAfter?: string;
  readonly appliedChangeCount: number;
  readonly differenceCount: number;
  readonly durationMs: number;
  readonly schemaState?: TenantDbSchemaStateRow;
}

export interface SqliteStreamNextResult {
  readonly rows: readonly Record<string, unknown>[];
  readonly done: boolean;
}

export interface SqliteBackupWorkerResult {
  readonly destinationPath: string;
  readonly totalPages: bigint;
  readonly steps: number;
  readonly restarted: boolean;
}

export interface SqliteVacuumIntoWorkerResult {
  readonly destinationPath: string;
  readonly byteLength: bigint;
  readonly pageCountBefore: bigint;
  readonly pageCountAfter: bigint;
  readonly durationMs: number;
}

export interface SqliteCheckpointWorkerResult {
  readonly busy: boolean;
  readonly walFrames?: bigint;
  readonly checkpointedFrames?: bigint;
  readonly rawRows: readonly JsonObject[];
}

export interface SqliteCloseWorkerResult {
  readonly statementsFinalized: number;
  readonly connectionsClosed: number;
  readonly objectsOutstanding: number;
  readonly closeAttempted: boolean;
  readonly closeVerified: boolean;
}

export interface SqliteBackend {
  start(): Promise<void>;
  invoke<T = unknown>(request: SqliteBackendRequest, options?: CallOptions): Promise<T>;
  workerIndexFor(databaseId: DatabaseId): number | undefined;
  queueMetrics(): SqliteQueueMetrics;
  cancelDatabase(databaseId: DatabaseId, generation: bigint, reason: string): Promise<void>;
  close(options?: CallOptions): Promise<void>;
}

export type { ExecuteResult };
