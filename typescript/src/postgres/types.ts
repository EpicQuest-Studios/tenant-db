import type { JsonObject } from "../core/canonical-json.js";
import type { TenantId, TenantKey } from "../core/ids.js";
import type { TenantLifecycleState } from "../core/records.js";

export type PostgresIsolationMode = "postgres-query" | "postgres-schema";
export type PostgresReleaseMode = "strict" | "controlled" | "unsafe-no-reset";
export type PostgresPoolerMode = "direct" | "session" | "transaction";
export type PostgresPoolProfile = "closed-tenant-api" | "arbitrary-raw-sql" | "benchmark-trusted";
export type PostgresConnectionPurpose = "runtime" | "control" | "migrator" | "operator";

export interface PostgresConnectionConfig {
  readonly url: string;
  readonly maxConnections?: number;
  readonly applicationName: string;
  readonly statementTimeoutMs?: number;
  readonly lockTimeoutMs?: number;
  readonly idleInTransactionSessionTimeoutMs?: number;
  readonly idleSessionTimeoutMs?: number;
  readonly queueTimeoutMs?: number;
  readonly connectTimeoutMs?: number;
  readonly prepare?: boolean;
  readonly searchPath?: readonly string[];
  readonly poolerMode?: PostgresPoolerMode;
  readonly purpose?: PostgresConnectionPurpose;
  readonly extraStartupParameters?: Readonly<Record<string, string | number | boolean>>;
}

export interface PostgresRuntimeOptions {
  readonly connection: PostgresConnectionConfig;
  readonly isolation: PostgresIsolationMode;
  readonly releaseMode?: PostgresReleaseMode;
  readonly profile?: PostgresPoolProfile;
  /**
   * Controlled reset is a closed-profile optimization. This flag is explicit proof,
   * not a convenience switch: arbitrary raw SQL profiles must use strict reset.
   */
  readonly closedProfileProof?: boolean;
  readonly allowUnsafeNoReset?: boolean;
  readonly production?: boolean;
  readonly expectedSessionUser?: string;
  readonly expectedSearchPath?: string;
  /**
   * Strong isolation is the default conformance profile. Unsafe raw SQL is an
   * explicitly weaker non-conformance profile and must be paired with
   * strongIsolation:false plus allowUnsafeRawSql:true.
   */
  readonly strongIsolation?: boolean;
  readonly allowUnsafeRawSql?: boolean;
  /** Optional startup topology budget; invalid topology fails construction. */
  readonly connectionBudget?: PostgresConnectionBudgetDeclaration;
}

export interface PostgresPoolTelemetry {
  readonly maxConnections: number;
  readonly connections: number;
  readonly opening: number;
  readonly idle: number;
  readonly inUse: number;
  readonly waiting: number;
  readonly acquireCount: bigint;
  readonly acquireTimeoutCount: bigint;
  readonly acquireWaitNanosecondsTotal: bigint;
  readonly releaseCount: bigint;
  readonly resetCount: bigint;
  readonly resetFailureCount: bigint;
  readonly resetDurationNanosecondsTotal: bigint;
  readonly dirtyConnectionCount: bigint;
  readonly destroyedConnectionCount: bigint;
  readonly tenantContextFailureCount: bigint;
  readonly lifecycleGuardFailureCount: bigint;
  readonly rlsVerificationFailureCount: bigint;
  readonly searchPathInvariantFailureCount: bigint;
  readonly advisoryLockWaitCount: bigint;
  readonly advisoryLockTimeoutCount: bigint;
}

export interface PostgresTenantContext {
  readonly tenantId: TenantId;
  readonly tenantKey: TenantKey;
  readonly authenticatedPrincipalRef: string;
  readonly schemaName?: string;
}

export interface PostgresTenantLifecycleRow {
  readonly tenantKey: TenantKey;
  readonly state: TenantLifecycleState;
  readonly lifecycleGeneration: bigint;
  readonly schemaName?: string;
  readonly recordVersion: bigint;
  readonly updatedAt: Date;
}

export interface PostgresTenantProvisionResult {
  readonly tenantId: TenantId;
  readonly tenantKey: TenantKey;
  readonly isolation: PostgresIsolationMode;
  readonly schemaName?: string;
  readonly state: TenantLifecycleState;
  readonly lifecycleGeneration: bigint;
}

export interface PostgresRlsVerificationReport {
  readonly schemaName: string;
  readonly tableName: string;
  readonly rowSecurityEnabled: boolean;
  readonly rowSecurityForced: boolean;
  readonly policyExists: boolean;
  readonly policyForRuntimeRole: boolean;
  readonly usingExpressionPresent: boolean;
  readonly withCheckExpressionPresent: boolean;
  readonly tenantKeyIndexPresent: boolean;
  readonly valid: boolean;
  readonly findings: readonly string[];
}

export interface PostgresRoleVerificationReport {
  readonly valid: boolean;
  readonly findings: readonly string[];
  readonly roles: Readonly<Record<string, {
    readonly exists: boolean;
    readonly login: boolean;
    readonly superuser: boolean;
    readonly bypassRls: boolean;
  }>>;
  readonly migratorInheritsOwner: boolean;
  readonly runtimeLifecyclePrivileges: Readonly<Record<"SELECT" | "INSERT" | "UPDATE" | "DELETE", boolean>>;
  readonly runtimeSchemaStatePrivileges: Readonly<Record<"SELECT" | "INSERT" | "UPDATE" | "DELETE", boolean>>;
}

export interface PostgresObjectGovernanceReport {
  readonly valid: boolean;
  readonly findings: readonly string[];
  readonly objectsChecked: number;
  readonly ownerViolations: readonly string[];
  readonly securityDefinerFunctions: readonly string[];
  readonly defaultPrivilegesPresent: boolean;
  readonly extensionViolations: readonly string[];
  readonly sharedObjectViolations: readonly string[];
  readonly sharedObjectsChecked: number;
}

export interface PostgresLifecycleOperationRow {
  readonly operationId: string;
  readonly idempotencyKey: string;
  readonly tenantKey: TenantKey;
  readonly kind: string;
  readonly state: string;
  readonly priorTenantState?: TenantLifecycleState;
  readonly targetTenantState?: TenantLifecycleState;
  readonly actorRef: string;
  readonly reason: string;
  readonly recordVersion: bigint;
}

export interface PostgresConnectionBudgetDeclaration {
  readonly budgetVersion: string;
  readonly maxConnections: number;
  readonly superuserReservedConnections: number;
  readonly headroom: number;
  readonly applications: readonly {
    readonly name: string;
    readonly instances: number;
    readonly autoscalingMaximumInstances?: number;
    readonly pools: readonly {
      readonly name: string;
      readonly maxServerConnections: number;
    }[];
  }[];
  readonly reconciliationWorkers: number;
  readonly connectionsPerReconcile?: number;
  readonly backgroundJobs: number;
  readonly migrations: number;
  readonly backupOperatorConnections: number;
  readonly otherApplications: number;
}

export interface PostgresConnectionBudgetEvaluation {
  readonly valid: boolean;
  readonly serverConnectionsRequired: number;
  readonly effectiveServerLimit: number;
  readonly remainingHeadroom: number;
  readonly applicationConnections: number;
  readonly reconciliationConnections: number;
  readonly findings: readonly string[];
}

export interface PostgresObservedConnectionUtilization {
  readonly total: number;
  readonly byUser: Readonly<Record<string, number>>;
  readonly byApplication: Readonly<Record<string, number>>;
  readonly byState: Readonly<Record<string, number>>;
}

export interface PostgresPoolerCompatibilityResult {
  readonly supported: boolean;
  readonly releaseMode: PostgresReleaseMode;
  readonly reason: string;
}

export interface PostgresInventoryTable {
  readonly schema: string;
  readonly table: string;
  readonly tenantKeyColumn?: string;
  readonly ownership: "tenant" | "shared-reference" | "internal" | "derived";
  readonly includeInTenantExport: boolean;
  readonly exportOrder: number;
  readonly eraseOrder: number;
  readonly foreignKeys?: readonly JsonObject[];
  readonly piiColumns?: readonly string[];
  readonly exclusionReason?: string;
}

export interface PostgresDataInventory {
  readonly inventoryVersion: string;
  readonly tables: readonly PostgresInventoryTable[];
}

export interface PostgresEraseCheckpoint {
  readonly erasureId: string;
  readonly schemaName: string;
  readonly tableName: string;
  readonly rowsAffected: bigint;
  readonly completedAt: Date;
}

export interface PostgresErasureResult {
  readonly erasureId: string;
  readonly tenantKey: TenantKey;
  readonly scope: "tenant" | "data-subject";
  readonly rowsAffected: bigint;
  readonly residualRows: bigint;
  readonly checkpoints: readonly PostgresEraseCheckpoint[];
  readonly tombstoneRegistered: boolean;
  readonly evidenceHash: string;
  /** Honest propagation state by copy class; absent means not claimed/propagated. */
  readonly copyPropagation?: import("../core/records.js").CopyPropagation;
}

export const POSTGRES_SCHEMA_ISOLATION_DOCUMENTATION =
  "PostgreSQL SCHEMA mode is namespace and lifecycle isolation under a shared runtime role. " +
  "It is not a database-enforced privilege boundary: tenant resolution uses provisioned t_<hex> " +
  "schema names and transaction-local hardened search_path values with pg_catalog first and no public entry.";

export const POSTGRES_COPY_CSV_SETTINGS = "FORMAT csv, HEADER true, NULL '\\N', QUOTE '\"', ESCAPE '\"'";

/** COPY TO profile matching the portable manifest quote:\"all\" declaration. */
export const POSTGRES_COPY_CSV_EXPORT_SETTINGS = `${POSTGRES_COPY_CSV_SETTINGS}, FORCE_QUOTE *`;
