import { postgresError } from "./keys.js";
import type {
  PostgresConnectionConfig,
  PostgresPoolerCompatibilityResult,
  PostgresPoolerMode,
  PostgresPoolProfile,
  PostgresReleaseMode,
  PostgresRuntimeOptions,
} from "./types.js";

export function evaluatePoolerCompatibility(input: {
  readonly poolerMode: PostgresPoolerMode;
  readonly releaseMode: PostgresReleaseMode;
  readonly profile: PostgresPoolProfile;
  readonly closedProfileProof?: boolean;
  readonly purpose?: "runtime" | "control" | "migrator" | "operator";
}): PostgresPoolerCompatibilityResult {
  if (input.purpose === "migrator" && input.poolerMode === "transaction") {
    return { supported: false, releaseMode: input.releaseMode, reason: "schema-reconciler uses session-level advisory locks; transaction pooling is forbidden for migrator connections" };
  }
  if (input.profile === "arbitrary-raw-sql") {
    if (input.poolerMode === "transaction") {
      return { supported: false, releaseMode: input.releaseMode, reason: "arbitrary raw SQL is unsupported through transaction pooling because client-side reset may reach another backend" };
    }
    if (input.releaseMode === "controlled") {
      return { supported: false, releaseMode: input.releaseMode, reason: "controlled reset is not proven for arbitrary raw SQL" };
    }
    return { supported: input.releaseMode === "strict" || input.releaseMode === "unsafe-no-reset", releaseMode: input.releaseMode, reason: input.releaseMode === "strict" ? "strict reset supports direct/session-pooled arbitrary SQL" : "unsafe no-reset is an explicit benchmark/trusted-workload opt-out" };
  }
  if (input.profile === "closed-tenant-api") {
    if (input.releaseMode === "controlled" && input.closedProfileProof !== true) {
      return { supported: false, releaseMode: input.releaseMode, reason: "controlled reset requires an explicit closed-profile proof" };
    }
    if (input.poolerMode === "transaction" && input.releaseMode !== "controlled" && input.releaseMode !== "unsafe-no-reset") {
      return { supported: false, releaseMode: input.releaseMode, reason: "transaction pooling requires controlled closed-profile proof or an explicit unsafe opt-out" };
    }
    return { supported: true, releaseMode: input.releaseMode, reason: "closed tenant API uses transaction-local state only" };
  }
  return { supported: true, releaseMode: input.releaseMode, reason: "benchmark/trusted workload profile" };
}

export function validatePostgresRuntimeOptions(options: PostgresRuntimeOptions): Required<Pick<PostgresRuntimeOptions, "releaseMode" | "profile">> {
  const releaseMode = options.releaseMode ?? "strict";
  const profile = options.profile ?? "arbitrary-raw-sql";
  const compatibility = evaluatePoolerCompatibility({
    poolerMode: options.connection.poolerMode ?? "direct",
    releaseMode,
    profile,
    ...(options.closedProfileProof === undefined ? {} : { closedProfileProof: options.closedProfileProof }),
    purpose: options.connection.purpose ?? "runtime",
  });
  if (!compatibility.supported) {
    throw postgresError("PROVISIONING_FAILED", "postgres.pool.validate", compatibility.reason);
  }
  if (releaseMode === "unsafe-no-reset" && options.allowUnsafeNoReset !== true) {
    throw postgresError("PROVISIONING_FAILED", "postgres.pool.validate", "unsafe-no-reset requires explicit benchmark/trusted-workload opt-in");
  }
  if (options.production === true) {
    const missing: string[] = [];
    if (options.connection.statementTimeoutMs === undefined) missing.push("statement_timeout");
    if (options.connection.lockTimeoutMs === undefined) missing.push("lock_timeout");
    if (options.connection.idleInTransactionSessionTimeoutMs === undefined) missing.push("idle_in_transaction_session_timeout");
    if (options.connection.applicationName.length === 0) missing.push("application_name");
    if (missing.length !== 0) {
      throw postgresError("PROVISIONING_FAILED", "postgres.pool.validate", `production PostgreSQL pool startup parameters are missing: ${missing.join(",")}`);
    }
  }
  if (options.isolation === "postgres-schema" && options.connection.prepare === true) {
    throw postgresError("PROVISIONING_FAILED", "postgres.pool.validate", "persistent prepared statements are disabled in postgres-schema mode");
  }
  return { releaseMode, profile };
}

export function validatePostgresConnectionConfig(
  config: PostgresConnectionConfig,
  purpose: "runtime" | "control" | "migrator" | "operator",
  options: { readonly profile?: PostgresPoolProfile; readonly releaseMode?: PostgresReleaseMode; readonly closedProfileProof?: boolean } = {},
): void {
  const compatibility = evaluatePoolerCompatibility({
    poolerMode: config.poolerMode ?? "direct",
    releaseMode: options.releaseMode ?? "strict",
    profile: options.profile ?? (purpose === "migrator" || purpose === "control" ? "closed-tenant-api" : "arbitrary-raw-sql"),
    closedProfileProof: options.closedProfileProof ?? (purpose === "migrator" || purpose === "control"),
    purpose,
  });
  if (!compatibility.supported) {
    throw postgresError(purpose === "migrator" ? "MIGRATION_FAILED" : "PROVISIONING_FAILED", "postgres.connection.validate", compatibility.reason);
  }
}

