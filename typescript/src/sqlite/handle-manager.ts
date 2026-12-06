import { randomUUID } from "node:crypto";
import { createUuidV7 } from "../core/ids.js";
import { type CallOptions, assertOperationCanStart } from "../core/call-options.js";
import type { JsonObject } from "../core/canonical-json.js";
import { TenantDbError } from "../core/errors.js";
import type { DatabaseId } from "../core/ids.js";
import type { CheckpointReport, CloseReport, DrainReport, DrainToken, WriteFence } from "../core/ports.js";
import { epochMillisecondsToTimestamp } from "../core/timestamps.js";
import { sidecarState, type SqliteFileSetPaths } from "./path-safety.js";
import type { PoolReport, SqliteBackend, SqliteCloseWorkerResult, SqliteHandleState, SqliteLeaseType, SqliteOpenDatabaseRequest, SqliteEngineOptions, HandleReport } from "./types.js";
import { SQLITE_DEFAULTS } from "./types.js";

export class SqliteLease {
  private released = false;
  private cancelCallback: (() => void) | undefined;
  constructor(
    readonly id: string,
    readonly type: SqliteLeaseType,
    readonly databaseId: DatabaseId,
    readonly generation: bigint,
    private readonly onRelease: (lease: SqliteLease) => void,
  ) {}
  get isReleased(): boolean { return this.released; }
  assertValid(op: string): void {
    if (this.released) {
      throw new TenantDbError("DATABASE_CLOSED", { op, backend: "sqlite", retryable: false, message: "SQLite lease was released before use" });
    }
  }
  onCancel(callback: () => void): void { this.cancelCallback = callback; }
  cancel(): void { this.cancelCallback?.(); }
  release(): void {
    if (this.released) return;
    this.released = true;
    this.onRelease(this);
  }
}

interface HandleEntry {
  databaseId: DatabaseId;
  generation: bigint;
  ownerEpoch?: bigint;
  state: SqliteHandleState;
  path: SqliteFileSetPaths;
  leases: Map<string, SqliteLease>;
  leasesByType: Map<SqliteLeaseType, number>;
  openPromise: Promise<HandleEntry>;
  openResolve: (entry: HandleEntry) => void;
  openReject: (error: unknown) => void;
  createdAtMs: number;
  openedAtMs?: number;
  lastUsedAtMs: number;
  workerIndex?: number;
  statementCacheEntries: number;
  openCursors: number;
  closeAttempted: boolean;
  closeVerified: boolean;
  activeFenceId?: string;
  fenceSequence: bigint;
  zeroLeaseWaiters: (() => void)[];
  idleTimer?: NodeJS.Timeout;
}

function nowIso() { return epochMillisecondsToTimestamp(Date.now()); }
function leaseError(op: string, state: SqliteHandleState): TenantDbError {
  const code = state === "fenced" || state === "deleting" ? "OWNER_FENCED" : state === "failed" || state === "quarantined" ? "DATABASE_CORRUPT" : "DATABASE_CLOSED";
  return new TenantDbError(code, { op, backend: "sqlite", retryable: state === "closing" || state === "draining", message: `SQLite handle is ${state}` });
}

function ownerUnreachable(op: string, databaseId: DatabaseId): TenantDbError {
  return new TenantDbError("OWNER_UNREACHABLE", { op, backend: "sqlite", retryable: true, message: `no live owner handle is reachable for ${databaseId}` });
}

export class SqliteHandleManager {
  private readonly entries = new Map<string, HandleEntry>();
  private readonly maxOpenDatabases: number;
  private readonly idleCloseMs: number;
  private nextGeneration = 1n;
  private closing = false;

  constructor(private readonly backend: SqliteBackend, private readonly options: SqliteEngineOptions = {}) {
    this.maxOpenDatabases = Math.max(1, options.maxOpenDatabases ?? SQLITE_DEFAULTS.maxOpenDatabases);
    this.idleCloseMs = Math.max(1, options.idleCloseMs ?? SQLITE_DEFAULTS.idleCloseMs);
  }

  open(
    databaseId: DatabaseId,
    path: SqliteFileSetPaths,
    request: Omit<SqliteOpenDatabaseRequest, "databaseId" | "generation" | "path">,
    validateAfterOpen?: (entry: { generation: bigint }) => Promise<void> | void,
    ownerEpoch?: bigint,
  ): Promise<{ generation: bigint }> {
    const op = "sqlite.handle.open";
    const existing = this.entries.get(databaseId);
    if (existing !== undefined) {
      if (existing.path.databasePath !== path.databasePath) {
        return Promise.reject(new TenantDbError("LIFECYCLE_OPERATION_CONFLICT", {
          op,
          backend: "sqlite",
          retryable: false,
          message: "SQLite handle registry identity cannot be rebound to a different file path",
        }));
      }
      return existing.openPromise.then(async ({ generation }) => {
        if (validateAfterOpen !== undefined) await validateAfterOpen({ generation });
        return { generation };
      });
    }
    if (this.closing) return Promise.reject(leaseError(op, "closed"));
    let capacityEviction: Promise<unknown> | undefined;
    if (this.openishCount() >= this.maxOpenDatabases) {
      const victim = [...this.entries.values()].filter((entry) => entry.state === "active" && entry.leases.size === 0)
        .sort((a, b) => a.lastUsedAtMs - b.lastUsedAtMs)[0];
      if (victim === undefined) {
        return Promise.reject(new TenantDbError("HANDLE_EXHAUSTED", { op, backend: "sqlite", retryable: true, message: "maximum open SQLite database count is exhausted" }));
      }
      capacityEviction = this.evict(victim.databaseId, "capacity-eviction", 5000).catch((error) => error);
    }
    const generation = this.nextGeneration++;
    let resolveOpen!: (entry: HandleEntry) => void;
    let rejectOpen!: (error: unknown) => void;
    const openPromise = new Promise<HandleEntry>((resolve, reject) => { resolveOpen = resolve; rejectOpen = reject; });
    const entry: HandleEntry = {
      databaseId, generation, state: "opening", path, leases: new Map(), leasesByType: new Map(), openPromise,
      openResolve: resolveOpen, openReject: rejectOpen, createdAtMs: Date.now(), lastUsedAtMs: Date.now(),
      ...(ownerEpoch === undefined ? {} : { ownerEpoch }), statementCacheEntries: 0, openCursors: 0, closeAttempted: false, closeVerified: false, fenceSequence: 0n, zeroLeaseWaiters: [],
      ...(this.backend.workerIndexFor(databaseId) === undefined ? {} : { workerIndex: this.backend.workerIndexFor(databaseId)! }),
    };
    this.entries.set(databaseId, entry);
    void (async () => {
      try {
        if (capacityEviction !== undefined) await capacityEviction;
        await this.backend.invoke({ kind: "open-database", databaseId, generation, path: path.databasePath, ...request });
        if (validateAfterOpen !== undefined) await validateAfterOpen({ generation });
        const current = this.entries.get(databaseId);
        if (current !== entry || entry.state !== "opening") throw leaseError(op, entry.state);
        entry.state = "active";
        entry.openedAtMs = Date.now();
        entry.lastUsedAtMs = entry.openedAtMs;
        this.scheduleIdleClose(entry);
        entry.openResolve(entry);
      } catch (error) {
        entry.state = "failed";
        this.entries.delete(databaseId);
        entry.openReject(error);
      }
    })();
    return openPromise.then(({ generation: openedGeneration }) => ({ generation: openedGeneration }));
  }

  acquire(databaseId: DatabaseId, type: SqliteLeaseType, op: string, expectedGeneration?: bigint): SqliteLease {
    const entry = this.entries.get(databaseId);
    if (entry === undefined) throw leaseError(op, "closed");
    if (entry.state !== "active" && !(entry.state === "fenced" && type === "backup")) throw leaseError(op, entry.state);
    if (expectedGeneration !== undefined && entry.generation !== expectedGeneration) throw leaseError(op, "closed");
    const lease = new SqliteLease(randomUUID(), type, databaseId, entry.generation, (released) => this.release(entry, released));
    entry.leases.set(lease.id, lease);
    entry.leasesByType.set(type, (entry.leasesByType.get(type) ?? 0) + 1);
    entry.lastUsedAtMs = Date.now();
    if (entry.idleTimer !== undefined) clearTimeout(entry.idleTimer);
    return lease;
  }

  entryState(databaseId: DatabaseId): SqliteHandleState | "absent" {
    return this.entries.get(databaseId)?.state ?? "absent";
  }

  generation(databaseId: DatabaseId): bigint | undefined { return this.entries.get(databaseId)?.generation; }

  ownerEpoch(databaseId: DatabaseId): bigint | undefined { return this.entries.get(databaseId)?.ownerEpoch; }

  async evict(databaseId: DatabaseId, reason: string, deadlineMs: number, options?: CallOptions): Promise<CloseReport> {
    const token = await this.beginDrain(databaseId, reason, deadlineMs, options);
    await this.awaitDrain(token, options);
    return this.closeAndVerify(databaseId, options);
  }

  async fence(databaseId: DatabaseId, reason: string, deadlineMs: number, deleting = false, options?: CallOptions): Promise<CloseReport> {
    const entry = this.entries.get(databaseId);
    if (entry === undefined) throw ownerUnreachable("sqlite.handle.fence", databaseId);
    entry.state = deleting ? "deleting" : "fenced";
    for (const lease of entry.leases.values()) lease.cancel();
    const token = await this.beginDrain(databaseId, reason, deadlineMs, options);
    await this.cancelExpiredLeases(token, options);
    return this.closeAndVerify(databaseId, options);
  }

  async beginDrain(databaseId: DatabaseId, reason: string, deadlineMs: number, options?: CallOptions): Promise<DrainToken> {
    assertOperationCanStart(options, "sqlite.handle.beginDrain");
    const entry = this.entries.get(databaseId);
    if (entry === undefined) throw leaseError("sqlite.handle.beginDrain", "closed");
    if (entry.state === "active") entry.state = "draining";
    if (entry.idleTimer !== undefined) clearTimeout(entry.idleTimer);
    return {
      databaseId,
      generation: entry.generation,
      deadlineAt: epochMillisecondsToTimestamp(Date.now() + deadlineMs),
      reason,
      initialLeaseSnapshot: this.leasesByTypeJson(entry),
    };
  }

  async awaitDrain(token: DrainToken, options?: CallOptions): Promise<DrainReport> {
    assertOperationCanStart(options, "sqlite.handle.awaitDrain");
    const started = Date.now();
    const entry = this.entries.get(token.databaseId);
    if (entry === undefined || entry.generation !== token.generation) throw leaseError("sqlite.handle.awaitDrain", "closed");
    const deadlineMs = Date.parse(token.deadlineAt);
    while (entry.leases.size > 0 && Date.now() < deadlineMs) {
      await new Promise<void>((resolve) => {
        const waiter = () => resolve();
        entry.zeroLeaseWaiters.push(waiter);
        setTimeout(() => {
          const index = entry.zeroLeaseWaiters.indexOf(waiter);
          if (index >= 0) entry.zeroLeaseWaiters.splice(index, 1);
          resolve();
        }, Math.max(1, Math.min(10, deadlineMs - Date.now()))).unref();
      });
    }
    return this.drainReport(entry, token, started, undefined);
  }

  async cancelExpiredLeases(token: DrainToken, options?: CallOptions): Promise<DrainReport> {
    assertOperationCanStart(options, "sqlite.handle.cancelExpiredLeases");
    const started = Date.now();
    const entry = this.entries.get(token.databaseId);
    if (entry === undefined || entry.generation !== token.generation) throw leaseError("sqlite.handle.cancelExpiredLeases", "closed");
    const deadlineMs = Date.parse(token.deadlineAt);
    let cancelled = 0;
    if (Date.now() >= deadlineMs || entry.state === "fenced" || entry.state === "deleting") {
      if (entry.leases.size > 0) {
        await this.backend.cancelDatabase(token.databaseId, entry.generation, token.reason);
      }
      for (const lease of [...entry.leases.values()]) {
        lease.cancel();
        lease.release();
        cancelled += 1;
      }
    }
    const report = this.drainReport(entry, token, started, undefined);
    return { ...report, cancelledLeaseCount: report.cancelledLeaseCount + cancelled };
  }


  /** Freeze new tenant-visible work for a movement. Protocol-owned backup leases remain admitted. */
  async freezeWrites(databaseId: DatabaseId, movementId?: string, options?: CallOptions): Promise<WriteFence> {
    assertOperationCanStart(options, "sqlite.handle.freezeWrites");
    const entry = this.entries.get(databaseId);
    if (entry === undefined) throw ownerUnreachable("sqlite.handle.freezeWrites", databaseId);
    if (entry.state !== "active" && entry.state !== "draining" && entry.state !== "fenced") throw leaseError("sqlite.handle.freezeWrites", entry.state);
    if (entry.activeFenceId !== undefined && entry.state === "fenced") {
      const existing = this.entries.get(databaseId);
      return { fenceId: entry.activeFenceId, databaseId, ownerEpoch: existing?.ownerEpoch ?? entry.ownerEpoch ?? 0n, ...(movementId === undefined ? {} : { movementId }), fenceSequence: entry.fenceSequence, scope: "application-writes-and-tenantdb-content", state: "active", createdAt: nowIso() };
    }
    entry.state = "fenced";
    entry.fenceSequence += 1n;
    entry.activeFenceId = createUuidV7();
    if (entry.idleTimer !== undefined) clearTimeout(entry.idleTimer);
    return { fenceId: entry.activeFenceId, databaseId, ownerEpoch: entry.ownerEpoch ?? 0n, ...(movementId === undefined ? {} : { movementId }), fenceSequence: entry.fenceSequence, scope: "application-writes-and-tenantdb-content", state: "active", createdAt: nowIso() };
  }

  async releaseWriteFence(writeFenceId: string, reason: string, options?: CallOptions): Promise<WriteFence> {
    assertOperationCanStart(options, "sqlite.handle.releaseWriteFence");
    void reason;
    const entry = [...this.entries.values()].find((candidate) => candidate.activeFenceId === writeFenceId);
    if (entry === undefined) throw leaseError("sqlite.handle.releaseWriteFence", "closed");
    const fence: WriteFence = { fenceId: writeFenceId, databaseId: entry.databaseId, ownerEpoch: entry.ownerEpoch ?? 0n, fenceSequence: entry.fenceSequence, scope: "application-writes-and-tenantdb-content", state: "released", createdAt: nowIso(), releasedAt: nowIso() };
    delete entry.activeFenceId;
    if (entry.state === "fenced") {
      entry.state = "active";
      if (entry.leases.size === 0) this.scheduleIdleClose(entry);
    }
    return fence;
  }

  /** Verify that the exact durable fence still owns a zero-lease quiescent handle. */
  async verifyWriteFenceQuiescent(databaseId: DatabaseId, writeFenceId: string, options?: CallOptions): Promise<JsonObject> {
    assertOperationCanStart(options, "sqlite.handle.verifyWriteFenceQuiescent");
    const entry = this.entries.get(databaseId);
    if (entry === undefined) throw ownerUnreachable("sqlite.handle.verifyWriteFenceQuiescent", databaseId);
    if (entry.state !== "fenced" || entry.activeFenceId !== writeFenceId) {
      throw new TenantDbError("OWNER_FENCED", { op: "sqlite.handle.verifyWriteFenceQuiescent", backend: "sqlite", retryable: false, message: "active write fence evidence does not match the owner handle" });
    }
    if (entry.leases.size !== 0) {
      throw new TenantDbError("DATABASE_BUSY", { op: "sqlite.handle.verifyWriteFenceQuiescent", backend: "sqlite", retryable: true, message: "owner handle still has outstanding leases" });
    }
    return {
      databaseId,
      writeFenceId,
      ownerEpoch: (entry.ownerEpoch ?? 0n).toString(),
      fenceSequence: entry.fenceSequence.toString(),
      generation: entry.generation.toString(),
      handleState: entry.state,
      zeroLeases: true,
      verifiedAt: nowIso(),
    } as JsonObject;
  }

  async checkpointAfterDrain(databaseId: DatabaseId, mode: string, options?: CallOptions): Promise<CheckpointReport> {
    assertOperationCanStart(options, "sqlite.handle.checkpointAfterDrain");
    const entry = this.entries.get(databaseId);
    if (entry === undefined) throw ownerUnreachable("sqlite.handle.checkpointAfterDrain", databaseId);
    const result = await this.backend.invoke<{ busy: boolean; walFrames?: bigint; checkpointedFrames?: bigint }>({ kind: "checkpoint", databaseId, generation: entry.generation, mode: mode === "truncate" ? "truncate" : "full" });
    return { databaseId, mode, checkpointed: result.busy !== true, evidence: { ...(result.walFrames === undefined ? {} : { walFrames: result.walFrames.toString() }), ...(result.checkpointedFrames === undefined ? {} : { checkpointedFrames: result.checkpointedFrames.toString() }) } };
  }

  async closeAndVerify(databaseId: DatabaseId, options?: CallOptions): Promise<CloseReport> {
    assertOperationCanStart(options, "sqlite.handle.closeAndVerify");
    const entry = this.entries.get(databaseId);
    if (entry === undefined) throw ownerUnreachable("sqlite.handle.closeAndVerify", databaseId);
    if (entry.leases.size > 0) {
      throw new TenantDbError("DATABASE_BUSY", { op: "sqlite.handle.closeAndVerify", backend: "sqlite", retryable: true, message: "SQLite handle close was attempted with outstanding leases" });
    }
    entry.state = "closing";
    let workerResult: SqliteCloseWorkerResult | undefined;
    let error: unknown;
    try {
      workerResult = await this.backend.invoke<SqliteCloseWorkerResult>({ kind: "close-database", databaseId, generation: entry.generation });
    } catch (closeError) {
      error = closeError;
    }
    entry.closeAttempted = true;
    entry.closeVerified = workerResult?.closeVerified === true && workerResult.objectsOutstanding === 0;
    const outcome = entry.closeVerified ? "verified-closed" as const : "close-failed-quarantined" as const;
    entry.state = entry.closeVerified ? "closed" : "quarantined";
    if (entry.closeVerified) this.entries.delete(databaseId);
    return {
      databaseId,
      generation: entry.generation,
      statementsFinalized: workerResult?.statementsFinalized ?? 0,
      connectionsClosed: workerResult?.connectionsClosed ?? 0,
      objectsOutstanding: workerResult?.objectsOutstanding ?? entry.leases.size,
      closeAttempted: true,
      closeVerified: entry.closeVerified,
      sidecarState: sidecarState(entry.path),
      outcome,
      ...(error instanceof TenantDbError ? { errorCode: error.code } : error === undefined ? {} : { errorCode: "DATABASE_CLOSED" }),
    };
  }

  noteResources(databaseId: DatabaseId, statements: number, cursors: number): void {
    const entry = this.entries.get(databaseId);
    if (entry !== undefined) {
      entry.statementCacheEntries = statements;
      entry.openCursors = cursors;
    }
  }

  handleReport(databaseId: DatabaseId): HandleReport | undefined {
    const entry = this.entries.get(databaseId);
    if (entry === undefined) return undefined;
    return this.reportEntry(entry);
  }

  poolReport(): PoolReport {
    const handles = [...this.entries.values()].map((entry) => this.reportEntry(entry));
    const count = (state: SqliteHandleState) => handles.filter((handle) => handle.state === state).length;
    return {
      executionMode: this.options.executionMode ?? "worker",
      workerCount: this.options.workerCount ?? Math.min(4, 4),
      maxOpenDatabases: this.maxOpenDatabases,
      openDatabaseCount: handles.length,
      activeDatabaseCount: count("active"),
      openingDatabaseCount: count("opening"),
      drainingDatabaseCount: count("draining"),
      closingDatabaseCount: count("closing"),
      failedDatabaseCount: count("failed"),
      quarantinedDatabaseCount: count("quarantined"),
      totalLeaseCount: handles.reduce((sum, handle) => sum + handle.leaseCount, 0),
      statementCacheEntries: handles.reduce((sum, handle) => sum + handle.statementCacheEntries, 0),
      processStatementCacheCap: this.options.processStatementCacheCap ?? SQLITE_DEFAULTS.processStatementCacheCap,
      queue: this.backend.queueMetrics(),
      handles,
      generatedAt: nowIso(),
    };
  }

  async closeAll(deadlineMs = 5000): Promise<readonly CloseReport[]> {
    this.closing = true;
    const reports: CloseReport[] = [];
    for (const entry of [...this.entries.values()]) {
      try { reports.push(await this.fence(entry.databaseId, "runtime-close", deadlineMs)); }
      catch (error) {
        reports.push({ databaseId: entry.databaseId, generation: entry.generation, statementsFinalized: 0, connectionsClosed: 0, objectsOutstanding: entry.leases.size, closeAttempted: true, closeVerified: false, sidecarState: "unknown", outcome: "failed", errorCode: error instanceof TenantDbError ? error.code : "DATABASE_CLOSED" });
      }
    }
    return reports;
  }

  private release(entry: HandleEntry, lease: SqliteLease): void {
    if (!entry.leases.delete(lease.id)) return;
    const count = Math.max(0, (entry.leasesByType.get(lease.type) ?? 0) - 1);
    if (count === 0) entry.leasesByType.delete(lease.type); else entry.leasesByType.set(lease.type, count);
    entry.lastUsedAtMs = Date.now();
    if (entry.leases.size === 0) {
      for (const waiter of entry.zeroLeaseWaiters.splice(0)) waiter();
      if (entry.state === "active") this.scheduleIdleClose(entry);
    }
  }

  private scheduleIdleClose(entry: HandleEntry): void {
    if (entry.idleTimer !== undefined) clearTimeout(entry.idleTimer);
    entry.idleTimer = setTimeout(() => {
      if (entry.state === "active" && entry.leases.size === 0) void this.evict(entry.databaseId, "idle-close", 5000).catch(() => undefined);
    }, this.idleCloseMs);
    entry.idleTimer.unref();
  }

  private drainReport(entry: HandleEntry, token: DrainToken, started: number, errorCode: string | undefined): DrainReport {
    const initialTotal = Object.values(token.initialLeaseSnapshot).reduce<number>((sum, value) => sum + (typeof value === "number" ? value : 0), 0);
    return {
      databaseId: entry.databaseId,
      generation: entry.generation,
      reason: token.reason,
      deadline: token.deadlineAt,
      initialLeaseCount: initialTotal,
      remainingLeaseCount: entry.leases.size,
      cancelledLeaseCount: 0,
      leasesByType: Object.fromEntries(Object.entries(this.leasesByTypeJson(entry)).map(([key, value]) => [key, Number(value)])) as JsonObject,
      zeroLeasesReached: entry.leases.size === 0,
      leakedWorkRefs: [...entry.leases.values()].map((lease) => lease.id),
      durationMs: BigInt(Date.now() - started),
      ...(errorCode === undefined ? {} : { errorCode }),
    };
  }

  private leasesByTypeJson(entry: HandleEntry): JsonObject {
    return Object.fromEntries([...entry.leasesByType.entries()].sort(([a], [b]) => a.localeCompare(b))) as JsonObject;
  }

  private reportEntry(entry: HandleEntry): HandleReport {
    return {
      databaseId: entry.databaseId,
      generation: entry.generation,
      ...(entry.ownerEpoch === undefined ? {} : { ownerEpoch: entry.ownerEpoch }),
      state: entry.state,
      leaseCount: entry.leases.size,
      leasesByType: this.leasesByTypeJson(entry),
      statementCacheEntries: entry.statementCacheEntries,
      openCursors: entry.openCursors,
      ...(entry.workerIndex === undefined ? {} : { workerIndex: entry.workerIndex }),
      createdAt: epochMillisecondsToTimestamp(entry.createdAtMs),
      ...(entry.openedAtMs === undefined ? {} : { openedAt: epochMillisecondsToTimestamp(entry.openedAtMs) }),
      lastUsedAt: epochMillisecondsToTimestamp(entry.lastUsedAtMs),
      closeAttempted: entry.closeAttempted,
      closeVerified: entry.closeVerified,
    };
  }

  private openishCount(): number {
    return [...this.entries.values()].filter((entry) => entry.state === "opening" || entry.state === "active" || entry.state === "draining").length;
  }
}

function syntheticClosedReport(databaseId: DatabaseId, generation: bigint, sidecar: "wal-present" | "wal-empty" | "wal-absent" | "unknown"): CloseReport {
  return { databaseId, generation, statementsFinalized: 0, connectionsClosed: 0, objectsOutstanding: 0, closeAttempted: false, closeVerified: true, sidecarState: sidecar, outcome: "verified-closed" };
}
