import { createHash } from "node:crypto";
import { fork, type ChildProcess } from "node:child_process";
import { availableParallelism } from "node:os";
import { fileURLToPath } from "node:url";
import { assertOperationCanStart, createOperationDeadline, type CallOptions } from "../core/call-options.js";
import { TenantDbError } from "../core/errors.js";
import type { DatabaseId } from "../core/ids.js";
import { deserializeWorkerError } from "./error-mapping.js";
import { LocalSqliteBackendCore } from "./local-backend-core.js";
import type { SqliteBackend, SqliteBackendRequest, SqliteCloseWorkerResult, SqliteEngineOptions, SqliteQueueMetrics } from "./types.js";
import { SQLITE_DEFAULTS } from "./types.js";

function affinityIndex(databaseId: DatabaseId, workerCount: number): number {
  const digest = createHash("sha256").update(databaseId, "utf8").digest();
  return Number(digest.readUInt32BE(0) % workerCount);
}

function closedError(op: string): TenantDbError {
  return new TenantDbError("DATABASE_CLOSED", { op, backend: "sqlite", retryable: false, message: "SQLite executor is closed" });
}

export class DirectSqliteBackend implements SqliteBackend {
  private core: LocalSqliteBackendCore | undefined;
  private readonly lanes = new Map<string, Promise<void>>();
  private closing = false;
  constructor(private readonly options: SqliteEngineOptions = {}) {}
  async start(): Promise<void> {
    this.core ??= new LocalSqliteBackendCore(this.options.processStatementCacheCap ?? SQLITE_DEFAULTS.processStatementCacheCap);
  }
  async invoke<T = unknown>(request: SqliteBackendRequest, options?: CallOptions): Promise<T> {
    assertOperationCanStart(options, `sqlite.direct.${request.kind}`);
    if (this.closing || this.core === undefined) throw closedError("sqlite.direct.invoke");
    const deadline = createOperationDeadline(options);
    deadline?.check(`sqlite.direct.${request.kind}`);
    const core = this.core;
    const key = request.databaseId;
    const previous = this.lanes.get(key) ?? Promise.resolve();
    const run = previous.catch(() => undefined).then(async () => {
      deadline?.check(`sqlite.direct.${request.kind}`);
      const result = await core.handle(request) as T;
      deadline?.check(`sqlite.direct.${request.kind}`);
      return result;
    });
    const settled = run.then(() => undefined, () => undefined);
    this.lanes.set(key, settled);
    try {
      return await run;
    } finally {
      if (this.lanes.get(key) === settled && request.kind === "close-database") this.lanes.delete(key);
    }
  }
  workerIndexFor(_databaseId: DatabaseId): number | undefined { return undefined; }
  queueMetrics(): SqliteQueueMetrics {
    const pending = [...this.lanes.values()].length;
    return { depth: 0, running: pending, oldestWaitMs: 0, perWorker: [] };
  }
  async cancelDatabase(_databaseId: DatabaseId, _generation: bigint, _reason: string): Promise<void> {
    // Direct mode cannot preempt the main thread. Per-database lane serialization is
    // the safety boundary: a close request cannot overlap suspended asynchronous work.
  }
  async close(_options?: CallOptions): Promise<void> {
    this.closing = true;
    await Promise.all([...this.lanes.values()]);
    await this.core?.closeAll();
  }
}

interface PendingInvocation {
  readonly id: number;
  readonly request: SqliteBackendRequest;
  readonly enqueuedAt: number;
  readonly resolve: (value: unknown) => void;
  readonly reject: (error: unknown) => void;
  readonly options?: CallOptions;
  queued: boolean;
  settled: boolean;
  timer?: NodeJS.Timeout;
  abortListener?: () => void;
}

interface ProcessLane {
  readonly databaseId: DatabaseId;
  readonly child: ChildProcess;
  readonly queue: PendingInvocation[];
  readonly ready: Promise<boolean>;
  exitPromise: Promise<void>;
  running: PendingInvocation | undefined;
  generation?: bigint;
  state: "active" | "terminating" | "terminated";
  terminationError?: TenantDbError;
  started: boolean;
  startWaiters: (() => void)[];
}

function kernelVerifiedCloseResult(): SqliteCloseWorkerResult {
  return { statementsFinalized: 0, connectionsClosed: 1, objectsOutstanding: 0, closeAttempted: true, closeVerified: true };
}

function laneExecArgv(): string[] {
  const filtered: string[] = [];
  for (let index = 0; index < process.execArgv.length; index += 1) {
    const argument = process.execArgv[index]!;
    if (argument.startsWith("--input-type")) continue;
    if (argument === "-e" || argument === "--eval" || argument === "-p" || argument === "--print") {
      index += 1;
      continue;
    }
    if (argument.startsWith("--eval=") || argument.startsWith("--print=")) continue;
    filtered.push(argument);
  }
  return filtered;
}

/**
 * Worker-mode executor backed by one terminable OS-process lane per open database.
 * The dedicated lane preserves per-database serialization while SIGKILL is the
 * forced-close/deadline boundary for that database only. Logical worker indexes
 * remain deterministic for affinity reporting; lanes are bounded by the handle
 * manager's maxOpenDatabases budget.
 */
export class WorkerSqliteBackend implements SqliteBackend {
  private readonly workerCount: number;
  private readonly maxQueuedOperations: number;
  private readonly lanes = new Map<string, ProcessLane>();
  private readonly laneCreatedWaiters = new Map<string, (() => void)[]>();
  private readonly terminatedCloses = new Map<string, SqliteCloseWorkerResult>();
  private nextId = 1;
  private started = false;
  private closing = false;
  private queuedCount = 0;

  constructor(private readonly options: SqliteEngineOptions = {}) {
    this.workerCount = Math.max(1, Math.min(64, options.workerCount ?? Math.min(4, availableParallelism())));
    this.maxQueuedOperations = Math.max(1, options.maxQueuedOperations ?? 1024);
  }

  async start(): Promise<void> {
    this.started = true;
  }

  workerIndexFor(databaseId: DatabaseId): number | undefined {
    return affinityIndex(databaseId, this.workerCount);
  }

  async invoke<T = unknown>(request: SqliteBackendRequest, options?: CallOptions): Promise<T> {
    const op = `sqlite.worker.${request.kind}`;
    assertOperationCanStart(options, op);
    if (!this.started || this.closing) throw closedError(op);
    if (request.kind === "close-database") {
      const terminated = this.terminatedCloses.get(closeKey(request.databaseId, request.generation));
      if (terminated !== undefined) return { ...terminated } as T;
    }
    if (this.queuedCount >= this.maxQueuedOperations) {
      throw new TenantDbError("RESOURCE_EXHAUSTED", { op, backend: "sqlite", retryable: true, message: "SQLite worker queue is full" });
    }
    let lane = this.lanes.get(request.databaseId);
    if (lane === undefined) {
      if (request.kind !== "open-database") throw closedError(op);
      lane = this.createLane(request.databaseId);
      this.lanes.set(request.databaseId, lane);
      for (const resolve of this.laneCreatedWaiters.get(request.databaseId)?.splice(0) ?? []) resolve();
      this.laneCreatedWaiters.delete(request.databaseId);
    }
    if (lane.state !== "active") throw closedError(op);
    return await new Promise<T>((resolve, reject) => {
      const pending: PendingInvocation = {
        id: this.nextId++, request, enqueuedAt: Date.now(),
        resolve: resolve as (value: unknown) => void, reject,
        ...(options === undefined ? {} : { options }), queued: true, settled: false,
      };
      this.attachCancellation(lane!, pending, op);
      lane!.queue.push(pending);
      this.queuedCount += 1;
      this.schedule(lane!);
    });
  }

  queueMetrics(): SqliteQueueMetrics {
    const now = Date.now();
    const perWorker = Array.from({ length: this.workerCount }, (_, workerIndex) => ({ workerIndex, queued: 0, running: 0, oldestWaitMs: 0 }));
    for (const lane of this.lanes.values()) {
      const index = affinityIndex(lane.databaseId, this.workerCount);
      const metrics = perWorker[index]!;
      metrics.queued += lane.queue.length;
      metrics.running += lane.running === undefined ? 0 : 1;
      for (const pending of lane.queue) metrics.oldestWaitMs = Math.max(metrics.oldestWaitMs, now - pending.enqueuedAt);
      if (lane.running !== undefined) metrics.oldestWaitMs = Math.max(metrics.oldestWaitMs, now - lane.running.enqueuedAt);
    }
    return {
      depth: perWorker.reduce((sum, slot) => sum + slot.queued, 0),
      running: perWorker.reduce((sum, slot) => sum + slot.running, 0),
      oldestWaitMs: perWorker.reduce((max, slot) => Math.max(max, slot.oldestWaitMs), 0),
      perWorker,
    };
  }

  /** Deterministic test/probe barrier resolving when the lane's active operation begins execution. */
  async waitForOperationStart(databaseId: DatabaseId): Promise<void> {
    for (;;) {
      const lane = this.lanes.get(databaseId);
      if (lane !== undefined) {
        if (lane.running !== undefined && lane.started === true) return;
        if (lane.state !== "active") throw closedError("sqlite.worker.waitForOperationStart");
        await new Promise<void>((resolve) => lane.startWaiters.push(resolve));
        return;
      }
      const created = new Promise<void>((resolve) => {
        const waiters = this.laneCreatedWaiters.get(databaseId) ?? [];
        waiters.push(resolve);
        this.laneCreatedWaiters.set(databaseId, waiters);
      });
      await created;
    }
  }

  async cancelDatabase(databaseId: DatabaseId, generation: bigint, reason: string): Promise<void> {
    const lane = this.lanes.get(databaseId);
    if (lane === undefined || lane.generation !== generation) return;
    await this.terminateLane(lane, new TenantDbError("CANCELLED", {
      op: "sqlite.worker.cancelDatabase", backend: "sqlite", retryable: false,
      message: `SQLite process lane was terminated for ${reason}`,
    }));
  }

  async close(options?: CallOptions): Promise<void> {
    assertOperationCanStart(options, "sqlite.worker.close");
    if (this.closing) return;
    this.closing = true;
    await Promise.all([...this.lanes.values()].map((lane) => this.terminateLane(lane, closedError("sqlite.worker.close"))));
  }

  private createLane(databaseId: DatabaseId): ProcessLane {
    const modulePath = fileURLToPath(new URL("./sqlite-lane-process.js", import.meta.url));
    const statementCacheCap = Math.max(1, this.options.processStatementCacheCap ?? SQLITE_DEFAULTS.processStatementCacheCap);
    const child = fork(modulePath, [], {
      execArgv: laneExecArgv(),
      env: { ...process.env, TENANT_DB_SQLITE_STATEMENT_CACHE_CAP: String(statementCacheCap) },
      serialization: "advanced",
      stdio: ["ignore", "ignore", "ignore", "ipc"],
    });
    let resolveReady!: (spawned: boolean) => void;
    const ready = new Promise<boolean>((resolve) => { resolveReady = resolve; });
    child.once("spawn", () => resolveReady(true));
    const lane: ProcessLane = { databaseId, child, queue: [], ready, exitPromise: Promise.resolve(), running: undefined, state: "active", started: false, startWaiters: [] };
    child.once("error", (error) => {
      lane.terminationError ??= new TenantDbError("DATABASE_CLOSED", { op: "sqlite.worker.process", backend: "sqlite", retryable: false, message: "SQLite process lane failed", cause: error });
      resolveReady(false);
    });
    lane.exitPromise = new Promise<void>((resolve) => {
      child.once("close", () => {
        this.onLaneExit(lane);
        resolve();
      });
    });
    child.on("message", (message) => this.onLaneMessage(lane, message as { type?: string; id?: number; ok?: boolean; value?: unknown; error?: unknown }));
    return lane;
  }

  private attachCancellation(lane: ProcessLane, pending: PendingInvocation, op: string): void {
    const cancel = () => {
      if (pending.settled) return;
      const error = new TenantDbError("CANCELLED", { op, backend: "sqlite", retryable: false, message: "SQLite operation was cancelled" });
      if (pending.queued) {
        this.removeQueued(lane, pending);
        this.finish(pending, undefined, error);
      } else if (lane.running === pending) {
        void this.terminateLane(lane, error);
      }
    };
    const signal = pending.options?.signal;
    if (signal !== undefined) {
      if (signal.aborted) { cancel(); return; }
      const listener = () => cancel();
      pending.abortListener = listener;
      signal.addEventListener("abort", listener, { once: true });
    }
    if (pending.options?.deadlineMs !== undefined) {
      const deadline = createOperationDeadline(pending.options)!;
      pending.timer = setTimeout(() => {
        if (pending.settled) return;
        const error = new TenantDbError("DEADLINE_EXCEEDED", { op, backend: "sqlite", retryable: false, message: "SQLite operation deadline expired" });
        if (pending.queued) {
          this.removeQueued(lane, pending);
          this.finish(pending, undefined, error);
        } else if (lane.running === pending) {
          void this.terminateLane(lane, error);
        }
      }, Math.max(1, deadline.remainingMilliseconds()));
      pending.timer.unref();
    }
  }

  private removeQueued(lane: ProcessLane, pending: PendingInvocation): void {
    const index = lane.queue.indexOf(pending);
    if (index >= 0) lane.queue.splice(index, 1);
    pending.queued = false;
    this.queuedCount = Math.max(0, this.queuedCount - 1);
  }

  private schedule(lane: ProcessLane): void {
    if (this.closing || lane.state !== "active" || lane.running !== undefined) return;
    const pending = lane.queue.shift();
    if (pending === undefined) return;
    pending.queued = false;
    this.queuedCount = Math.max(0, this.queuedCount - 1);
    lane.running = pending;
    lane.started = false;
    void lane.ready.then((spawned) => {
      if (lane.running !== pending || lane.state !== "active" || !spawned) return;
      try {
        const accepted = lane.child.send({ type: "request", id: pending.id, request: pending.request });
        if (!accepted) throw new Error("SQLite process lane IPC channel is closed");
      } catch (error) {
        lane.running = undefined;
        this.finish(pending, undefined, new TenantDbError("DATABASE_CLOSED", { op: "sqlite.worker.send", backend: "sqlite", retryable: false, message: "SQLite process lane could not accept work", cause: error }));
        void this.terminateLane(lane, closedError("sqlite.worker.send"));
      }
    });
  }

  private onLaneMessage(lane: ProcessLane, message: { type?: string; id?: number; ok?: boolean; value?: unknown; error?: unknown }): void {
    const pending = lane.running;
    if (message.type === "started") {
      if (pending !== undefined && pending.id === message.id && lane.state === "active") {
        lane.started = true;
        for (const resolve of lane.startWaiters.splice(0)) resolve();
      }
      return;
    }
    if (message.type !== "response") return;
    if (pending === undefined || pending.id !== message.id || lane.state !== "active") return;
    lane.running = undefined;
    const op = `sqlite.worker.${pending.request.kind}`;
    if (message.ok === true) {
      if (pending.request.kind === "open-database") lane.generation = pending.request.generation;
      if (pending.options?.signal?.aborted === true) {
        this.finish(pending, undefined, new TenantDbError("CANCELLED", { op, backend: "sqlite", retryable: false, message: "SQLite operation completed after cancellation" }));
      } else {
        this.finish(pending, message.value, undefined);
      }
      if (pending.request.kind === "close-database") {
        if (lane.generation !== undefined) {
          this.terminatedCloses.set(closeKey(lane.databaseId, lane.generation), message.value as SqliteCloseWorkerResult);
        }
        this.shutdownLane(lane);
        return;
      }
    } else {
      const error = deserializeWorkerError(message.error);
      this.finish(pending, undefined, error);
      if (pending.request.kind === "open-database" || pending.request.kind === "close-database") {
        this.shutdownLane(lane);
        return;
      }
    }
    this.schedule(lane);
  }

  private shutdownLane(lane: ProcessLane): void {
    if (this.lanes.get(lane.databaseId) === lane) this.lanes.delete(lane.databaseId);
    for (const pending of lane.queue.splice(0)) {
      this.queuedCount = Math.max(0, this.queuedCount - 1);
      this.finish(pending, undefined, closedError("sqlite.worker.shutdown"));
    }
    if (lane.state !== "active") return;
    lane.terminationError ??= closedError("sqlite.worker.shutdown");
    lane.state = "terminating";
    try {
      if (lane.child.connected) lane.child.send({ type: "shutdown" });
      else lane.child.kill("SIGKILL");
    } catch {
      try { lane.child.kill("SIGKILL"); } catch { /* process may already be dead */ }
    }
  }

  private async terminateLane(lane: ProcessLane, error: TenantDbError): Promise<void> {
    if (lane.state === "terminated") return;
    lane.terminationError ??= error;
    if (lane.state === "terminating") {
      await lane.exitPromise;
      return;
    }
    lane.state = "terminating";
    try {
      if (lane.child.exitCode === null && lane.child.signalCode === null && !lane.child.killed) lane.child.kill("SIGKILL");
    } catch { /* process may already be dead */ }
    await lane.exitPromise;
  }

  private onLaneExit(lane: ProcessLane): void {
    if (lane.state === "terminated") return;
    lane.state = "terminated";
    if (this.lanes.get(lane.databaseId) === lane) this.lanes.delete(lane.databaseId);
    for (const resolve of lane.startWaiters.splice(0)) resolve();
    const error = lane.terminationError ?? closedError("sqlite.worker.exit");
    const running = lane.running;
    lane.running = undefined;
    if (running !== undefined) this.finish(running, undefined, error);
    for (const pending of lane.queue.splice(0)) {
      this.queuedCount = Math.max(0, this.queuedCount - 1);
      this.finish(pending, undefined, error);
    }
    if (lane.generation !== undefined) {
      const key = closeKey(lane.databaseId, lane.generation);
      if (!this.terminatedCloses.has(key)) this.terminatedCloses.set(key, kernelVerifiedCloseResult());
    }
  }

  private finish(pending: PendingInvocation, value: unknown, error: unknown): void {
    if (pending.settled) return;
    pending.settled = true;
    if (pending.timer !== undefined) clearTimeout(pending.timer);
    if (pending.abortListener !== undefined) pending.options?.signal?.removeEventListener("abort", pending.abortListener);
    if (error === undefined) pending.resolve(value);
    else pending.reject(error);
  }
}

function closeKey(databaseId: DatabaseId, generation: bigint): string {
  return `${databaseId}:${generation.toString(10)}`;
}

export function createSqliteBackend(options: SqliteEngineOptions = {}): SqliteBackend {
  return options.executionMode === "direct" ? new DirectSqliteBackend(options) : new WorkerSqliteBackend(options);
}
