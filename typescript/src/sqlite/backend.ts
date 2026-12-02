import { createHash } from "node:crypto";
import { Worker } from "node:worker_threads";
import { availableParallelism } from "node:os";
import { assertOperationCanStart, createOperationDeadline, type CallOptions } from "../core/call-options.js";
import { TenantDbError } from "../core/errors.js";
import type { DatabaseId } from "../core/ids.js";
import { deserializeWorkerError } from "./error-mapping.js";
import { LocalSqliteBackendCore } from "./local-backend-core.js";
import type { SqliteBackend, SqliteBackendRequest, SqliteEngineOptions, SqliteQueueMetrics } from "./types.js";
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
    const result = await this.core.handle(request) as T;
    deadline?.check(`sqlite.direct.${request.kind}`);
    return result;
  }
  workerIndexFor(_databaseId: DatabaseId): number | undefined { return undefined; }
  queueMetrics(): SqliteQueueMetrics { return { depth: 0, running: 0, oldestWaitMs: 0, perWorker: [] }; }
  async close(_options?: CallOptions): Promise<void> {
    this.closing = true;
    await this.core?.closeAll();
  }
}

interface PendingInvocation {
  readonly id: number;
  readonly request: SqliteBackendRequest;
  readonly enqueuedAt: number;
  readonly workerIndex: number;
  readonly resolve: (value: unknown) => void;
  readonly reject: (error: unknown) => void;
  readonly options?: CallOptions;
  queued: boolean;
  settled: boolean;
  timer?: NodeJS.Timeout;
}

interface WorkerSlot {
  readonly worker: Worker;
  readonly queues: Map<string, PendingInvocation[]>;
  running: PendingInvocation | undefined;
  roundRobin: string[];
}

/**
 * Bounded worker_threads executor. Scheduling is FIFO per worker with round-robin
 * fairness across database lanes, deterministic database affinity, typed wire errors,
 * queued cancellation, and operation-enforced deadlines. node:sqlite is synchronous
 * and exposes no interrupt handle, so cancellation of an already-running native call
 * is best-effort completion/result invalidation rather than preemptive interruption.
 */
export class WorkerSqliteBackend implements SqliteBackend {
  private readonly workerCount: number;
  private readonly maxQueuedOperations: number;
  private slots: WorkerSlot[] = [];
  private nextId = 1;
  private started = false;
  private closing = false;
  private queuedCount = 0;

  constructor(private readonly options: SqliteEngineOptions = {}) {
    this.workerCount = Math.max(1, Math.min(64, options.workerCount ?? Math.min(4, availableParallelism())));
    this.maxQueuedOperations = Math.max(1, options.maxQueuedOperations ?? 1024);
  }

  async start(): Promise<void> {
    if (this.started) return;
    const perWorkerCap = Math.max(1, Math.floor((this.options.processStatementCacheCap ?? SQLITE_DEFAULTS.processStatementCacheCap) / this.workerCount));
    this.slots = Array.from({ length: this.workerCount }, () => {
      const worker = new Worker(new URL("./sqlite-worker.js", import.meta.url), { workerData: { statementCacheCap: perWorkerCap } });
      const slot: WorkerSlot = { worker, queues: new Map(), running: undefined, roundRobin: [] };
      worker.on("message", (message: { id?: number; ok?: boolean; value?: unknown; error?: unknown }) => this.onMessage(slot, message));
      worker.on("error", (error: Error) => this.onWorkerError(slot, error));
      return slot;
    });
    this.started = true;
  }

  workerIndexFor(databaseId: DatabaseId): number | undefined {
    return affinityIndex(databaseId, this.workerCount);
  }

  async invoke<T = unknown>(request: SqliteBackendRequest, options?: CallOptions): Promise<T> {
    const op = `sqlite.worker.${request.kind}`;
    assertOperationCanStart(options, op);
    if (!this.started || this.closing) throw closedError(op);
    if (this.queuedCount >= this.maxQueuedOperations) {
      throw new TenantDbError("RESOURCE_EXHAUSTED", { op, backend: "sqlite", retryable: true, message: "SQLite worker queue is full" });
    }
    return await new Promise<T>((resolve, reject) => {
      const pending: PendingInvocation = {
        id: this.nextId++, request, enqueuedAt: Date.now(), workerIndex: affinityIndex(request.databaseId, this.workerCount),
        resolve: resolve as (value: unknown) => void, reject, ...(options === undefined ? {} : { options }), queued: true, settled: false,
      };
      this.attachCancellation(pending, op);
      const slot = this.slots[pending.workerIndex]!;
      const lane = request.databaseId;
      if (!slot.queues.has(lane)) {
        slot.queues.set(lane, []);
        slot.roundRobin.push(lane);
      }
      slot.queues.get(lane)!.push(pending);
      this.queuedCount += 1;
      this.schedule(slot);
    });
  }

  queueMetrics(): SqliteQueueMetrics {
    const now = Date.now();
    const perWorker = this.slots.map((slot, workerIndex) => {
      let queued = 0;
      let oldest = 0;
      for (const lane of slot.queues.values()) for (const item of lane) {
        queued += 1;
        oldest = Math.max(oldest, now - item.enqueuedAt);
      }
      if (slot.running !== undefined) oldest = Math.max(oldest, now - slot.running.enqueuedAt);
      return { workerIndex, queued, running: slot.running === undefined ? 0 : 1, oldestWaitMs: oldest };
    });
    return {
      depth: perWorker.reduce((sum, slot) => sum + slot.queued, 0),
      running: perWorker.reduce((sum, slot) => sum + slot.running, 0),
      oldestWaitMs: perWorker.reduce((max, slot) => Math.max(max, slot.oldestWaitMs), 0),
      perWorker,
    };
  }

  async close(options?: CallOptions): Promise<void> {
    assertOperationCanStart(options, "sqlite.worker.close");
    if (this.closing) return;
    this.closing = true;
    for (const slot of this.slots) {
      for (const lane of slot.queues.values()) for (const pending of lane.splice(0)) this.finish(pending, undefined, closedError("sqlite.worker.close"));
      slot.queues.clear();
      slot.roundRobin = [];
    }
    this.queuedCount = 0;
    const waiters = this.slots.map((slot) => new Promise<void>((resolve) => {
      const check = () => slot.running === undefined ? resolve() : setTimeout(check, 1).unref();
      check();
    }));
    await Promise.all(waiters);
    await Promise.all(this.slots.map((slot) => slot.worker.terminate().then(() => undefined)));
  }

  private attachCancellation(pending: PendingInvocation, op: string): void {
    const signal = pending.options?.signal;
    const cancel = () => {
      if (pending.settled) return;
      if (pending.queued) {
        this.removeQueued(pending);
        this.finish(pending, undefined, new TenantDbError("CANCELLED", { op, backend: "sqlite", retryable: false, message: "queued SQLite operation was cancelled" }));
      }
    };
    if (signal !== undefined) {
      if (signal.aborted) { cancel(); return; }
      signal.addEventListener("abort", cancel, { once: true });
    }
    if (pending.options?.deadlineMs !== undefined) {
      const deadline = createOperationDeadline(pending.options)!;
      pending.timer = setTimeout(() => {
        if (pending.settled) return;
        if (pending.queued) {
          this.removeQueued(pending);
          this.finish(pending, undefined, new TenantDbError("DEADLINE_EXCEEDED", { op, backend: "sqlite", retryable: false, message: "SQLite operation deadline expired while queued" }));
        }
      }, Math.max(1, deadline.remainingMilliseconds()));
      pending.timer.unref();
    }
  }

  private removeQueued(pending: PendingInvocation): void {
    const slot = this.slots[pending.workerIndex]!;
    const lane = slot.queues.get(pending.request.databaseId);
    if (lane !== undefined) {
      const index = lane.indexOf(pending);
      if (index >= 0) lane.splice(index, 1);
      if (lane.length === 0) {
        slot.queues.delete(pending.request.databaseId);
        slot.roundRobin = slot.roundRobin.filter((key) => key !== pending.request.databaseId);
      }
    }
    pending.queued = false;
    this.queuedCount = Math.max(0, this.queuedCount - 1);
  }

  private schedule(slot: WorkerSlot): void {
    if (this.closing || slot.running !== undefined) return;
    while (slot.roundRobin.length > 0) {
      const lane = slot.roundRobin.shift()!;
      const queue = slot.queues.get(lane);
      if (queue === undefined || queue.length === 0) continue;
      slot.roundRobin.push(lane);
      const pending = queue.shift()!;
      if (queue.length === 0) {
        slot.queues.delete(lane);
        slot.roundRobin = slot.roundRobin.filter((key) => key !== lane);
      }
      pending.queued = false;
      this.queuedCount = Math.max(0, this.queuedCount - 1);
      slot.running = pending;
      slot.worker.postMessage({ id: pending.id, request: pending.request });
      return;
    }
  }

  private onMessage(slot: WorkerSlot, message: { id?: number; ok?: boolean; value?: unknown; error?: unknown }): void {
    const pending = slot.running;
    if (pending === undefined || pending.id !== message.id) return;
    slot.running = undefined;
    const op = `sqlite.worker.${pending.request.kind}`;
    if (message.ok === true) {
      if (pending.options?.signal?.aborted === true) {
        this.finish(pending, undefined, new TenantDbError("CANCELLED", { op, backend: "sqlite", retryable: false, message: "SQLite operation completed after cancellation" }));
      } else {
        this.finish(pending, message.value as TValue, undefined);
      }
    } else {
      this.finish(pending, undefined, deserializeWorkerError(message.error));
    }
    this.schedule(slot);
  }

  private onWorkerError(slot: WorkerSlot, error: Error): void {
    const pending = slot.running;
    if (pending !== undefined) {
      slot.running = undefined;
      this.finish(pending, undefined, new TenantDbError("DATABASE_CLOSED", { op: "sqlite.worker.error", backend: "sqlite", retryable: false, message: "SQLite worker failed", cause: error }));
    }
    for (const lane of slot.queues.values()) for (const item of lane.splice(0)) {
      this.queuedCount = Math.max(0, this.queuedCount - 1);
      this.finish(item, undefined, new TenantDbError("DATABASE_CLOSED", { op: "sqlite.worker.error", backend: "sqlite", retryable: false, message: "SQLite worker failed", cause: error }));
    }
    slot.queues.clear();
    slot.roundRobin = [];
  }

  private finish(pending: PendingInvocation, value: unknown, error: unknown): void {
    if (pending.settled) return;
    pending.settled = true;
    if (pending.timer !== undefined) clearTimeout(pending.timer);
    if (error === undefined) pending.resolve(value);
    else pending.reject(error);
  }
}

type TValue = unknown;

export function createSqliteBackend(options: SqliteEngineOptions = {}): SqliteBackend {
  return options.executionMode === "direct" ? new DirectSqliteBackend(options) : new WorkerSqliteBackend(options);
}
