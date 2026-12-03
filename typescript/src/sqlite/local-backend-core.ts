import { NodeSqliteAdapter } from "./adapter.js";
import { SqliteConnectionState, StatementCacheBudget } from "./connection-state.js";
import { TenantDbError } from "../core/errors.js";
import type {
  SqliteBackendRequest,
  SqliteCheckpointWorkerResult,
  SqliteCloseWorkerResult,
  SqliteOpenDatabaseResult,
  SqliteStreamNextResult,
} from "./types.js";
import type { ExecuteResult } from "../core/tenant-api.js";

/** Shared local interpreter for direct mode and worker-thread mode. */
export class LocalSqliteBackendCore {
  readonly adapter = new NodeSqliteAdapter();
  private readonly states = new Map<string, SqliteConnectionState>();
  private readonly cacheBudget: StatementCacheBudget;

  constructor(processStatementCacheCap: number) {
    this.cacheBudget = new StatementCacheBudget(processStatementCacheCap);
  }

  async handle(request: SqliteBackendRequest): Promise<unknown> {
    if (request.kind === "open-database") {
      const key = request.databaseId;
      if (this.states.has(key)) {
        throw new TenantDbError("DATABASE_BUSY", { op: "sqlite.backend.open", backend: "sqlite", retryable: true, message: "SQLite database is already open on this executor" });
      }
      const state = SqliteConnectionState.open(this.adapter, request, this.cacheBudget);
      this.states.set(key, state);
      return state.openResult() satisfies SqliteOpenDatabaseResult;
    }
    if (request.kind === "close-database") {
      const state = this.states.get(request.databaseId);
      if (state === undefined) {
        return { statementsFinalized: 0, connectionsClosed: 0, objectsOutstanding: 0, closeAttempted: false, closeVerified: true } satisfies SqliteCloseWorkerResult;
      }
      state.assertLive(request.generation);
      try {
        return state.close() satisfies SqliteCloseWorkerResult;
      } finally {
        this.states.delete(request.databaseId);
      }
    }
    const state = this.states.get(request.databaseId);
    if (state === undefined) {
      throw new TenantDbError("DATABASE_CLOSED", { op: "sqlite.backend.invoke", backend: "sqlite", retryable: false, message: "SQLite database is not open on this executor" });
    }
    state.assertLive(request.generation);
    switch (request.kind) {
      case "execute":
        return state.execute(request.sql, request.params) satisfies ExecuteResult;
      case "exec-script":
        state.execScript(request.sql);
        return undefined;
      case "query":
        return state.query(request.sql, request.params);
      case "query-readonly":
        return state.queryReadOnly(request.sql, request.params);
      case "stream-open":
        state.streamOpen(request.cursorId, request.sql, request.params);
        return undefined;
      case "stream-next":
        return state.streamNext(request.cursorId, request.batchSize) satisfies SqliteStreamNextResult;
      case "stream-close":
        state.streamClose(request.cursorId);
        return undefined;
      case "transaction-control":
        state.transactionControl(request.action, request.mode, request.readOnly, request.savepoint);
        return undefined;
      case "checkpoint":
        return state.checkpoint(request.mode) satisfies SqliteCheckpointWorkerResult;
      case "backup-database":
        return await state.backupToPath(request.destinationPath, request.rate);
      case "vacuum-into":
        return state.vacuumInto(request.destinationPath);
      case "reconcile":
        return state.reconcile(request);
      case "read-schema-state":
        return state.readSchemaState();
      default:
        throw new Error(`unsupported SQLite backend request ${(request as { kind: string }).kind}`);
    }
  }

  async closeAll(): Promise<void> {
    for (const key of [...this.states.keys()]) {
      const state = this.states.get(key)!;
      try { state.close(); } catch { /* pool shutdown continues */ }
      this.states.delete(key);
    }
  }
}
