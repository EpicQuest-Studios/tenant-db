import { serializeWorkerError } from "./error-mapping.js";
import { LocalSqliteBackendCore } from "./local-backend-core.js";
import type { SqliteBackendRequest } from "./types.js";

interface LaneRequestEnvelope {
  readonly type: "request";
  readonly id: number;
  readonly request: SqliteBackendRequest;
}

interface LaneShutdownEnvelope {
  readonly type: "shutdown";
}

type LaneEnvelope = LaneRequestEnvelope | LaneShutdownEnvelope;

const statementCacheCap = typeof process.env.TENANT_DB_SQLITE_STATEMENT_CACHE_CAP === "string"
  ? Number(process.env.TENANT_DB_SQLITE_STATEMENT_CACHE_CAP)
  : 512;
const core = new LocalSqliteBackendCore(Number.isSafeInteger(statementCacheCap) && statementCacheCap > 0 ? statementCacheCap : 512);

if (typeof process.send !== "function") throw new Error("sqlite lane must be started as a child process with IPC");
const send = process.send.bind(process);

process.on("message", (envelope: LaneEnvelope) => {
  if (envelope.type === "shutdown") {
    void core.closeAll().finally(() => process.exit(0));
    return;
  }
  if (envelope.type !== "request") return;
  send({ type: "started", id: envelope.id });
  void (async () => {
    try {
      const value = await core.handle(envelope.request);
      send({ type: "response", id: envelope.id, ok: true, value });
    } catch (error) {
      send({ type: "response", id: envelope.id, ok: false, error: serializeWorkerError(error, `sqlite.worker.${envelope.request.kind}`) });
    }
  })();
});
