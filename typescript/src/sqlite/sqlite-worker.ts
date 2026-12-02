import { parentPort, workerData } from "node:worker_threads";
import { serializeWorkerError } from "./error-mapping.js";
import { LocalSqliteBackendCore } from "./local-backend-core.js";
import type { SqliteBackendRequest } from "./types.js";

interface WorkerEnvelope {
  readonly id: number;
  readonly request: SqliteBackendRequest;
}

if (parentPort === null) throw new Error("sqlite worker must be started as a worker thread");
const port = parentPort;
const core = new LocalSqliteBackendCore(typeof workerData === "object" && workerData !== null && typeof workerData.statementCacheCap === "number" ? workerData.statementCacheCap : 512);

port.on("message", (envelope: WorkerEnvelope) => {
  void (async () => {
    try {
      const value = await core.handle(envelope.request);
      port.postMessage({ id: envelope.id, ok: true, value });
    } catch (error) {
      port.postMessage({ id: envelope.id, ok: false, error: serializeWorkerError(error, `sqlite.worker.${envelope.request.kind}`) });
    }
  })();
});

port.on("close", () => {
  void core.closeAll();
});
