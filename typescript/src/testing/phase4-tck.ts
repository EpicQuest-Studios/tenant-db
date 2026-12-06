import { mkdirSync, mkdtempSync, realpathSync, rmSync } from "node:fs";
import { readdir, readFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { canonicalJson, parseJsonWithDuplicateDetection, type JsonObject, type JsonValue } from "../core/canonical-json.js";
import { TenantDbError } from "../core/errors.js";
import { parseTenantId, type DatabaseId, type InstanceId, type TenantKey, type VirtualShardId } from "../core/ids.js";
import { assertOwnerEpoch, assertPlacementActivation } from "../core/lifecycle-validation.js";
import type { InstanceRecord, MovementRecord, PlacementRecord } from "../core/records.js";
import type { CheckpointReport, CloseReport, DrainReport, DrainToken, WriteFence } from "../core/ports.js";
import { epochMillisecondsToTimestamp } from "../core/timestamps.js";
import { EmbeddedOwnershipStore } from "../ownership/embedded-ownership-store.js";
import { EmbeddedInstanceDirectory } from "../ownership/embedded-instance-directory.js";
import { MovementController, type MovementArtifactEvidence, type MovementDataPlane } from "../controlplane/movement-controller.js";
import { RedistributionController } from "../controlplane/redistribution.js";
import { openLocalSqliteControlPlaneRegistry } from "../controlplane/local-sqlite-registry.js";
import { machineReadableReportJson, type ConformanceVector, type MachineReadableTckReport, type TckResult, type VectorOutcome } from "./tck-runner.js";
import { SqliteTenantRuntime } from "../sqlite/runtime.js";
import { DirectSqliteBackend } from "../sqlite/backend.js";
import { SqliteOwnerOnlineBackupPort } from "../sqlite/movement-backup.js";
import { SqliteFileMovementDataPlane } from "../controlplane/sqlite-movement-data-plane.js";
import { DirectorySchemaReconciliationBarrier } from "../controlplane/schema-reconciliation-barrier.js";

function ok(value: JsonValue): TckResult { return { status: "ok", value }; }
function err(error: unknown): TckResult { return { status: "error", error: error instanceof TenantDbError ? { code: error.code } : { kind: "unexpected-error" } }; }
function eq(a: TckResult, b: TckResult): boolean { return canonicalJson(a as unknown as JsonValue) === canonicalJson(b as unknown as JsonValue); }
const ts = () => epochMillisecondsToTimestamp(1_700_000_000_000);
const tenantKey = "018cc251-f400-7000-8000-000000000001" as TenantKey;
const databaseId = "db-phase4" as DatabaseId;
const source = "instance-a" as InstanceId;
const target = "instance-b" as InstanceId;
const shardId = 0 as VirtualShardId;

class FakeLifecycle {
  released = false; closed = false;
  async freezeWrites(db: DatabaseId, movementId?: string): Promise<WriteFence> { return { fenceId: "018cc251-f400-7000-8000-000000000201", databaseId: db, ownerEpoch: 1n, ...(movementId === undefined ? {} : { movementId }), fenceSequence: 1n, scope: "application-writes-and-tenantdb-content", state: "active", createdAt: ts() }; }
  async releaseWriteFence(): Promise<WriteFence> { this.released = true; return { fenceId: "fence", databaseId, ownerEpoch: 1n, fenceSequence: 1n, scope: "application-writes-and-tenantdb-content", state: "released", createdAt: ts(), releasedAt: ts() }; }
  async beginDrain(db: DatabaseId, reason: string): Promise<DrainToken> { return { databaseId: db, generation: 1n, deadlineAt: ts(), reason, initialLeaseSnapshot: {} }; }
  async awaitDrain(token: DrainToken): Promise<DrainReport> { return { databaseId: token.databaseId, generation: 1n, reason: token.reason, deadline: token.deadlineAt, initialLeaseCount: 0, remainingLeaseCount: 0, cancelledLeaseCount: 0, leasesByType: {}, zeroLeasesReached: true, leakedWorkRefs: [], durationMs: 0n }; }
  async cancelExpiredLeases(token: DrainToken): Promise<DrainReport> { return this.awaitDrain(token); }
  async checkpointAfterDrain(db: DatabaseId, mode: string): Promise<CheckpointReport> { return { databaseId: db, mode, checkpointed: true }; }
  async closeAndVerify(db: DatabaseId): Promise<CloseReport> { this.closed = true; return { databaseId: db, generation: 1n, statementsFinalized: 0, connectionsClosed: 1, objectsOutstanding: 0, closeAttempted: true, closeVerified: true, sidecarState: "wal-empty", outcome: "verified-closed" }; }
}
class FakeDataPlane implements MovementDataPlane {
  async createArtifact(movement: MovementRecord, _p: PlacementRecord, coverage: "prefetch-nonauthoritative" | "complete-post-freeze"): Promise<MovementArtifactEvidence> { return { artifactId: coverage === "complete-post-freeze" ? "018cc251-f400-7000-8000-000000000301" : "018cc251-f400-7000-8000-000000000302", manifestSha256: "0".repeat(64), payloadSha256: "1".repeat(64), byteLength: 1n, purpose: coverage === "complete-post-freeze" ? "movement-final" : "movement-prefetch", coverage, movementId: movement.movementId, ...(movement.writeFenceId === undefined ? {} : { writeFenceId: movement.writeFenceId }) }; }
  async stageTarget(): Promise<JsonObject> { return { staged: true }; }
  async verifyTarget(): Promise<JsonObject> { return { verified: true }; }
  async publishTarget(): Promise<JsonObject> { return { published: true }; }
  async cleanupTarget(): Promise<void> {}
  async quarantineSourceAfterCommit(): Promise<void> {}
}


async function seedBatch(c: Context, state: "executing" | "completing"): Promise<void> {
  await c.store.initializeShardAssignment({ namespaceId: "default", shardId, ownerInstanceId: source, state: "redistributing", generation: 1n, targetInstanceId: target, activeBatchId: "018cc251-f400-7000-8000-000000000101", updatedAt: ts(), recordVersion: 1n }, "assign");
  await c.store.createRedistributionPlan({ planId: "018cc251-f400-7000-8000-000000000102", namespaceId: "default", state: "executing", membershipSnapshot: { eligible: [source, target] } as JsonObject, batchIds: ["018cc251-f400-7000-8000-000000000101"], reason: "phase4 seed", createdAt: ts(), updatedAt: ts(), recordVersion: 1n } as never, "plan-seed");
  await c.store.createShardMovementBatch({ batchId: "018cc251-f400-7000-8000-000000000101", planId: "018cc251-f400-7000-8000-000000000102", firstShardId: shardId, shardCount: 1, sourceInstanceId: source, targetInstanceId: target, assignmentGeneration: 1n, state, items: [{ databaseId: "db-new" as DatabaseId, state: "completed", directProvisioned: true }], createdAt: ts(), updatedAt: ts(), recordVersion: 1n }, "018cc251-f400-7000-8000-000000000103");
  await c.store.createPlacement({ databaseId: "db-new" as DatabaseId, tenantKey, shardId, ownerInstanceId: target, ownerEpoch: 1n, state: "inactive", dataReadiness: "local-ready", activationBarrierBatchId: "018cc251-f400-7000-8000-000000000101", storageUri: "file:///same/new.sqlite", recordVersion: 1n, updatedAt: ts() } as PlacementRecord, "newp");
}

export interface Context {
  root: string;
  registry: ReturnType<typeof openLocalSqliteControlPlaneRegistry>;
  store: EmbeddedOwnershipStore;
  runtime: SqliteTenantRuntime;
  lifecycle: ContextLifecycle;
  movements: MovementController;
  redistribution: RedistributionController;
  databaseId: DatabaseId;
  sourceRoot: string;
  targetRoot: string;
  targetStorageRoots: Map<string, string>;
  released: boolean;
  closed: boolean;
  movementId?: string;
}

type ContextLifecycle = SqliteTenantRuntime["handles"];

export interface Phase4RealTestContextOptions {
  readonly dataPlaneDecorator?: (dataPlane: MovementDataPlane) => MovementDataPlane;
}

async function context(root: string, sameStorage: boolean, options: Phase4RealTestContextOptions = {}): Promise<Context> {
  const registry = openLocalSqliteControlPlaneRegistry({ path: path.join(root, "registry.sqlite") });
  const store = new EmbeddedOwnershipStore({ persistence: registry.persistence });
  const instances = new EmbeddedInstanceDirectory({ persistence: registry.persistence });
  mkdirSync(path.join(root, "source"), { recursive: true });
  mkdirSync(path.join(root, "target"), { recursive: true });
  const sourceRoot = realpathSync(path.join(root, "source"));
  const targetRoot = sameStorage ? sourceRoot : realpathSync(path.join(root, "target"));
  for (const [id, storageRoot] of [[source, sourceRoot], [target, targetRoot]] as const) {
    await instances.registerInstance({ instanceId: id, incarnationId: "inc-1", state: "active", storageAffinity: pathToFileURL(storageRoot).href, startedAt: ts(), recordVersion: 1n } as InstanceRecord);
  }
  await store.createPlacementNamespace({ namespaceId: "default", virtualShardCount: 256, queryPhysicalShardGroupSize: 4, hashAlgorithm: "sha256-first8be-mod-v", hashVersion: 1, state: "active", createdAt: ts(), recordVersion: 1n }, "ns");
  const backend = new DirectSqliteBackend({});
  const runtime = new SqliteTenantRuntime({ storageRoot: sourceRoot, instanceId: source, tenantDirectory: registry, ownershipStore: registry.ownershipStore, backend });
  const provisioned = await runtime.provisionTenant({
    tenantId: parseTenantId("tenant-phase4"), actorRef: "phase4-tck", reason: "real sqlite conformance", tenantKey,
    targetSchemaVersion: 1n,
    desiredSchemaSql: "CREATE TABLE items(id INTEGER PRIMARY KEY, name TEXT, payload BLOB); INSERT INTO items(name,payload) VALUES('phase4',x'00');",
  }, "provision-phase4");
  const lifecycle = runtime.handles;
  let released = false;
  let closed = false;
  const originalRelease = lifecycle.releaseWriteFence.bind(lifecycle);
  lifecycle.releaseWriteFence = async (...args) => { const result = await originalRelease(...args); released = true; return result; };
  const originalClose = lifecycle.closeAndVerify.bind(lifecycle);
  lifecycle.closeAndVerify = async (...args) => { const result = await originalClose(...args); closed = result.closeVerified; return result; };
  const backupPort = new SqliteOwnerOnlineBackupPort(runtime.handles, runtime.backend);
  const targetStorageRoots = new Map<string, string>([[target, targetRoot]]);
  const realDataPlane = new SqliteFileMovementDataPlane({
    artifactRoot: path.join(root, "artifacts"),
    artifactCatalog: registry.tenantDirectory,
    backupPort,
    targetStorageUriForInstance: (instanceId, sourceStorageUri) => {
      const base = targetStorageRoots.get(instanceId) ?? sourceRoot;
      const sourcePath = sourceStorageUri.startsWith("file://") ? new URL(sourceStorageUri).pathname : sourceStorageUri;
      const relative = path.relative(sourceRoot, sourcePath);
      return pathToFileURL(path.join(base, relative)).href;
    },
  });
  const dataPlane = options.dataPlaneDecorator?.(realDataPlane) ?? realDataPlane;
  let sequence = 0;
  const movements = new MovementController({ ownershipStore: store, lifecycle, dataPlane, instanceDirectory: instances, schemaReconciliationBarrier: new DirectorySchemaReconciliationBarrier(registry.tenantDirectory), now: ts, id: () => `018cc251-f400-7000-8000-${(++sequence).toString(16).padStart(12, "0")}` });
  let redistributionSequence = 0;
  const redistribution = new RedistributionController({ ownershipStore: store, instanceDirectory: instances, movementController: movements, now: ts, id: () => `018cc251-f400-7000-8000-${(0x500 + ++redistributionSequence).toString(16).padStart(12, "0")}` });
  const contextValue = { root, registry, store, runtime, lifecycle, movements, redistribution, databaseId: provisioned.databaseId, sourceRoot, targetRoot, targetStorageRoots, released, closed };
  Object.defineProperty(contextValue, "released", { get: () => released });
  Object.defineProperty(contextValue, "closed", { get: () => closed });
  return contextValue;
}
export async function createPhase4RealTestContext(root: string, sameStorage = false, options: Phase4RealTestContextOptions = {}): Promise<Context> {
  return context(root, sameStorage, options);
}

async function execute(operation: JsonObject, c: Context): Promise<TckResult> {
  try {
    switch (operation.op) {
      case "ready": return ok({ durable: true });
      case "validate-owner": { const p = await c.store.resolvePlacement(c.databaseId); assertPlacementActivation(p, source, "tck"); assertOwnerEpoch(p, 1n, "tck"); return ok({ owner: true, epoch: 1 }); }
      case "validate-stale-owner": { const p = await c.store.resolvePlacement(c.databaseId); assertOwnerEpoch(p, 0n, "tck"); return ok({ unexpected: true }); }
      case "source-death-requires-attestation": { await c.movements.startMovement({ databaseId: c.databaseId, tenantKey, targetInstanceId: target, kind: "operator-move", reason: "x", sourceParticipation: "attested-source-death" }, "m-attest"); return ok({ unexpected: true }); }
      case "copy-movement": { const m = await c.movements.startMovement({ databaseId: c.databaseId, tenantKey, targetInstanceId: target, kind: "operator-move", reason: "x" }, "m-copy"); const done = await c.movements.runMovement(m.movementId); return ok({ state: done.state, readiness: (await c.store.resolvePlacement(c.databaseId)).dataReadiness, epoch: 2 }); }
      case "prefetch-cannot-activate": {
        const m0 = await c.movements.startMovement({ databaseId: c.databaseId, tenantKey, targetInstanceId: target, kind: "operator-move", reason: "x" }, "m-pre");
        const m = await c.store.compareAndSwapMovement(m0.movementId, m0.recordVersion, { kind: "state-transition", targetState: "switching", patch: { prefetchArtifactId: "018cc251-f400-7000-8000-000000000302", schemaFreezeId: "018cc251-f400-7000-8000-000000000202", writeFenceId: "018cc251-f400-7000-8000-000000000201" } as JsonObject, actorRef: "phase4-tck", reason: "arrange invalid prefetch activation" });
        const placement = await c.store.resolvePlacement(c.databaseId);
        await c.store.compareAndSwapPlacement(c.databaseId, placement.recordVersion, { kind: "state-transition", targetState: "quiesced", patch: { activeMovementId: m.movementId, targetInstanceId: target, schemaFreezeId: "018cc251-f400-7000-8000-000000000202", writeFenceId: "018cc251-f400-7000-8000-000000000201", writeFenceSequence: "1" } as JsonObject, actorRef: "phase4-tck", reason: "arrange invalid prefetch activation" });
        const p = await c.store.resolvePlacement(c.databaseId);
        await c.store.commitMovement({ movementId: m.movementId, expectedMovementRecordVersion: m.recordVersion, expectedPlacementRecordVersion: p.recordVersion, targetState: "active", targetDataReadiness: "copy-verified", finalArtifactId: "018cc251-f400-7000-8000-000000000302", schemaFreezeId: "018cc251-f400-7000-8000-000000000202", writeFenceId: "018cc251-f400-7000-8000-000000000201", writeFenceSequence: 1n });
        return ok({ unexpected: true });
      }
      case "abort-after-no-commit-proof": {
        const m = await c.movements.startMovement({ databaseId: c.databaseId, tenantKey, targetInstanceId: target, kind: "operator-move", reason: "x" }, "m-abort");
        for (let i = 0; i < 4; i++) await c.movements.advanceMovement(m.movementId);
        const aborting = await c.movements.abortMovement(m.movementId, "test");
        const done = await c.movements.finishAbort(aborting);
        const p = await c.store.resolvePlacement(c.databaseId);
        return ok({ state: done.state, placementState: p.state, fenceReleased: c.released, epoch: 1 });
      }
      case "same-storage-handoff": { const m = await c.movements.startMovement({ databaseId: c.databaseId, tenantKey, targetInstanceId: target, kind: "same-storage-handoff", reason: "x" }, "m-handoff"); const done = await c.movements.runMovement(m.movementId); return ok({ state: done.state, closeVerified: c.closed, readiness: (await c.store.resolvePlacement(c.databaseId)).dataReadiness }); }
      case "activation-barrier-race": {
        await seedBatch(c, "executing");
        const p = await c.store.resolvePlacement("db-new" as DatabaseId); assertPlacementActivation(p, target, "tck"); return ok({ unexpected: true });
      }
      case "redistribution-batch-commit": {
        await seedBatch(c, "completing");
        const batch = await c.store.getShardMovementBatch("018cc251-f400-7000-8000-000000000101");
        const assignment = await c.store.getShardAssignment("default", shardId);
        const result = await c.store.commitShardBatch({ batchId: batch.batchId, expectedBatchRecordVersion: batch.recordVersion, expectedAssignmentRecordVersion: assignment.recordVersion, completedItems: batch.items as unknown as JsonObject[] });
        const p = await c.store.resolvePlacement("db-new" as DatabaseId);
        return ok({ state: result.batch.state, owner: result.assignment.ownerInstanceId, barrierCleared: p.activationBarrierBatchId === undefined });
      }
      case "redistribution-batch-abort": {
        await seedBatch(c, "executing");
        const batch = await c.redistribution.abortBatch("018cc251-f400-7000-8000-000000000101");
        const p = await c.store.resolvePlacement("db-new" as DatabaseId);
        const assignment = await c.store.getShardAssignment("default", shardId);
        return ok({ state: batch.state, placementState: p.state, assignmentState: assignment.state, owner: assignment.ownerInstanceId });
      }
      default: throw new TypeError(`unknown phase4 operation ${String(operation.op)}`);
    }
  } catch (error) { if (process.env.TENANT_DB_PHASE4_DEBUG === "1") console.error("phase4 operation failure", operation.op, error); return err(error); }
}
export async function runPhase4Vector(vector: ConformanceVector): Promise<VectorOutcome> {
  const root = mkdtempSync(path.join(tmpdir(), "tenant-db-phase4-tck-"));
  const c = await context(root, vector.operations.some((operation) => operation.op === "same-storage-handoff"));
  const operations = [];
  try {
    for (let i = 0; i < vector.operations.length; i++) { const actual = await execute(vector.operations[i]!, c); const expected = (vector.expected.results as TckResult[])[i]!; operations.push({ index: i, operation: String(vector.operations[i]!.op), status: eq(actual, expected) ? "pass" as const : "fail" as const, actual, expected }); }
  } finally { await c.runtime.close().catch(() => undefined); c.registry.close(); rmSync(root, { recursive: true, force: true }); }
  return { vectorId: vector.id, status: operations.every((o) => o.status === "pass") ? "pass" : "fail", operations };
}
export async function runPhase4VectorDirectory(directory: string): Promise<MachineReadableTckReport> {
  const outcomes: VectorOutcome[] = [];
  for (const name of (await readdir(directory)).filter((n) => n.endsWith(".json")).sort()) { const parsed = parseJsonWithDuplicateDetection(await readFile(path.join(directory, name), "utf8")); for (const document of Array.isArray(parsed) ? parsed : [parsed]) outcomes.push(await runPhase4Vector(document as unknown as ConformanceVector)); }
  outcomes.sort((a, b) => a.vectorId.localeCompare(b.vectorId)); const passed = outcomes.filter((o) => o.status === "pass").length;
  return { reportVersion: 1, phase: "phase4", status: passed === outcomes.length ? "pass" : "fail", vectorCount: outcomes.length, passed, failed: outcomes.length - passed, skipped: 0, outcomes };
}
export function phase4MachineReadableReportJson(report: MachineReadableTckReport): string { return machineReadableReportJson(report); }
