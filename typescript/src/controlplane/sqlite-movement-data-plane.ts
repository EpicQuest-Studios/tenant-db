import { createHash, randomUUID } from "node:crypto";
import { copyFileSync, existsSync, mkdirSync, readFileSync, renameSync, rmSync, statSync, writeFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import type { JsonObject } from "../core/canonical-json.js";
import { TenantDbError } from "../core/errors.js";
import type { InstanceId } from "../core/ids.js";
import type { MovementRecord, PlacementRecord } from "../core/records.js";
import type { MovementArtifactEvidence, MovementDataPlane } from "./movement-controller.js";

function pathFromFileUri(uri: string): string {
  if (uri.startsWith("file://")) return fileURLToPath(uri);
  return resolve(uri);
}
function sha256(path: string): string { return createHash("sha256").update(readFileSync(path)).digest("hex"); }
function transferError(message: string, retryable = false): TenantDbError { return new TenantDbError("TRANSFER_FAILED", { op: "sqlite.movementDataPlane", backend: "sqlite", retryable, message }); }

export interface SqliteFileMovementDataPlaneOptions {
  readonly artifactRoot: string;
  readonly targetStorageUriForInstance: (instanceId: InstanceId, sourceStorageUri: string) => string;
}

/**
 * Same-machine SQLite file movement data plane. Prefetch artifacts are byte copies and
 * explicitly non-authoritative; final artifacts are produced only after the durable fence,
 * drain, and checkpoint have been recorded by the movement controller.
 */
export class SqliteFileMovementDataPlane implements MovementDataPlane {
  constructor(private readonly options: SqliteFileMovementDataPlaneOptions) { mkdirSync(options.artifactRoot, { recursive: true, mode: 0o700 }); }

  async createArtifact(movement: MovementRecord, placement: PlacementRecord, coverage: "prefetch-nonauthoritative" | "complete-post-freeze"): Promise<MovementArtifactEvidence> {
    const source = pathFromFileUri(placement.storageUri);
    if (!existsSync(source)) throw transferError(`source SQLite database file does not exist: ${source}`);
    const artifactId = randomUUID();
    const directory = join(this.options.artifactRoot, artifactId);
    mkdirSync(directory, { recursive: true, mode: 0o700 });
    const payload = join(directory, "database.sqlite");
    copyFileSync(source, payload);
    for (const suffix of ["-wal", "-shm"]) {
      const sidecar = `${source}${suffix}`;
      if (existsSync(sidecar)) copyFileSync(sidecar, `${payload}${suffix}`);
    }
    const digest = sha256(payload);
    const byteLength = BigInt(statSync(payload).size);
    writeFileSync(join(directory, "manifest.json"), JSON.stringify({ formatVersion: 1, artifactId, purpose: coverage === "complete-post-freeze" ? "movement-final" : "movement-prefetch", coverage, databaseId: movement.databaseId, movementId: movement.movementId, writeFenceId: movement.writeFenceId, payloadSha256: digest, payloadByteLength: byteLength.toString() }), { mode: 0o600 });
    return { artifactId, manifestSha256: sha256(join(directory, "manifest.json")), payloadSha256: digest, byteLength, purpose: coverage === "complete-post-freeze" ? "movement-final" : "movement-prefetch", coverage, movementId: movement.movementId, ...(movement.writeFenceId === undefined ? {} : { writeFenceId: movement.writeFenceId }) };
  }

  async stageTarget(movement: MovementRecord, artifact: MovementArtifactEvidence): Promise<JsonObject> {
    const sourceArtifact = join(this.options.artifactRoot, artifact.artifactId, "database.sqlite");
    if (!existsSync(sourceArtifact) || sha256(sourceArtifact) !== artifact.payloadSha256) throw transferError("final artifact payload missing or digest mismatch");
    const targetUri = this.options.targetStorageUriForInstance(movement.targetInstanceId, artifact.artifactId);
    const target = pathFromFileUri(targetUri);
    mkdirSync(dirname(target), { recursive: true, mode: 0o700 });
    if (existsSync(target)) throw transferError("target file set already exists; refusing to overwrite uncommitted tenant bytes");
    copyFileSync(sourceArtifact, target);
    for (const suffix of ["-wal", "-shm"]) if (existsSync(`${sourceArtifact}${suffix}`)) copyFileSync(`${sourceArtifact}${suffix}`, `${target}${suffix}`);
    if (sha256(target) !== artifact.payloadSha256) throw transferError("staged target digest mismatch");
    return { verified: true, targetStorageUri: targetUri, stagedSha256: artifact.payloadSha256 } as JsonObject;
  }

  async verifyTarget(movement: MovementRecord, artifact: MovementArtifactEvidence, staging: JsonObject): Promise<JsonObject> {
    const uri = staging.targetStorageUri;
    if (typeof uri !== "string") throw transferError("target staging evidence lacks storage URI");
    const target = pathFromFileUri(uri);
    if (!existsSync(target) || sha256(target) !== artifact.payloadSha256) throw transferError("target verification digest mismatch");
    return { verified: true, targetInstanceId: movement.targetInstanceId, digest: artifact.payloadSha256 } as JsonObject;
  }

  async cleanupTarget(movement: MovementRecord): Promise<void> {
    const staging = movement.evidence?.targetStaging as JsonObject | undefined;
    if (typeof staging?.targetStorageUri !== "string") return;
    this.quarantineFileSet(pathFromFileUri(staging.targetStorageUri), `abort-${movement.movementId}`);
  }

  async quarantineSourceAfterCommit(movement: MovementRecord): Promise<void> {
    const staging = movement.evidence?.targetStaging as JsonObject | undefined;
    const targetUri = typeof staging?.targetStorageUri === "string" ? staging.targetStorageUri : undefined;
    if (targetUri === undefined) return;
    // The source URI is deliberately supplied by recovery evidence when present; movement records
    // do not duplicate it. Cleanup is best-effort and quarantines rather than hard-deletes bytes.
    const sourceUri = typeof movement.evidence?.sourceStorageUri === "string" ? movement.evidence.sourceStorageUri : undefined;
    if (sourceUri !== undefined && sourceUri !== targetUri) this.quarantineFileSet(pathFromFileUri(sourceUri), `postcommit-${movement.movementId}`);
  }

  private quarantineFileSet(path: string, label: string): void {
    if (!existsSync(path)) return;
    const quarantine = `${path}.quarantined-${label}`;
    renameSync(path, quarantine);
    for (const suffix of ["-wal", "-shm"]) {
      if (existsSync(`${path}${suffix}`)) renameSync(`${path}${suffix}`, `${quarantine}${suffix}`);
    }
  }
}
