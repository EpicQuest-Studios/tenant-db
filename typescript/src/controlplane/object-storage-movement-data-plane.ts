import { existsSync, mkdirSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { createHash } from "node:crypto";
import type { JsonObject } from "../core/canonical-json.js";
import { TenantDbError } from "../core/errors.js";
import type { InstanceId } from "../core/ids.js";
import type { ArtifactRecord, MovementRecord, PlacementRecord } from "../core/records.js";
import type { MovementArtifactEvidence, MovementDataPlane } from "./movement-controller.js";
import type { RestoreFailoverArtifactEvidence, RestoreFailoverDataPlane } from "./restore-failover.js";
import { SqliteArtifactFactory } from "../sqlite/artifact-factory.js";
import { validateSqliteImageFileAndDigest } from "../sqlite/image-validation.js";
import { canonicalDatabaseFileSet, publishStagedFileSet, stagingDatabaseFileSet } from "../sqlite/path-safety.js";
import { hashFile } from "../sqlite/artifact-files.js";
import { removeSqliteStagingFileSet } from "../sqlite/movement-backup.js";
import { tdba1ManifestSha256 } from "../core/tdba1.js";
import { SqliteFileMovementDataPlane, type SqliteFileMovementDataPlaneOptions } from "./sqlite-movement-data-plane.js";
import type { ObjectStorageArtifactTransport } from "../transfer/object-artifact-transport.js";

function pathFromFileUri(uri: string): string { return uri.startsWith("file://") ? fileURLToPath(uri) : path.resolve(uri); }
function transferError(message: string): TenantDbError { return new TenantDbError("TRANSFER_FAILED", { op: "controlplane.objectStorageDataPlane", backend: "transport", retryable: false, message }); }
function targetRoot(targetPath: string): string {
  const shardDirectory = path.dirname(targetPath);
  const shardsDirectory = path.dirname(shardDirectory);
  const sqliteDirectory = path.dirname(shardsDirectory);
  const root = path.dirname(sqliteDirectory);
  if (!/^[0-9]+$/.test(path.basename(shardDirectory)) || path.basename(shardsDirectory) !== "shards" || path.basename(sqliteDirectory) !== "sqlite") throw transferError(`target SQLite path is not canonical: ${targetPath}`);
  return root;
}
async function hashStream(stream: AsyncIterable<Uint8Array>): Promise<{ byteLength: bigint; sha256: string }> {
  const hash = createHash("sha256"); let length = 0n;
  for await (const chunk of stream) { hash.update(chunk); length += BigInt(chunk.length); }
  return { byteLength: length, sha256: hash.digest("hex") };
}

/** Target-side capability boundary. In multi-machine deployments implement this with an authenticated target-local agent/RPC. */
export interface MovementTargetAgent {
  stageTarget(movement: MovementRecord, artifact: MovementArtifactEvidence): Promise<JsonObject>;
  verifyTarget(movement: MovementRecord, artifact: MovementArtifactEvidence, staging: JsonObject): Promise<JsonObject>;
  publishTarget(movement: MovementRecord, artifact: MovementArtifactEvidence): Promise<JsonObject>;
  cleanupTarget(movement: MovementRecord): Promise<void>;
}

/** Local target-agent adapter useful for tests and single-process composition; production multi-machine callers supply an RPC agent. */
export class LocalMovementTargetAgent implements MovementTargetAgent {
  constructor(private readonly targetDataPlane: MovementDataPlane) {}
  stageTarget(movement: MovementRecord, artifact: MovementArtifactEvidence): Promise<JsonObject> { return this.targetDataPlane.stageTarget(movement, artifact); }
  verifyTarget(movement: MovementRecord, artifact: MovementArtifactEvidence, staging: JsonObject): Promise<JsonObject> { return this.targetDataPlane.verifyTarget(movement, artifact, staging); }
  publishTarget(movement: MovementRecord, artifact: MovementArtifactEvidence): Promise<JsonObject> { return this.targetDataPlane.publishTarget(movement, artifact); }
  cleanupTarget(movement: MovementRecord): Promise<void> { return this.targetDataPlane.cleanupTarget(movement); }
}

/** Target-local agent backed by the real SQLite staging data plane and object-storage artifact factory. Useful in-process and as the target-side implementation behind an authenticated RPC boundary. */
export class ObjectStorageSqliteTargetAgent extends LocalMovementTargetAgent {
  constructor(options: SqliteFileMovementDataPlaneOptions & { readonly objectTransport: ObjectStorageArtifactTransport }) {
    const artifactFactory = new SqliteArtifactFactory({ storageRoot: path.join(options.artifactRoot, "target-object-factory"), transport: options.objectTransport });
    super(new SqliteFileMovementDataPlane({ ...options, artifactFactory }));
  }
}

export interface ObjectStorageSqliteMovementDataPlaneOptions extends SqliteFileMovementDataPlaneOptions {
  readonly objectTransport: ObjectStorageArtifactTransport;
  readonly targetAgent: MovementTargetAgent;
}

/**
 * Multi-machine SQLite copy movement data plane. Source artifacts are immutable object-storage objects;
 * target staging/verification/publication is delegated to a target-local authenticated agent rather than
 * assuming a shared filesystem. Source quarantine remains local to the source data plane.
 */
export class ObjectStorageSqliteMovementDataPlane implements MovementDataPlane {
  private readonly sourceDataPlane: SqliteFileMovementDataPlane;
  private readonly targetAgent: MovementTargetAgent;

  constructor(options: ObjectStorageSqliteMovementDataPlaneOptions) {
    const artifactFactory = new SqliteArtifactFactory({ storageRoot: path.join(options.artifactRoot, "object-factory"), transport: options.objectTransport });
    this.sourceDataPlane = new SqliteFileMovementDataPlane({ ...options, artifactFactory });
    this.targetAgent = options.targetAgent;
  }

  createArtifact(movement: MovementRecord, placement: PlacementRecord, coverage: "prefetch-nonauthoritative" | "complete-post-freeze"): Promise<MovementArtifactEvidence> {
    return this.sourceDataPlane.createArtifact(movement, placement, coverage);
  }
  stageTarget(movement: MovementRecord, artifact: MovementArtifactEvidence): Promise<JsonObject> { return this.targetAgent.stageTarget(movement, artifact); }
  verifyTarget(movement: MovementRecord, artifact: MovementArtifactEvidence, staging: JsonObject): Promise<JsonObject> { return this.targetAgent.verifyTarget(movement, artifact, staging); }
  publishTarget(movement: MovementRecord, artifact: MovementArtifactEvidence): Promise<JsonObject> { return this.targetAgent.publishTarget(movement, artifact); }
  cleanupTarget(movement: MovementRecord): Promise<void> { return this.targetAgent.cleanupTarget(movement); }
  quarantineSourceAfterCommit(movement: MovementRecord): Promise<void> { return this.sourceDataPlane.quarantineSourceAfterCommit(movement); }
}

export interface ObjectStorageSqliteRestoreDataPlaneOptions {
  readonly artifactFactory: SqliteArtifactFactory;
  readonly objectTransport: ObjectStorageArtifactTransport;
  readonly restoreRoot: string;
  readonly targetStorageUriForInstance: (instanceId: InstanceId, sourceStorageUri: string) => string;
}

/** Object-storage/SQLite restore-failover data plane with staged restoration and post-commit atomic publication. */
export class ObjectStorageSqliteRestoreDataPlane implements RestoreFailoverDataPlane {
  constructor(private readonly options: ObjectStorageSqliteRestoreDataPlaneOptions) { mkdirSync(options.restoreRoot, { recursive: true, mode: 0o700 }); }

  async validateArtifact(_movement: MovementRecord, artifact: ArtifactRecord): Promise<RestoreFailoverArtifactEvidence> {
    const object = await this.options.objectTransport.getArtifact(artifact.locator);
    const { storedByteLength: _storedByteLength, storedSha256: _storedSha256, ...headerProjection } = object.manifest;
    if (tdba1ManifestSha256(headerProjection) !== artifact.manifestSha256) throw transferError("restore artifact manifest digest does not match catalog lineage");
    if (object.manifest.artifactId !== artifact.artifactId || object.manifest.purpose !== artifact.purpose || object.manifest.databaseId !== artifact.databaseId) throw transferError("restore artifact manifest identity/purpose/database lineage does not match catalog");
    if (!["consistent-snapshot", "archive-point", "complete-post-freeze"].includes(object.manifest.coverage)) throw transferError("restore artifact manifest coverage is not a validated restorable consistency point");
    const measured = await hashStream(object.stream);
    if (measured.byteLength !== object.manifest.storedByteLength || measured.sha256 !== object.manifest.storedSha256) throw transferError("restore artifact object bytes do not match immutable manifest measurements");
    return { artifactId: artifact.artifactId, manifestSha256: artifact.manifestSha256, byteLength: measured.byteLength, coverage: object.manifest.coverage };
  }

  private paths(movement: MovementRecord): { targetUri: string; root: string; stagingDatabasePath: string; targetDatabasePath: string } {
    const sourceUri = movement.evidence?.sourceStorageUri;
    if (typeof sourceUri !== "string") throw transferError("restore movement lacks durable sourceStorageUri evidence");
    const targetUri = this.options.targetStorageUriForInstance(movement.targetInstanceId, sourceUri);
    const targetPath = pathFromFileUri(targetUri);
    const root = targetRoot(targetPath);
    const target = canonicalDatabaseFileSet(root, movement.databaseId, movement.shardId);
    if (target.databasePath !== targetPath) throw transferError("restore target URI does not match the canonical target database path");
    const staging = stagingDatabaseFileSet(root, "restore", movement.movementId, movement.databaseId);
    return { targetUri, root, stagingDatabasePath: staging.databasePath, targetDatabasePath: target.databasePath };
  }

  async stageRestore(movement: MovementRecord, artifact: RestoreFailoverArtifactEvidence, artifactRecord: ArtifactRecord): Promise<JsonObject> {
    const artifactId = artifact.artifactId;
    const durableRecord = artifactRecord;
    if (durableRecord.artifactId !== artifactId || durableRecord.manifestSha256 !== artifact.manifestSha256) throw transferError("restore artifact catalog identity/digest mismatch");
    const paths = this.paths(movement);
    if (existsSync(paths.targetDatabasePath)) throw transferError("canonical restore target already exists; refusing to overwrite uncommitted bytes");
    mkdirSync(path.dirname(paths.stagingDatabasePath), { recursive: true, mode: 0o700 });
    removeSqliteStagingFileSet(paths.stagingDatabasePath);
    const decoded = await this.options.artifactFactory.decodeToFile(durableRecord, paths.stagingDatabasePath);
    const validation = await validateSqliteImageFileAndDigest(paths.stagingDatabasePath, { integrityLevel: "quick", checkpointForPublish: true });
    if (decoded.plaintextSha256 !== undefined && decoded.plaintextSha256 !== validation.sha256) throw transferError("restored payload digest mismatch");
    return { staged: true, targetStorageUri: paths.targetUri, stagedDatabasePath: paths.stagingDatabasePath, stagedSha256: validation.sha256, targetRoot: paths.root };
  }

  async verifyRestoredTarget(movement: MovementRecord, _artifact: RestoreFailoverArtifactEvidence, staging: JsonObject): Promise<JsonObject> {
    const stagedPath = staging.stagedDatabasePath;
    if (typeof stagedPath !== "string" || !existsSync(stagedPath)) throw transferError("restored staging database is missing");
    const validation = await validateSqliteImageFileAndDigest(stagedPath, { integrityLevel: "quick", checkpointForPublish: true });
    const schemaCompatible = movement.evidence?.expectedSchemaFingerprint === undefined || movement.evidence.expectedSchemaFingerprint === movement.evidence.artifactSchemaFingerprint;
    return { verified: true, schemaCompatible, digest: validation.sha256, byteLength: validation.byteLength.toString(), integrityLevel: validation.integrityLevel };
  }

  async publishRestoredTarget(movement: MovementRecord, artifact: RestoreFailoverArtifactEvidence): Promise<JsonObject> {
    void artifact;
    const staging = movement.evidence?.targetStaging as JsonObject | undefined;
    if (staging === undefined) throw transferError("restore publication lacks verified staging evidence");
    const stagedPath = staging.stagedDatabasePath;
    if (typeof stagedPath !== "string") throw transferError("restore publication lacks verified staging evidence");
    const paths = this.paths(movement);
    if (existsSync(paths.targetDatabasePath)) {
      if (typeof staging.stagedSha256 !== "string") throw transferError("cannot idempotently validate existing restore target without digest evidence");
      const measured = await hashFile(paths.targetDatabasePath);
      if (measured.sha256 !== staging.stagedSha256) throw transferError("canonical restore target already exists with different bytes");
      removeSqliteStagingFileSet(stagedPath);
      return { published: true, alreadyPublished: true, targetStorageUri: paths.targetUri };
    }
    if (!existsSync(stagedPath)) throw transferError("verified restored staging database is missing before publication");
    const validation = await validateSqliteImageFileAndDigest(stagedPath, { integrityLevel: "quick", checkpointForPublish: true });
    if (typeof staging.stagedSha256 === "string" && validation.sha256 !== staging.stagedSha256) throw transferError("restored staging bytes changed before publication");
    publishStagedFileSet(paths.root, stagingDatabaseFileSet(paths.root, "restore", movement.movementId, movement.databaseId), canonicalDatabaseFileSet(paths.root, movement.databaseId, movement.shardId));
    return { published: true, targetStorageUri: paths.targetUri };
  }

  async cleanupFailedRestore(movement: MovementRecord): Promise<void> {
    const staging = movement.evidence?.targetStaging as JsonObject | undefined;
    if (typeof staging?.stagedDatabasePath === "string") removeSqliteStagingFileSet(staging.stagedDatabasePath);
    else {
      try { removeSqliteStagingFileSet(this.paths(movement).stagingDatabasePath); } catch { /* best-effort disposable staging cleanup */ }
    }
  }
}
