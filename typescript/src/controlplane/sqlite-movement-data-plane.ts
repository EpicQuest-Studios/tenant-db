import { existsSync, mkdirSync, statSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import type { JsonObject } from "../core/canonical-json.js";
import { TenantDbError } from "../core/errors.js";
import { createUuidV7, type InstanceId } from "../core/ids.js";
import type { ArtifactRecord, IsolationMode, MovementRecord, PlacementRecord } from "../core/records.js";
import type { TenantDirectory } from "../core/ports.js";
import { epochMillisecondsToTimestamp } from "../core/timestamps.js";
import { tdba1ManifestSha256 } from "../core/tdba1.js";
import type { MovementArtifactEvidence, MovementDataPlane } from "./movement-controller.js";
import { SqliteArtifactFactory } from "../sqlite/artifact-factory.js";
import { validateSqliteImageFileAndDigest } from "../sqlite/image-validation.js";
import { canonicalDatabaseFileSet, publishStagedFileSet, stagingDatabaseFileSet, type SqliteFileSetPaths } from "../sqlite/path-safety.js";
import { hashFile } from "../sqlite/artifact-files.js";
import { LocalFileArtifactTransport } from "../transfer/local-artifact-transport.js";
import { quarantineSqliteFileSetAtPath, removeSqliteStagingFileSet, type SqliteOnlineBackupPort } from "../sqlite/movement-backup.js";

function pathFromFileUri(uri: string): string {
  if (uri.startsWith("file://")) return fileURLToPath(uri);
  return path.resolve(uri);
}
function transferError(message: string, retryable = false): TenantDbError { return new TenantDbError("TRANSFER_FAILED", { op: "sqlite.movementDataPlane", backend: "sqlite", retryable, message }); }
function nowIso() { return epochMillisecondsToTimestamp(Date.now()); }

function targetRootForCanonicalDatabasePath(targetPath: string): string {
  const shardDirectory = path.dirname(targetPath);
  const shardsDirectory = path.dirname(shardDirectory);
  const sqliteDirectory = path.dirname(shardsDirectory);
  const root = path.dirname(sqliteDirectory);
  if (!/^[0-9]+$/.test(path.basename(shardDirectory)) || path.basename(shardsDirectory) !== "shards" || path.basename(sqliteDirectory) !== "sqlite") {
    throw transferError(`target SQLite path is not the canonical shard layout: ${targetPath}`);
  }
  return root;
}

function sqliteFileSetExists(databasePath: string): boolean {
  return existsSync(databasePath) || existsSync(`${databasePath}-wal`) || existsSync(`${databasePath}-shm`);
}

export interface SqliteFileMovementDataPlaneOptions {
  /** Durable scratch root used by the artifact factory spool and transport. */
  readonly artifactRoot: string;
  readonly artifactCatalog: Pick<TenantDirectory, "putArtifactRecord" | "getArtifactRecord">;
  readonly backupPort: SqliteOnlineBackupPort;
  readonly artifactFactory?: SqliteArtifactFactory;
  /** Resolve the canonical target database URI for an instance and source database URI. */
  readonly targetStorageUriForInstance: (instanceId: InstanceId, sourceStorageUri: string) => string;
}

/**
 * SQLite movement data plane backed by the real Online Backup API and canonical
 * immutable tdba1 artifacts. It never copies live db/-wal/-shm files directly and
 * never publishes bytes into a canonical target path before ownership commit.
 */
export class SqliteFileMovementDataPlane implements MovementDataPlane {
  private readonly artifactFactory: SqliteArtifactFactory;

  constructor(private readonly options: SqliteFileMovementDataPlaneOptions) {
    mkdirSync(options.artifactRoot, { recursive: true, mode: 0o700 });
    this.artifactFactory = options.artifactFactory ?? new SqliteArtifactFactory({
      storageRoot: path.join(options.artifactRoot, "factory"),
      transport: new LocalFileArtifactTransport({ root: path.join(options.artifactRoot, "transport") }),
    });
  }

  async createArtifact(movement: MovementRecord, placement: PlacementRecord, coverage: "prefetch-nonauthoritative" | "complete-post-freeze"): Promise<MovementArtifactEvidence> {
    const sourcePath = pathFromFileUri(placement.storageUri);
    if (!existsSync(sourcePath) || !statSync(sourcePath).isFile()) throw transferError(`source SQLite database file does not exist: ${sourcePath}`);
    const operationId = createUuidV7();
    const staging = stagingDatabaseFileSet(this.options.artifactRoot, "movement", operationId, movement.databaseId);
    const backup = await this.options.backupPort.backupToStaging({ databaseId: movement.databaseId, sourcePath, destinationPath: staging.databasePath, rate: 128 });
    const isolation: IsolationMode = placement.physicalShardIndex === undefined ? "sqlite-database" : "sqlite-query";
    const image = await validateSqliteImageFileAndDigest(staging.databasePath, {
      integrityLevel: "quick",
      checkpointForPublish: true,
      expectedIdentity: {
        databaseId: movement.databaseId,
        shardId: movement.shardId,
        isolation,
        ...(placement.tenantKey === undefined ? {} : { tenantKey: placement.tenantKey }),
        ...(placement.physicalShardIndex === undefined ? {} : { physicalShardIndex: placement.physicalShardIndex }),
      },
    });
    const produced = await this.artifactFactory.produce({
      purpose: coverage === "complete-post-freeze" ? "movement-final" : "movement-prefetch",
      artifactKind: "sqlite-database-image",
      isolation,
      ...(placement.tenantKey === undefined ? {} : { tenantKey: placement.tenantKey }),
      databaseId: movement.databaseId,
      shardId: movement.shardId,
      sourceInstanceId: movement.sourceInstanceId,
      sourceOwnerEpoch: movement.sourceOwnerEpoch,
      movementId: movement.movementId,
      ...(movement.writeFenceId === undefined ? {} : { writeFenceId: movement.writeFenceId }),
      ...(placement.writeFenceSequence === undefined ? {} : { writeFenceSequence: placement.writeFenceSequence }),
      coverage,
      payloadMediaType: "application/vnd.sqlite3",
      compression: "zstd",
      payloadPath: staging.databasePath,
      plaintextSha256: image.sha256,
    });
    const metadata = {
      ...(produced.locator.metadata ?? {}),
      purpose: coverage === "complete-post-freeze" ? "movement-final" : "movement-prefetch",
      coverage,
      movementId: movement.movementId,
      ...(movement.writeFenceId === undefined ? {} : { writeFenceId: movement.writeFenceId }),
      backupMethod: backup.method,
      sourceStorageUri: placement.storageUri,
    } as JsonObject;
    const locator = { ...produced.locator, metadata };
    const record: ArtifactRecord = {
      artifactId: produced.artifactId,
      ...(placement.tenantKey === undefined ? {} : { tenantKey: placement.tenantKey }),
      databaseId: movement.databaseId,
      purpose: coverage === "complete-post-freeze" ? "movement-final" : "movement-prefetch",
      coverage,
      state: "available",
      locator,
      manifestSha256: tdba1ManifestSha256(produced.header),
      storedByteLength: produced.manifest.storedByteLength,
      storedSha256: produced.manifest.storedSha256,
      retentionClass: "movement",
      createdAt: nowIso(),
      validatedAt: nowIso(),
      recordVersion: 1n,
    };
    await this.options.artifactCatalog.putArtifactRecord(record);
    return {
      artifactId: produced.artifactId,
      manifestSha256: record.manifestSha256,
      payloadSha256: image.sha256,
      byteLength: image.byteLength,
      purpose: record.purpose,
      coverage,
      movementId: movement.movementId,
      ...(movement.writeFenceId === undefined ? {} : { writeFenceId: movement.writeFenceId }),
    };
  }

  private targetUri(movement: MovementRecord): string {
    const sourceUri = movement.evidence?.sourceStorageUri;
    if (typeof sourceUri !== "string" || sourceUri.length === 0) throw transferError("movement evidence lacks durable sourceStorageUri");
    return this.options.targetStorageUriForInstance(movement.targetInstanceId, sourceUri);
  }

  private stagingPaths(movement: MovementRecord, targetUri: string, operationId: string): { root: string; staging: SqliteFileSetPaths; target: SqliteFileSetPaths; targetPath: string } {
    const targetPath = pathFromFileUri(targetUri);
    const root = targetRootForCanonicalDatabasePath(targetPath);
    const target = canonicalDatabaseFileSet(root, movement.databaseId, movement.shardId);
    if (target.databasePath !== targetPath) throw transferError("target storage URI does not match the canonical target database path");
    return { root, staging: stagingDatabaseFileSet(root, "movement", operationId, movement.databaseId), target, targetPath };
  }

  async stageTarget(movement: MovementRecord, artifact: MovementArtifactEvidence): Promise<JsonObject> {
    if (artifact.coverage !== "complete-post-freeze" || artifact.purpose !== "movement-final") throw transferError("only a complete post-freeze movement-final artifact may activate a target");
    const targetUri = this.targetUri(movement);
    // Movement-id-derived staging is stable across crash retries and gives abort recovery
    // a durable operation namespace even if the crash happened before the state CAS.
    const operationId = movement.movementId;
    const { root, staging, target } = this.stagingPaths(movement, targetUri, operationId);
    if (existsSync(target.databasePath)) throw transferError("canonical target file set already exists; refusing to overwrite uncommitted tenant bytes");
    mkdirSync(staging.shardDirectory, { recursive: true, mode: 0o700 });
    // Staged target bytes are uncommitted and disposable; removing a partial retry here
    // is safe because ownership still proves the canonical target has not activated.
    removeSqliteStagingFileSet(staging.databasePath);
    const record = await this.options.artifactCatalog.getArtifactRecord(artifact.artifactId);
    if (record.manifestSha256 !== artifact.manifestSha256 || record.databaseId !== movement.databaseId || record.purpose !== "movement-final" || record.state !== "available") {
      throw transferError("artifact catalog evidence does not match the verified movement-final artifact");
    }
    const decoded = await this.artifactFactory.decodeToFile({ ...record, locator: { ...record.locator, metadata: { ...(record.locator.metadata ?? {}) } } }, staging.databasePath);
    if (artifact.payloadSha256 !== undefined && decoded.plaintextSha256 !== artifact.payloadSha256) throw transferError("decoded target payload digest does not match movement artifact evidence");
    const validation = await validateSqliteImageFileAndDigest(staging.databasePath, { integrityLevel: "quick", checkpointForPublish: true });
    if (artifact.payloadSha256 !== undefined && validation.sha256 !== artifact.payloadSha256) throw transferError("staged target digest mismatch");
    return {
      verified: true,
      operationId,
      targetStorageUri: targetUri,
      stagedDatabasePath: staging.databasePath,
      stagedSha256: validation.sha256,
      artifactManifestSha256: artifact.manifestSha256,
      targetRoot: root,
    } as JsonObject;
  }

  async verifyTarget(movement: MovementRecord, artifact: MovementArtifactEvidence, stagingEvidence: JsonObject): Promise<JsonObject> {
    const stagedPath = stagingEvidence.stagedDatabasePath;
    if (typeof stagedPath !== "string") throw transferError("target staging evidence lacks staged database path");
    if (!existsSync(stagedPath)) throw transferError("staged target database is missing");
    const validation = await validateSqliteImageFileAndDigest(stagedPath, { integrityLevel: "quick", checkpointForPublish: true });
    if (artifact.payloadSha256 !== undefined && validation.sha256 !== artifact.payloadSha256) throw transferError("target verification digest mismatch");
    return { verified: true, targetInstanceId: movement.targetInstanceId, digest: validation.sha256, integrityLevel: validation.integrityLevel, byteLength: validation.byteLength.toString() } as JsonObject;
  }

  /** Publish an already verified staged image after ownership commit. Idempotent across post-commit crashes. */
  async publishTarget(movement: MovementRecord, artifact: MovementArtifactEvidence): Promise<JsonObject> {
    const stagingEvidence = movement.evidence?.targetStaging as JsonObject | undefined;
    const operationId = stagingEvidence?.operationId;
    const targetUri = typeof stagingEvidence?.targetStorageUri === "string" ? stagingEvidence.targetStorageUri : this.targetUri(movement);
    if (typeof operationId !== "string") throw transferError("post-commit target publication lacks staging operation evidence");
    const { root, staging, target } = this.stagingPaths(movement, targetUri, operationId);
    if (existsSync(target.databasePath)) {
      if (artifact.payloadSha256 === undefined) throw transferError("cannot idempotently validate existing target without payload digest evidence");
      const measured = await hashFile(target.databasePath);
      if (measured.sha256 !== artifact.payloadSha256) throw transferError("canonical target already exists with different bytes");
      removeSqliteStagingFileSet(staging.databasePath);
      return { published: true, alreadyPublished: true, targetStorageUri: targetUri } as JsonObject;
    }
    if (!existsSync(staging.databasePath)) throw transferError("verified staged target is missing before post-commit publication");
    const validation = await validateSqliteImageFileAndDigest(staging.databasePath, { integrityLevel: "quick", checkpointForPublish: true });
    if (artifact.payloadSha256 !== undefined && validation.sha256 !== artifact.payloadSha256) throw transferError("staged target changed before post-commit publication");
    publishStagedFileSet(root, staging, target);
    return { published: true, targetStorageUri: targetUri } as JsonObject;
  }

  async cleanupTarget(movement: MovementRecord): Promise<void> {
    const staging = movement.evidence?.targetStaging as JsonObject | undefined;
    const paths = new Set<string>();
    if (typeof staging?.stagedDatabasePath === "string") paths.add(staging.stagedDatabasePath);
    const errors: unknown[] = [];
    try {
      const targetUri = typeof staging?.targetStorageUri === "string" ? staging.targetStorageUri : this.targetUri(movement);
      const deterministic = this.stagingPaths(movement, targetUri, movement.movementId);
      paths.add(deterministic.staging.databasePath);
    } catch (error) {
      errors.push(error);
    }
    for (const databasePath of paths) {
      if (!sqliteFileSetExists(databasePath)) continue;
      try {
        removeSqliteStagingFileSet(databasePath);
      } catch (error) {
        errors.push(error);
      }
    }
    if (errors.length === 1) throw errors[0];
    if (errors.length > 1) {
      throw new TenantDbError("TRANSFER_FAILED", { op: "sqlite.movementDataPlane", backend: "sqlite", retryable: false, message: "target staging cleanup did not complete cleanly", cause: new AggregateError(errors, "target staging cleanup errors") });
    }
  }

  async quarantineSourceAfterCommit(movement: MovementRecord): Promise<void> {
    const sourceUri = movement.evidence?.sourceStorageUri;
    if (typeof sourceUri !== "string" || sourceUri.length === 0) throw transferError("post-commit source quarantine lacks durable sourceStorageUri evidence");
    const sourcePath = pathFromFileUri(sourceUri);
    const targetUri = (movement.evidence?.targetStaging as JsonObject | undefined)?.targetStorageUri;
    if (typeof targetUri === "string" && pathFromFileUri(targetUri) === sourcePath) throw transferError("refusing to quarantine source because it is the target path");
    if (!existsSync(sourcePath) && !existsSync(`${sourcePath}-wal`) && !existsSync(`${sourcePath}-shm`)) return;
    quarantineSqliteFileSetAtPath(sourcePath, `postcommit-${movement.movementId}`);
  }
}
