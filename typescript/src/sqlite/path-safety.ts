import { chmodSync, closeSync, existsSync, fsyncSync, lstatSync, mkdirSync, openSync, realpathSync, renameSync, rmSync, statSync } from "node:fs";
import path from "node:path";
import { randomUUID } from "node:crypto";
import { TenantDbError } from "../core/errors.js";
import { parseDatabaseId, type DatabaseId, type VirtualShardId } from "../core/ids.js";

export interface SqliteFileSetPaths {
  readonly databasePath: string;
  readonly walPath: string;
  readonly shmPath: string;
  readonly shardDirectory: string;
}

function storageError(op: string, message: string): TenantDbError {
  return new TenantDbError("TRANSFER_FAILED", {
    op,
    backend: "sqlite",
    retryable: false,
    message,
  });
}

export function canonicalStorageRoot(storageRoot: string, op = "sqlite.storageRoot"): string {
  if (storageRoot.length === 0 || storageRoot.includes("\0")) {
    throw storageError(op, "storageRoot must be a non-empty local filesystem path");
  }
  const resolved = path.resolve(storageRoot);
  if (!existsSync(resolved)) {
    mkdirSync(resolved, { recursive: true, mode: 0o700 });
  }
  const rootStat = lstatSync(resolved);
  if (rootStat.isSymbolicLink() || !rootStat.isDirectory()) {
    throw storageError(op, "storageRoot must be a real local directory, not a symlink or file");
  }
  chmodSync(resolved, 0o700);
  return realpathSync(resolved);
}

export function canonicalDatabaseFileSet(storageRoot: string, databaseId: DatabaseId, shardId: VirtualShardId): SqliteFileSetPaths {
  const root = canonicalStorageRoot(storageRoot);
  const validDatabaseId = parseDatabaseId(databaseId);
  if (!Number.isSafeInteger(shardId) || shardId < 0) {
    throw storageError("sqlite.canonicalDatabaseFileSet", "shardId must be a non-negative safe integer");
  }
  const sqliteRoot = path.join(root, "sqlite");
  const shardsRoot = path.join(sqliteRoot, "shards");
  const shardDirectory = path.join(shardsRoot, String(shardId));
  const databasePath = path.join(shardDirectory, `${validDatabaseId}.db`);
  for (const candidate of [sqliteRoot, shardsRoot, shardDirectory, databasePath]) {
    const relative = path.relative(root, candidate);
    if (relative === "" || relative.startsWith("..") || path.isAbsolute(relative)) {
      throw storageError("sqlite.canonicalDatabaseFileSet", "canonical database path escapes storageRoot");
    }
  }
  return {
    databasePath,
    walPath: `${databasePath}-wal`,
    shmPath: `${databasePath}-shm`,
    shardDirectory,
  };
}

function rejectSymlinkTraversal(root: string, target: string, op: string): void {
  const relative = path.relative(root, target);
  if (relative === "" || relative.startsWith("..") || path.isAbsolute(relative)) {
    throw storageError(op, "path escapes storageRoot");
  }
  let current = root;
  for (const segment of relative.split(path.sep)) {
    current = path.join(current, segment);
    if (!existsSync(current)) continue;
    const stat = lstatSync(current);
    if (stat.isSymbolicLink()) {
      throw storageError(op, "canonical SQLite paths reject symlink traversal");
    }
  }
}

export function prepareCanonicalFileSet(paths: SqliteFileSetPaths, storageRoot: string): void {
  const root = canonicalStorageRoot(storageRoot);
  rejectSymlinkTraversal(root, paths.databasePath, "sqlite.prepareCanonicalFileSet");
  mkdirSync(path.dirname(paths.databasePath), { recursive: true, mode: 0o700 });
  chmodSync(path.dirname(paths.databasePath), 0o700);
  if (!existsSync(paths.databasePath)) {
    const fd = openSync(paths.databasePath, "wx", 0o600);
    closeSync(fd);
  }
  chmodSync(paths.databasePath, 0o600);
  rejectSymlinkTraversal(root, paths.databasePath, "sqlite.prepareCanonicalFileSet");
}

export function assertCanonicalExistingFileSet(paths: SqliteFileSetPaths, storageRoot: string): void {
  const root = canonicalStorageRoot(storageRoot);
  rejectSymlinkTraversal(root, paths.databasePath, "sqlite.assertCanonicalExistingFileSet");
  if (!existsSync(paths.databasePath)) {
    throw new TenantDbError("RESTORE_FAILED", {
      op: "sqlite.assertCanonicalExistingFileSet",
      backend: "sqlite",
      retryable: false,
      message: "canonical SQLite database file is missing",
    });
  }
  const stat = statSync(paths.databasePath);
  if (!stat.isFile()) {
    throw storageError("sqlite.assertCanonicalExistingFileSet", "canonical SQLite database path is not a regular file");
  }
}

export function fsyncFileAndContainingDirectory(filePath: string): void {
  const fileFd = openSync(filePath, "r");
  try {
    fsyncSync(fileFd);
  } finally {
    closeSync(fileFd);
  }
  const directoryFd = openSync(path.dirname(filePath), "r");
  try {
    fsyncSync(directoryFd);
  } finally {
    closeSync(directoryFd);
  }
}

export function fsyncDirectory(directoryPath: string): void {
  const fd = openSync(directoryPath, "r");
  try {
    fsyncSync(fd);
  } finally {
    closeSync(fd);
  }
}

export interface SqliteQuarantineMove {
  readonly quarantineId: string;
  readonly quarantineDirectory: string;
  readonly movedPaths: readonly string[];
}

/** Move db/wal/shm as one filesystem lifecycle unit into canonical quarantine. */
export function quarantineFileSet(
  storageRoot: string,
  databaseId: DatabaseId,
  source: SqliteFileSetPaths,
): SqliteQuarantineMove {
  const root = canonicalStorageRoot(storageRoot);
  const validDatabaseId = parseDatabaseId(databaseId);
  const quarantineId = randomUUID();
  const quarantineDirectory = path.join(root, "sqlite", "quarantine", validDatabaseId, quarantineId);
  const relative = path.relative(root, quarantineDirectory);
  if (relative === "" || relative.startsWith("..") || path.isAbsolute(relative)) {
    throw storageError("sqlite.quarantineFileSet", "quarantine path escapes storageRoot");
  }
  mkdirSync(quarantineDirectory, { recursive: true, mode: 0o700 });
  chmodSync(quarantineDirectory, 0o700);
  const moved: string[] = [];
  for (const sourcePath of [source.databasePath, source.walPath, source.shmPath]) {
    if (!existsSync(sourcePath)) continue;
    rejectSymlinkTraversal(root, sourcePath, "sqlite.quarantineFileSet");
    const destination = path.join(quarantineDirectory, path.basename(sourcePath));
    renameSync(sourcePath, destination);
    chmodSync(destination, 0o600);
    moved.push(destination);
  }
  fsyncDirectory(source.shardDirectory);
  fsyncDirectory(quarantineDirectory);
  fsyncDirectory(path.dirname(quarantineDirectory));
  return { quarantineId, quarantineDirectory, movedPaths: moved };
}

export function sidecarState(paths: SqliteFileSetPaths): "wal-present" | "wal-empty" | "wal-absent" | "unknown" {
  try {
    if (!existsSync(paths.walPath)) return "wal-absent";
    return statSync(paths.walPath).size === 0 ? "wal-empty" : "wal-present";
  } catch {
    return "unknown";
  }
}


export type SqliteStagingPurpose = "movement" | "restore" | "archive" | "export" | "erasure" | "backup" | "restore-test" | "provision";

/** Canonical staging location. Provisioning uses the dedicated binding-level
 * purpose `provision` because SPEC-SQLITE §2.1 has no provisioning enum value. */
export function stagingDatabaseFileSet(
  storageRoot: string,
  purpose: SqliteStagingPurpose,
  operationId: string,
  databaseId: DatabaseId,
): SqliteFileSetPaths {
  if (!/^[0-9a-f-]{36}$/.test(operationId)) throw storageError("sqlite.stagingDatabaseFileSet", "operationId must be canonical UUID text");
  const root = canonicalStorageRoot(storageRoot);
  const validDatabaseId = parseDatabaseId(databaseId);
  const shardDirectory = path.join(root, "sqlite", "staging", purpose, operationId);
  const databasePath = path.join(shardDirectory, `${validDatabaseId}.db`);
  const relative = path.relative(root, databasePath);
  if (relative === "" || relative.startsWith("..") || path.isAbsolute(relative)) {
    throw storageError("sqlite.stagingDatabaseFileSet", "staging database path escapes storageRoot");
  }
  return { databasePath, walPath: `${databasePath}-wal`, shmPath: `${databasePath}-shm`, shardDirectory };
}

/** Atomically publish a verified staged SQLite image into its canonical shard path. */
export function publishStagedFileSet(storageRoot: string, staging: SqliteFileSetPaths, target: SqliteFileSetPaths): void {
  const root = canonicalStorageRoot(storageRoot);
  rejectSymlinkTraversal(root, staging.databasePath, "sqlite.publishStagedFileSet");
  rejectSymlinkTraversal(root, target.databasePath, "sqlite.publishStagedFileSet");
  if (!existsSync(staging.databasePath)) throw storageError("sqlite.publishStagedFileSet", "staged database file is missing");
  if (existsSync(target.databasePath)) throw storageError("sqlite.publishStagedFileSet", "canonical database file already exists");
  if (existsSync(staging.walPath) && statSync(staging.walPath).size !== 0) {
    throw storageError("sqlite.publishStagedFileSet", "staged database has a non-empty WAL and is not publishable");
  }
  mkdirSync(path.dirname(target.databasePath), { recursive: true, mode: 0o700 });
  chmodSync(path.dirname(target.databasePath), 0o700);
  fsyncFileAndContainingDirectory(staging.databasePath);
  renameSync(staging.databasePath, target.databasePath);
  chmodSync(target.databasePath, 0o600);
  for (const sidecar of [staging.walPath, staging.shmPath]) {
    if (existsSync(sidecar) && statSync(sidecar).size === 0) rmSync(sidecar, { force: true });
  }
  fsyncDirectory(path.dirname(target.databasePath));
  fsyncDirectory(staging.shardDirectory);
}
