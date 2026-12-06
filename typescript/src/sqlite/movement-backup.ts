import { chmodSync, existsSync, mkdirSync, renameSync, rmSync, statSync } from "node:fs";
import path from "node:path";
import { TenantDbError } from "../core/errors.js";
import { createUuidV7, type DatabaseId } from "../core/ids.js";
import type { SqliteBackend, SqliteBackupWorkerResult } from "./types.js";
import type { SqliteHandleManager } from "./handle-manager.js";
import { fsyncDirectory, fsyncFileAndContainingDirectory } from "./path-safety.js";

export interface SqliteOnlineBackupRequest {
  readonly databaseId: DatabaseId;
  readonly sourcePath: string;
  readonly destinationPath: string;
  readonly rate?: number;
}

export interface SqliteOnlineBackupReport {
  readonly method: "online-backup";
  readonly totalPages: bigint;
  readonly steps: number;
  readonly restarted: boolean;
}

/** Narrow port through which control-plane movement uses the SQLite Online Backup API. */
export interface SqliteOnlineBackupPort {
  backupToStaging(request: SqliteOnlineBackupRequest): Promise<SqliteOnlineBackupReport>;
}

function backupError(op: string, message: string, retryable = false): TenantDbError {
  return new TenantDbError("BACKUP_FAILED", { op, backend: "sqlite", retryable, message });
}

/** Owner-handle backup adapter. Backup leases are protocol-owned and remain admitted while tenant writes are fenced. */
export class SqliteOwnerOnlineBackupPort implements SqliteOnlineBackupPort {
  constructor(private readonly handles: SqliteHandleManager, private readonly backend: SqliteBackend) {}

  async backupToStaging(request: SqliteOnlineBackupRequest): Promise<SqliteOnlineBackupReport> {
    const op = "sqlite.ownerOnlineBackup";
    if (existsSync(request.destinationPath)) throw backupError(op, "backup staging destination already exists");
    mkdirSync(path.dirname(request.destinationPath), { recursive: true, mode: 0o700 });
    const generation = this.handles.generation(request.databaseId);
    if (generation === undefined) {
      throw new TenantDbError("OWNER_UNREACHABLE", { op, backend: "sqlite", retryable: true, message: "source owner handle is not reachable for Online Backup" });
    }
    const lease = this.handles.acquire(request.databaseId, "backup", op, generation);
    try {
      const result = await this.backend.invoke<SqliteBackupWorkerResult>({ kind: "backup-database", databaseId: request.databaseId, generation, destinationPath: request.destinationPath, ...(request.rate === undefined ? {} : { rate: request.rate }) });
      if (!existsSync(request.destinationPath) || statSync(request.destinationPath).size === 0) throw backupError(op, "Online Backup did not produce a non-empty staging image");
      fsyncFileAndContainingDirectory(request.destinationPath);
      return { method: "online-backup", totalPages: result.totalPages, steps: result.steps, restarted: result.restarted };
    } catch (error) {
      rmSync(request.destinationPath, { force: true });
      rmSync(`${request.destinationPath}-wal`, { force: true });
      rmSync(`${request.destinationPath}-shm`, { force: true });
      throw error;
    } finally {
      lease.release();
    }
  }
}

export interface SqliteFileSetQuarantineResult {
  readonly quarantineDirectory: string;
  readonly movedPaths: readonly string[];
}

function baseNameForSidecar(sourcePath: string): string {
  if (sourcePath.endsWith("-wal") || sourcePath.endsWith("-shm")) return `${path.basename(sourcePath.slice(-4) === "-wal" || sourcePath.slice(-4) === "-shm" ? sourcePath.slice(0, -4) : sourcePath)}${sourcePath.slice(-4)}`;
  return path.basename(sourcePath);
}

/** Move a db/-wal/-shm set into a unique sibling quarantine directory without deleting evidence. */
export function quarantineSqliteFileSetAtPath(databasePath: string, label: string): SqliteFileSetQuarantineResult {
  const op = "sqlite.quarantineFileSetAtPath";
  const directory = path.dirname(databasePath);
  const quarantineDirectory = path.join(directory, `.quarantined-${label.replace(/[^A-Za-z0-9_-]/g, "-")}-${createUuidV7()}`);
  mkdirSync(quarantineDirectory, { recursive: false, mode: 0o700 });
  chmodSync(quarantineDirectory, 0o700);
  const moved: string[] = [];
  const errors: unknown[] = [];
  for (const source of [databasePath, `${databasePath}-wal`, `${databasePath}-shm`]) {
    if (!existsSync(source)) continue;
    try {
      const destination = path.join(quarantineDirectory, baseNameForSidecar(source));
      renameSync(source, destination);
      chmodSync(destination, 0o600);
      moved.push(destination);
    } catch (error) {
      errors.push(error);
    }
  }
  try { fsyncDirectory(directory); } catch (error) { errors.push(error); }
  try { fsyncDirectory(quarantineDirectory); } catch (error) { errors.push(error); }
  if (errors.length > 0) {
    throw new TenantDbError("TRANSFER_FAILED", { op, backend: "sqlite", retryable: false, message: "SQLite file-set quarantine did not complete cleanly", cause: new AggregateError(errors, "quarantine errors") });
  }
  return { quarantineDirectory, movedPaths: moved };
}

/** Remove only operation-owned staging bytes; every removal/fsync failure is surfaced. */
export function removeSqliteStagingFileSet(databasePath: string): void {
  const errors: unknown[] = [];
  for (const candidate of [databasePath, `${databasePath}-wal`, `${databasePath}-shm`]) {
    try { rmSync(candidate, { force: true }); } catch (error) { if (existsSync(candidate)) errors.push(error); }
  }
  try { fsyncDirectory(path.dirname(databasePath)); } catch (error) { errors.push(error); }
  if (errors.length > 0) {
    throw new TenantDbError("TRANSFER_FAILED", { op: "sqlite.removeSqliteStagingFileSet", backend: "sqlite", retryable: false, message: "SQLite staging cleanup did not complete cleanly", cause: new AggregateError(errors, "staging cleanup errors") });
  }
}
