import * as nodeSqlite from "node:sqlite";

/** Narrow structural surface used internally so raw driver objects never become public API. */
export interface RawSqliteDatabase {
  readonly isOpen: boolean;
  readonly isTransaction: boolean;
  exec(sql: string): unknown;
  prepare(sql: string): RawSqliteStatement;
  function(name: string, implementation: (...args: never[]) => unknown): unknown;
  close(): void;
}

export interface RawSqliteStatement {
  run(...params: never[]): { readonly changes: number | bigint; readonly lastInsertRowid: number | bigint };
  get(...params: never[]): unknown;
  all(...params: never[]): unknown[];
  iterate(...params: never[]): IterableIterator<unknown>;
  setReadBigInts(enabled: boolean): void;
}

export interface SqliteBackupProgress {
  readonly remainingPages: number;
  readonly totalPages: number;
}

export type NodeSqliteBackupFunction = (
  sourceDatabase: RawSqliteDatabase,
  path: string,
  options?: {
    readonly source?: string;
    readonly target?: string;
    readonly rate?: number;
    readonly progress?: (progress: SqliteBackupProgress) => void;
  },
) => Promise<number>;

export interface NodeSqliteModuleLike {
  readonly DatabaseSync?: new (path: string) => RawSqliteDatabase;
  readonly Database?: new (path: string) => RawSqliteDatabase;
  readonly backup?: unknown;
}

export interface SqliteDriverFeatureReport {
  readonly databaseSyncAvailable: boolean;
  readonly databaseClassAvailable: boolean;
  readonly selectedConstructor: "DatabaseSync" | "Database" | "unavailable";
  readonly backupAvailable: boolean;
  readonly nodeVersion: string;
  readonly sqliteVersion?: string;
}

const moduleLike = nodeSqlite as unknown as NodeSqliteModuleLike;

export function detectNodeSqliteFeatures(module_: NodeSqliteModuleLike = moduleLike): SqliteDriverFeatureReport {
  const databaseSyncAvailable = typeof module_.DatabaseSync === "function";
  const databaseClassAvailable = typeof module_.Database === "function";
  const selectedConstructor = databaseSyncAvailable ? "DatabaseSync" : databaseClassAvailable ? "Database" : "unavailable";
  let sqliteVersion: string | undefined;
  if (selectedConstructor !== "unavailable") {
    try {
      const constructor = databaseSyncAvailable ? module_.DatabaseSync! : module_.Database!;
      const db = new constructor(":memory:");
      try {
        const statement = db.prepare("SELECT sqlite_version() AS v");
        const row = statement.get() as { v?: unknown } | undefined;
        if (typeof row?.v === "string") sqliteVersion = row.v;
      } finally {
        db.close();
      }
    } catch {
      sqliteVersion = undefined;
    }
  }
  return {
    databaseSyncAvailable,
    databaseClassAvailable,
    selectedConstructor,
    backupAvailable: typeof module_.backup === "function",
    nodeVersion: process.version,
    ...(sqliteVersion === undefined ? {} : { sqliteVersion }),
  };
}

export class NodeSqliteAdapter {
  readonly features: SqliteDriverFeatureReport;
  private readonly constructor_: new (path: string) => RawSqliteDatabase;
  readonly backup: NodeSqliteBackupFunction | undefined;

  constructor(module_: NodeSqliteModuleLike = moduleLike) {
    this.features = detectNodeSqliteFeatures(module_);
    if (this.features.selectedConstructor === "unavailable") {
      throw new Error("node:sqlite does not expose DatabaseSync or Database");
    }
    this.constructor_ = (this.features.databaseSyncAvailable ? module_.DatabaseSync : module_.Database)!;
    this.backup = typeof module_.backup === "function" ? module_.backup as NodeSqliteBackupFunction : undefined;
  }

  open(path: string): RawSqliteDatabase {
    return new this.constructor_(path);
  }
}
