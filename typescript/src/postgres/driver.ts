import type { Readable, Writable } from "node:stream";
import { Readable as NodeReadable } from "node:stream";
import { pipeline } from "node:stream/promises";
import postgres, { type ReservedSql, type Sql } from "postgres";
import type { PostgresConnectionConfig } from "./types.js";
import { postgresError } from "./keys.js";

export interface PostgresRows<T> extends Array<T> {
  readonly count?: number;
  readonly command?: string;
}

export interface PostgresLowLevelConnection {
  query<T = Record<string, unknown>>(text: string, params?: readonly unknown[]): Promise<readonly T[]>;
  execute(text: string, params?: readonly unknown[]): Promise<bigint>;
  copyToStdout(text: string): Promise<Readable>;
  copyFromStdin(text: string, input: AsyncIterable<Uint8Array> | Readable): Promise<void>;
  cursor<T = Record<string, unknown>>(text: string, params: readonly unknown[] | undefined, batchSize: number): AsyncIterable<T>;
  cursorBatches<T = Record<string, unknown>>(text: string, params: readonly unknown[] | undefined, batchSize: number): AsyncIterable<readonly T[]>;
  release(): void;
}

export interface PostgresLowLevelPool {
  reserve(): Promise<PostgresLowLevelConnection>;
  stats(): { readonly connections: number; readonly opening: number; readonly idle: number; readonly leased: number; readonly waiting: number };
  end(): Promise<void>;
  close(): Promise<void>;
}

class PostgresJsReservedConnection implements PostgresLowLevelConnection {
  private released = false;

  constructor(private readonly reserved: ReservedSql<Record<string, never>>) {}

  private assertOpen(): void {
    if (this.released) {
      throw postgresError("DATABASE_CLOSED", "postgres.connection.use", "pinned PostgreSQL connection was already released");
    }
  }

  async query<T = Record<string, unknown>>(text: string, params: readonly unknown[] = []): Promise<readonly T[]> {
    this.assertOpen();
    const rows = await this.reserved.unsafe(text, params as never[]);
    return rows as unknown as readonly T[];
  }

  async execute(text: string, params: readonly unknown[] = []): Promise<bigint> {
    this.assertOpen();
    const rows = await this.reserved.unsafe(text, params as never[]);
    return BigInt(rows.count ?? rows.length ?? 0);
  }

  async copyToStdout(text: string): Promise<Readable> {
    this.assertOpen();
    return await this.reserved.unsafe(text, undefined, { simple: true }).readable();
  }

  async copyFromStdin(text: string, input: AsyncIterable<Uint8Array> | Readable): Promise<void> {
    this.assertOpen();
    const writable: Writable = await this.reserved.unsafe(text, undefined, { simple: true }).writable();
    const readable = input instanceof NodeReadable ? input : NodeReadable.from(input);
    await pipeline(readable, writable);
  }

  async *cursorBatches<T = Record<string, unknown>>(text: string, params: readonly unknown[] | undefined, batchSize: number): AsyncIterable<readonly T[]> {
    this.assertOpen();
    const batches = this.reserved.unsafe(text, (params ?? []) as never[]).cursor(Math.max(1, batchSize));
    for await (const batch of batches) {
      yield batch as unknown as readonly T[];
    }
  }

  async *cursor<T = Record<string, unknown>>(text: string, params: readonly unknown[] | undefined, batchSize: number): AsyncIterable<T> {
    for await (const batch of this.cursorBatches<T>(text, params, batchSize)) {
      for (const row of batch) {
        yield row;
      }
    }
  }

  release(): void {
    if (!this.released) {
      this.released = true;
      this.reserved.release();
    }
  }
}

export class PostgresJsPool implements PostgresLowLevelPool {
  private readonly sql: Sql<Record<string, never>>;
  private ended = false;

  constructor(config: PostgresConnectionConfig) {
    const startup: Record<string, string | number | boolean> = {
      application_name: config.applicationName,
      ...(config.statementTimeoutMs === undefined ? {} : { statement_timeout: config.statementTimeoutMs }),
      ...(config.lockTimeoutMs === undefined ? {} : { lock_timeout: config.lockTimeoutMs }),
      ...(config.idleInTransactionSessionTimeoutMs === undefined ? {} : { idle_in_transaction_session_timeout: config.idleInTransactionSessionTimeoutMs }),
      ...(config.idleSessionTimeoutMs === undefined ? {} : { idle_session_timeout: config.idleSessionTimeoutMs }),
      ...(config.searchPath === undefined ? {} : { search_path: config.searchPath.map((part) => `"${part.replaceAll('"', '""')}"`).join(",") }),
      ...(config.extraStartupParameters ?? {}),
    };
    this.sql = postgres(config.url, {
      max: Math.max(1, config.maxConnections ?? 4),
      prepare: config.prepare ?? false,
      types: { bigint: postgres.BigInt } as never,
      connection: startup,
      queue_timeout: config.queueTimeoutMs === undefined ? 30 : Math.max(1, Math.ceil(config.queueTimeoutMs / 1000)),
      connect_timeout: config.connectTimeoutMs === undefined ? 10 : Math.max(1, Math.ceil(config.connectTimeoutMs / 1000)),
      onnotice: false,
      fetch_types: false,
    }) as unknown as Sql<Record<string, never>>;
  }

  async reserve(): Promise<PostgresLowLevelConnection> {
    if (this.ended) {
      throw postgresError("DATABASE_CLOSED", "postgres.pool.reserve", "PostgreSQL pool is closed");
    }
    return new PostgresJsReservedConnection(await this.sql.reserve());
  }

  stats(): { readonly connections: number; readonly opening: number; readonly idle: number; readonly leased: number; readonly waiting: number } {
    return this.sql.stats;
  }

  async end(): Promise<void> {
    if (!this.ended) {
      this.ended = true;
      await this.sql.end();
    }
  }

  async close(): Promise<void> {
    await this.sql.close();
  }
}

export function createPostgresJsPool(config: PostgresConnectionConfig): PostgresJsPool {
  return new PostgresJsPool(config);
}
