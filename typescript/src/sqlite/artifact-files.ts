import { createHash } from "node:crypto";
import { closeSync, createReadStream, createWriteStream, existsSync, fsyncSync, mkdirSync, openSync, rmSync, statSync } from "node:fs";
import path from "node:path";
import { TenantDbError } from "../core/errors.js";
import type { Tdba1StagingSink } from "../core/tdba1.js";

export function fsyncFile(filePath: string): void {
  const fd = openSync(filePath, "r");
  try { fsyncSync(fd); } finally { closeSync(fd); }
}

export function fsyncDirectory(directoryPath: string): void {
  const fd = openSync(directoryPath, "r");
  try { fsyncSync(fd); } finally { closeSync(fd); }
}

export async function hashFile(filePath: string): Promise<{ byteLength: bigint; sha256: string }> {
  const hash = createHash("sha256");
  let byteLength = 0n;
  for await (const chunk of createReadStream(filePath)) {
    const bytes = chunk instanceof Uint8Array ? chunk : new Uint8Array(chunk as ArrayBuffer);
    hash.update(bytes);
    byteLength += BigInt(bytes.length);
  }
  return { byteLength, sha256: hash.digest("hex") };
}

export async function* readFileByteStream(filePath: string): AsyncIterable<Uint8Array> {
  for await (const chunk of createReadStream(filePath)) {
    yield chunk instanceof Uint8Array ? chunk : new Uint8Array(chunk as ArrayBuffer);
  }
}

export async function writeByteStreamToFile(stream: AsyncIterable<Uint8Array>, filePath: string): Promise<{ byteLength: bigint; sha256: string }> {
  mkdirSync(path.dirname(filePath), { recursive: true, mode: 0o700 });
  const hash = createHash("sha256");
  let byteLength = 0n;
  const output = createWriteStream(filePath, { mode: 0o600, flags: "wx" });
  const writeError = new Promise<never>((_, reject) => output.once("error", reject));
  try {
    for await (const chunk of stream) {
      if (!(chunk instanceof Uint8Array)) {
        throw new TenantDbError("ARTIFACT_CORRUPT", { op: "sqlite.writeByteStreamToFile", backend: "sqlite", retryable: false, message: "byte streams must yield Uint8Array chunks" });
      }
      hash.update(chunk);
      byteLength += BigInt(chunk.length);
      if (!output.write(chunk)) {
        await Promise.race([
          new Promise<void>((resolve) => output.once("drain", resolve)),
          writeError,
        ]);
      }
    }
    await new Promise<void>((resolve, reject) => {
      output.end((error: Error | null | undefined) => error == null ? resolve() : reject(error));
    });
    fsyncFile(filePath);
    return { byteLength, sha256: hash.digest("hex") };
  } catch (error) {
    output.destroy();
    rmSync(filePath, { force: true });
    throw error;
  }
}

export class FileTdba1StagingSink implements Tdba1StagingSink {
  private output: ReturnType<typeof createWriteStream> | undefined;
  private ended = false;
  private committed = false;
  byteLength = 0n;
  private readonly hash = createHash("sha256");

  constructor(readonly filePath: string) {
    mkdirSync(path.dirname(filePath), { recursive: true, mode: 0o700 });
  }

  async write(chunk: Uint8Array): Promise<void> {
    if (this.committed || this.ended) {
      throw new TenantDbError("ARTIFACT_CORRUPT", { op: "sqlite.artifactStaging.write", backend: "sqlite", retryable: false, message: "artifact staging sink is closed" });
    }
    this.output ??= createWriteStream(this.filePath, { mode: 0o600, flags: "wx" });
    this.hash.update(chunk);
    this.byteLength += BigInt(chunk.length);
    if (!this.output.write(chunk)) {
      await new Promise<void>((resolve, reject) => {
        this.output!.once("drain", resolve);
        this.output!.once("error", reject);
      });
    }
  }

  get sha256(): string {
    return this.hash.copy().digest("hex");
  }

  async commit(): Promise<void> {
    if (this.committed) return;
    if (this.output !== undefined && !this.ended) {
      await new Promise<void>((resolve, reject) => {
        this.output!.end((error: Error | null | undefined) => error == null ? resolve() : reject(error));
      });
      this.ended = true;
    }
    if (existsSync(this.filePath)) fsyncFile(this.filePath);
    this.committed = true;
  }

  async abort(_reason?: unknown): Promise<void> {
    if (this.committed) return;
    this.output?.destroy();
    this.ended = true;
    rmSync(this.filePath, { force: true });
  }
}

export function removePublishableSidecars(databasePath: string): void {
  for (const sidecar of [`${databasePath}-wal`, `${databasePath}-shm`]) {
    if (!existsSync(sidecar)) continue;
    if (statSync(sidecar).size !== 0) {
      throw new TenantDbError("ARTIFACT_CORRUPT", { op: "sqlite.removePublishableSidecars", backend: "sqlite", retryable: false, message: "staged SQLite image has a non-empty sidecar" });
    }
    rmSync(sidecar, { force: true });
  }
}

export function byteLengthOfFile(filePath: string): bigint {
  return BigInt(statSync(filePath).size);
}
