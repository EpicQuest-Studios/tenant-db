import { createHash, randomUUID } from "node:crypto";
import { chmodSync, closeSync, createReadStream, createWriteStream, existsSync, fsyncSync, lstatSync, mkdirSync, openSync, readFileSync, readdirSync, realpathSync, renameSync, rmSync, statSync, writeFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import type { CallOptions } from "../core/call-options.js";
import { assertOperationCanStart } from "../core/call-options.js";
import { canonicalJson, type JsonObject } from "../core/canonical-json.js";
import { TenantDbError } from "../core/errors.js";
import { tenantArtifactManifestCodec, type ArtifactLocator, type TenantArtifactManifest } from "../core/records.js";
import type { ArtifactDeletionRequest, ArtifactDeletionReceipt, ArtifactVerificationResult, ArtifactWithStream, TransferTransport } from "../core/ports.js";

function transportError(code: "ARTIFACT_NOT_FOUND" | "ARTIFACT_CORRUPT" | "ARTIFACT_ACCESS_DENIED" | "ARTIFACT_FORMAT_UNSUPPORTED" | "TRANSFER_FAILED", op: string, message: string, retryable = false): TenantDbError {
  return new TenantDbError(code, { op, backend: "transport", retryable, message });
}

function canonicalRoot(root: string): string {
  if (root.length === 0 || root.includes("\0")) {
    throw transportError("TRANSFER_FAILED", "artifactTransport.root", "artifact transport root must be a non-empty local path");
  }
  const unresolved = path.resolve(root);
  mkdirSync(unresolved, { recursive: true, mode: 0o700 });
  const resolved = realpathSync(unresolved);
  if (!statSync(resolved).isDirectory()) {
    throw transportError("TRANSFER_FAILED", "artifactTransport.root", "artifact transport root is not a directory");
  }
  chmodSync(resolved, 0o700);
  return resolved;
}

function fsyncFile(filePath: string): void {
  const fd = openSync(filePath, "r");
  try { fsyncSync(fd); } finally { closeSync(fd); }
}

function fsyncDirectory(directory: string): void {
  const fd = openSync(directory, "r");
  try { fsyncSync(fd); } finally { closeSync(fd); }
}

async function writeStreamAtomic(stream: AsyncIterable<Uint8Array>, stagingPath: string): Promise<{ byteLength: bigint; sha256: string }> {
  const hash = createHash("sha256");
  let byteLength = 0n;
  const output = createWriteStream(stagingPath, { mode: 0o600, flags: "wx" });
  try {
    for await (const chunk of stream) {
      if (!(chunk instanceof Uint8Array)) {
        throw transportError("ARTIFACT_CORRUPT", "artifactTransport.write", "artifact streams must yield Uint8Array chunks");
      }
      hash.update(chunk);
      byteLength += BigInt(chunk.length);
      if (!output.write(chunk)) {
        await new Promise<void>((resolve, reject) => {
          output.once("drain", resolve);
          output.once("error", reject);
        });
      }
    }
    await new Promise<void>((resolve, reject) => {
      output.end((error: Error | null | undefined) => error == null ? resolve() : reject(error));
    });
    fsyncFile(stagingPath);
    return { byteLength, sha256: hash.digest("hex") };
  } catch (error) {
    output.destroy();
    rmSync(stagingPath, { force: true });
    throw error;
  }
}

async function hashFile(filePath: string): Promise<{ byteLength: bigint; sha256: string }> {
  const hash = createHash("sha256");
  let byteLength = 0n;
  for await (const chunk of createReadStream(filePath)) {
    const bytes = chunk instanceof Uint8Array ? chunk : new Uint8Array(chunk as ArrayBuffer);
    hash.update(bytes);
    byteLength += BigInt(bytes.length);
  }
  return { byteLength, sha256: hash.digest("hex") };
}

async function* readFileStream(filePath: string): AsyncIterable<Uint8Array> {
  for await (const chunk of createReadStream(filePath)) {
    yield chunk instanceof Uint8Array ? chunk : new Uint8Array(chunk as ArrayBuffer);
  }
}

export interface LocalArtifactTransportOptions {
  readonly root: string;
}

export class LocalFileArtifactTransport implements TransferTransport {
  readonly root: string;

  constructor(options: LocalArtifactTransportOptions) {
    this.root = canonicalRoot(options.root);
    for (const directory of [this.objectsDirectory(), this.stagingDirectory()]) {
      mkdirSync(directory, { recursive: true, mode: 0o700 });
      chmodSync(directory, 0o700);
    }
  }

  private objectsDirectory(): string {
    return path.join(this.root, "objects");
  }

  private stagingDirectory(): string {
    return path.join(this.root, "staging");
  }

  private artifactBase(artifactId: string): string {
    if (!/^[0-9a-f-]{36}$/.test(artifactId)) {
      throw transportError("ARTIFACT_FORMAT_UNSUPPORTED", "artifactTransport.path", "artifactId must be canonical UUID text");
    }
    return path.join(this.objectsDirectory(), artifactId);
  }

  private artifactPath(artifactId: string): string {
    return `${this.artifactBase(artifactId)}.tdba`;
  }

  private manifestPath(artifactId: string): string {
    return `${this.artifactBase(artifactId)}.manifest.json`;
  }

  private locatorFor(manifest: TenantArtifactManifest): ArtifactLocator {
    return {
      kind: "local-file",
      uri: pathToFileURL(this.artifactPath(manifest.artifactId)).href,
      metadata: {
        storedByteLength: manifest.storedByteLength.toString(),
        storedSha256: manifest.storedSha256,
      },
    };
  }

  private pathsForLocator(locator: ArtifactLocator, op: string): { artifactPath: string; manifestPath: string; artifactId: string } {
    if (locator.kind !== "local-file" || locator.uri === undefined) {
      throw transportError("ARTIFACT_NOT_FOUND", op, "artifact locator kind is not local-file");
    }
    let artifactPath: string;
    try {
      artifactPath = fileURLToPath(locator.uri);
    } catch {
      throw transportError("ARTIFACT_NOT_FOUND", op, "artifact locator URI is not a local file URL");
    }
    const resolved = path.resolve(artifactPath);
    const relative = path.relative(this.objectsDirectory(), resolved);
    if (relative === "" || relative.startsWith("..") || path.isAbsolute(relative) || !resolved.endsWith(".tdba")) {
      throw transportError("ARTIFACT_ACCESS_DENIED", op, "artifact locator path escapes the local transport root");
    }
    const artifactId = path.basename(resolved, ".tdba");
    return { artifactPath: resolved, manifestPath: this.manifestPath(artifactId), artifactId };
  }

  async putArtifact(manifest: TenantArtifactManifest, stream: AsyncIterable<Uint8Array>, options?: CallOptions): Promise<ArtifactLocator> {
    const op = "LocalFileArtifactTransport.putArtifact";
    assertOperationCanStart(options, op);
    const validManifest = tenantArtifactManifestCodec.deserialize(tenantArtifactManifestCodec.serialize(manifest));
    const stagingPath = path.join(this.stagingDirectory(), `.${validManifest.artifactId}.${randomUUID()}.tdba`);
    const stagingManifestPath = `${stagingPath}.manifest`;
    try {
      const measured = await writeStreamAtomic(stream, stagingPath);
      if (measured.byteLength !== validManifest.storedByteLength || measured.sha256 !== validManifest.storedSha256) {
        throw transportError("ARTIFACT_CORRUPT", op, "artifact byte measurement does not match the immutable manifest");
      }
      const finalArtifactPath = this.artifactPath(validManifest.artifactId);
      const finalManifestPath = this.manifestPath(validManifest.artifactId);
      if (existsSync(finalArtifactPath)) {
        const existing = await hashFile(finalArtifactPath);
        if (existing.byteLength === validManifest.storedByteLength && existing.sha256 === validManifest.storedSha256 && existsSync(finalManifestPath)) {
          rmSync(stagingPath, { force: true });
          return this.locatorFor(validManifest);
        }
        throw transportError("ARTIFACT_ACCESS_DENIED", op, "immutable artifact object already exists with different bytes");
      }
      const manifestBytes = new TextEncoder().encode(canonicalJson(tenantArtifactManifestCodec.serialize(validManifest)));
      writeFileSync(stagingManifestPath, manifestBytes, { mode: 0o600, flag: "wx" });
      fsyncFile(stagingManifestPath);
      renameSync(stagingPath, finalArtifactPath);
      chmodSync(finalArtifactPath, 0o600);
      renameSync(stagingManifestPath, finalManifestPath);
      chmodSync(finalManifestPath, 0o600);
      fsyncDirectory(this.objectsDirectory());
      const verification = await this.verifyArtifact(this.locatorFor(validManifest), validManifest, options);
      if (!verification.valid) {
        throw transportError("ARTIFACT_CORRUPT", op, "independent artifact verification failed after publication");
      }
      return this.locatorFor(validManifest);
    } catch (error) {
      rmSync(stagingPath, { force: true });
      rmSync(stagingManifestPath, { force: true });
      throw error;
    }
  }

  async getArtifact(locator: ArtifactLocator, options?: CallOptions): Promise<ArtifactWithStream> {
    const op = "LocalFileArtifactTransport.getArtifact";
    assertOperationCanStart(options, op);
    const paths = this.pathsForLocator(locator, op);
    if (!existsSync(paths.artifactPath) || !existsSync(paths.manifestPath)) {
      throw transportError("ARTIFACT_NOT_FOUND", op, "artifact object or immutable manifest is missing");
    }
    if (!lstatSync(paths.artifactPath).isFile() || !lstatSync(paths.manifestPath).isFile() || lstatSync(paths.artifactPath).isSymbolicLink() || lstatSync(paths.manifestPath).isSymbolicLink()) {
      throw transportError("ARTIFACT_ACCESS_DENIED", op, "artifact object and manifest must be regular non-symlink files");
    }
    const manifest = tenantArtifactManifestCodec.deserialize(JSON.parse(readFileSync(paths.manifestPath, "utf8")) as unknown);
    if (manifest.artifactId !== paths.artifactId) {
      throw transportError("ARTIFACT_CORRUPT", op, "artifact manifest does not match the object identity");
    }
    return { manifest, stream: readFileStream(paths.artifactPath) };
  }

  async verifyArtifact(locator: ArtifactLocator, expectedManifest: TenantArtifactManifest, options?: CallOptions): Promise<ArtifactVerificationResult> {
    const op = "LocalFileArtifactTransport.verifyArtifact";
    assertOperationCanStart(options, op);
    const paths = this.pathsForLocator(locator, op);
    if (!existsSync(paths.artifactPath)) {
      return { valid: false, failureCode: "ARTIFACT_NOT_FOUND" };
    }
    if (!lstatSync(paths.artifactPath).isFile() || lstatSync(paths.artifactPath).isSymbolicLink()) return { valid: false, failureCode: "ARTIFACT_ACCESS_DENIED" };
    const measured = await hashFile(paths.artifactPath);
    const valid = measured.byteLength === expectedManifest.storedByteLength && measured.sha256 === expectedManifest.storedSha256;
    return {
      valid,
      storedByteLength: measured.byteLength,
      storedSha256: measured.sha256,
      ...(valid ? {} : { failureCode: "ARTIFACT_CORRUPT" }),
      evidence: { independentTransportDigest: true },
    };
  }

  async deleteArtifact(locator: ArtifactLocator, deletionRequest: ArtifactDeletionRequest, options?: CallOptions): Promise<ArtifactDeletionReceipt> {
    const op = "LocalFileArtifactTransport.deleteArtifact";
    assertOperationCanStart(options, op);
    if (deletionRequest.legalHoldId !== undefined && deletionRequest.legalHoldId.length !== 0) {
      throw new TenantDbError("LEGAL_HOLD_ACTIVE", {
        op,
        backend: "transport",
        retryable: false,
        message: "artifact deletion is blocked by an active legal hold",
      });
    }
    const paths = this.pathsForLocator(locator, op);
    const existed = existsSync(paths.artifactPath) || existsSync(paths.manifestPath);
    if (!existed) {
      return { state: "not-found", evidence: { reason: deletionRequest.reason, ...(deletionRequest.evidence ?? {}) } };
    }
    rmSync(paths.artifactPath, { force: true });
    rmSync(paths.manifestPath, { force: true });
    for (const entry of readdirSync(this.stagingDirectory(), { withFileTypes: true })) {
      if (!entry.isFile() || !entry.name.includes(paths.artifactId)) continue;
      if (!this.isOperationOwnedStagingName(entry.name)) continue;
      rmSync(path.join(this.stagingDirectory(), entry.name), { force: true });
    }
    fsyncDirectory(this.objectsDirectory());
    fsyncDirectory(this.stagingDirectory());
    return {
      state: "deleted",
      deletedObjectVersions: [paths.artifactId],
      evidence: {
        incompleteMultipartPurged: true,
        objectVersionsIncluded: deletionRequest.includeVersions === true,
        singleVersionLocalObject: true,
        ...(deletionRequest.evidence ?? {}),
      },
    };
  }

  private isOperationOwnedStagingName(name: string): boolean {
    const uuid = "[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}";
    return new RegExp(`^\\.${uuid}\\.${uuid}\\.tdba(?:\\.manifest)?$`).test(name) || new RegExp(`^${uuid}\\.tdba$`).test(name);
  }

  purgeIncompleteArtifacts(nowMilliseconds = Date.now(), maxAgeMilliseconds = 60 * 60 * 1000): number {
    let removed = 0;
    for (const entry of readdirSync(this.stagingDirectory(), { withFileTypes: true })) {
      if (!entry.isFile() || !this.isOperationOwnedStagingName(entry.name)) continue;
      const fullPath = path.join(this.stagingDirectory(), entry.name);
      try {
        const age = nowMilliseconds - statSync(fullPath).mtimeMs;
        if (age < maxAgeMilliseconds) continue;
        rmSync(fullPath, { force: true });
        removed += 1;
      } catch (cause) {
        if ((cause as NodeJS.ErrnoException).code !== "ENOENT") throw cause;
      }
    }
    if (removed !== 0) fsyncDirectory(this.stagingDirectory());
    return removed;
  }
}
